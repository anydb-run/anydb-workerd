use anydb_spi_worker::ValkeyCmd;
use anydb_spi_worker::ValkeyHost;
use anydb_spi_worker::ValkeyValue;
use anydb_spi_worker::WorkerHost;

use super::AW_HOST_VALKEY;
use super::HostOpCtx;
use super::HostSubmitCtx;
use super::ParsedHostOp;
use super::codec::FrameReader;
use super::codec::FrameWriter;
use super::codec::with_scratch;
use super::is_unknown_commit_msg;
use super::submit_binding_op;
use crate::ffi::AW_OK;

const MAX_CMDS: usize = 4096;
const MAX_ARGS: usize = 4096;
const MAX_DEPTH: usize = 32;

const TAG_NULL: u8 = 0;
const TAG_BOOL_FALSE: u8 = 1;
const TAG_BOOL_TRUE: u8 = 2;
const TAG_INT: u8 = 3;
const TAG_DOUBLE: u8 = 4;
const TAG_SIMPLE: u8 = 5;
const TAG_BULK: u8 = 6;
const TAG_ERROR: u8 = 7;
const TAG_ARRAY: u8 = 8;
const TAG_MAP: u8 = 9;
const TAG_NULL_ARRAY: u8 = 10;

fn decode_cmds(buf: &[u8]) -> Result<Vec<ValkeyCmd>, &'static str> {
    let mut reader = FrameReader::new(buf);
    let cmd_cnt = reader.read_u32_le()? as usize;
    if cmd_cnt == 0 || cmd_cnt > MAX_CMDS {
        return Err("valkey command batch count out of range");
    }
    let mut cmds = Vec::with_capacity(cmd_cnt);
    for _ in 0..cmd_cnt {
        let argc = reader.read_u32_le()? as usize;
        if argc == 0 || argc > MAX_ARGS {
            return Err("valkey argument count out of range");
        }
        let mut arg_li = Vec::with_capacity(argc);
        for _ in 0..argc {
            arg_li.push(reader.read_len_bytes()?.to_vec());
        }
        cmds.push(ValkeyCmd::new(arg_li));
    }
    if reader.remaining() != 0 {
        return Err("trailing bytes in valkey request frame");
    }
    Ok(cmds)
}

fn write_tagged_bytes(
    writer: &mut FrameWriter<'_>,
    tag: u8,
    bytes: &[u8],
) -> Result<(), &'static str> {
    if u32::try_from(bytes.len()).is_err() {
        return Err("valkey reply length exceeds u32");
    }
    writer.write_u8(tag);
    writer.write_len_bytes(bytes);
    Ok(())
}

fn encode_value(
    writer: &mut FrameWriter<'_>,
    val: &ValkeyValue,
    depth: usize,
) -> Result<(), &'static str> {
    if depth > MAX_DEPTH {
        return Err("valkey reply exceeds max nesting depth");
    }
    match val {
        ValkeyValue::Null => writer.write_u8(TAG_NULL),
        ValkeyValue::NullArray => writer.write_u8(TAG_NULL_ARRAY),
        ValkeyValue::Bool(false) => writer.write_u8(TAG_BOOL_FALSE),
        ValkeyValue::Bool(true) => writer.write_u8(TAG_BOOL_TRUE),
        ValkeyValue::Integer(v) => {
            writer.write_u8(TAG_INT);
            writer.write_i64_le(*v);
        }
        ValkeyValue::Double(v) => {
            writer.write_u8(TAG_DOUBLE);
            writer.write_u64_le(v.to_bits());
        }
        ValkeyValue::Simple(bytes) => write_tagged_bytes(writer, TAG_SIMPLE, bytes)?,
        ValkeyValue::Bulk(bytes) => write_tagged_bytes(writer, TAG_BULK, bytes)?,
        ValkeyValue::Error(bytes) => write_tagged_bytes(writer, TAG_ERROR, bytes)?,
        ValkeyValue::Array(items) | ValkeyValue::Set(items) => {
            let count = u32::try_from(items.len()).map_err(|_| "valkey array exceeds u32")?;
            writer.write_u8(TAG_ARRAY);
            writer.write_u32_le(count);
            for item in items {
                encode_value(writer, item, depth + 1)?;
            }
        }
        ValkeyValue::Map(pairs) => {
            let count = u32::try_from(pairs.len()).map_err(|_| "valkey map exceeds u32")?;
            writer.write_u8(TAG_MAP);
            writer.write_u32_le(count);
            for (k, v) in pairs {
                encode_value(writer, k, depth + 1)?;
                encode_value(writer, v, depth + 1)?;
            }
        }
    }
    Ok(())
}

fn encode_replies_into(out: &mut Vec<u8>, replies: &[ValkeyValue]) -> Result<(), &'static str> {
    let count = u32::try_from(replies.len()).map_err(|_| "valkey reply count exceeds u32")?;
    let mut writer = FrameWriter::new(out);
    writer.write_u32_le(count);
    for reply in replies {
        encode_value(&mut writer, reply, 0)?;
    }
    Ok(())
}

async fn handle_valkey<H: ValkeyHost>(host: &H, op: ParsedHostOp, op_ctx: HostOpCtx) {
    let cmds = match decode_cmds(&op.body) {
        Ok(cmds) => cmds,
        Err(msg) => {
            op_ctx.complete_payload(
                AW_OK,
                400,
                &[("content-type", "text/plain")],
                msg.as_bytes(),
            );
            return;
        }
    };
    if op_ctx.is_cancelled() {
        return;
    }
    let result = if cmds.len() == 1 {
        host.valkey_exec(&op.binding, &cmds[0])
            .await
            .map(|v| vec![v])
    } else {
        host.valkey_pipeline(&op.binding, &cmds).await
    };
    if op_ctx.is_cancelled() {
        return;
    }
    match result {
        Ok(replies) => {
            let encode_res = with_scratch(|buf| {
                encode_replies_into(buf, &replies)?;
                op_ctx.complete_payload(
                    AW_OK,
                    200,
                    &[("content-type", "application/octet-stream")],
                    buf,
                );
                Ok::<(), &'static str>(())
            });
            if let Err(msg) = encode_res {
                op_ctx.complete_payload(
                    AW_OK,
                    500,
                    &[("content-type", "text/plain")],
                    msg.as_bytes(),
                );
            }
        }
        Err(err) => {
            let msg = err.to_string();
            if is_unknown_commit_msg(&msg) {
                op_ctx.mark_unknown_commit();
            }
            op_ctx.complete_payload(
                AW_OK,
                500,
                &[("content-type", "text/plain")],
                msg.as_bytes(),
            );
        }
    }
}

pub(crate) fn submit<H: WorkerHost + ValkeyHost + 'static>(submit: HostSubmitCtx) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_VALKEY, |host, op, ctx| {
        Box::pin(handle_valkey(host, op, ctx))
    })
}
