mod codec;
mod stream;

use std::cell::RefCell;
use std::ptr;
use std::str::from_utf8;

use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::ObjGetExRes;
use anydb_spi_worker::ObjGetOpt;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::ObjListExOpt;
use anydb_spi_worker::ObjListOpt;
use anydb_spi_worker::ObjRichMeta;
use anydb_spi_worker::RangeSpec;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerMethod;
use codec::ParsedOnlyIf;
use codec::ParsedRange;
use codec::json_u64;
use codec::parse_put_ex_opt;
use codec::parse_req_range;
use codec::push_r2_error_json;
use codec::push_rich_meta_json;
use codec::resolve_range_against_size;
use codec::with_json_buf;
use stream::ObjStreamStart;
use stream::ReqStreamChunkSource;
use stream::complete_obj_stream;

use super::AW_HOST_OBJ;
use super::HostBody;
use super::HostOpCtx;
use super::HostSubmitCtx;
use super::ParsedHostOp;
use super::codec::push_json_str;
use super::codec::with_scratch;
use super::submit_binding_op;
use crate::ffi::AW_OK;
use crate::ffi::AwHostStream;
use crate::json::JVal;
use crate::json::parse as json_parse;

struct ObjOpEnv<'a, H: WorkerHost + 'static> {
    host: &'a H,
    binding: &'a str,
    op_ctx: HostOpCtx,
}

fn find_header<'a>(headers: &'a [HeaderItem], target: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case(target))
        .map(|h| h.val.as_ref())
}

const ERR_BUF_INIT_CAP: usize = 96;
const ERR_BUF_MAX_RETAIN: usize = 4096;

thread_local! {
    static OBJ_ERR_BUF: RefCell<String> = RefCell::new(String::with_capacity(ERR_BUF_INIT_CAP));
}

fn with_err_buf<R>(f: impl FnOnce(&mut String) -> R) -> R {
    OBJ_ERR_BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        let res = f(&mut buf);
        buf.clear();
        if buf.capacity() > ERR_BUF_MAX_RETAIN {
            buf.shrink_to(ERR_BUF_INIT_CAP);
        }
        res
    })
}

fn fmt_usize_stack(mut n: usize, buf: &mut [u8; 24]) -> &str {
    let mut pos = buf.len();
    loop {
        pos -= 1;
        buf[pos] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    from_utf8(&buf[pos..]).unwrap_or("0")
}

fn complete_r2_meta(op_ctx: &HostOpCtx, meta_len: usize, payload: HostBody<'_>) {
    let mut size_buf = [0_u8; 24];
    let size = fmt_usize_stack(meta_len, &mut size_buf);
    op_ctx.complete_body(AW_OK, 200, &[("CF-R2-Metadata-Size", size)], payload);
}

fn complete_r2_meta_str(op_ctx: &HostOpCtx, out: &mut String) {
    let meta_len = out.len();
    complete_r2_meta(op_ctx, meta_len, HostBody::from_string_or_slice(out));
}

fn complete_r2_error(op_ctx: &HostOpCtx, http_status: i32, code: &str, message: &str) {
    with_err_buf(|err| {
        push_r2_error_json(err, code, message);
        op_ctx.complete_payload(AW_OK, http_status, &[("CF-R2-Error", err)], &[]);
    });
}

fn complete_precondition_failed(op_ctx: &HostOpCtx, rich: &ObjRichMeta) {
    with_json_buf(|meta_json| {
        push_rich_meta_json(meta_json, rich, Some((0, rich.meta.size_byte)), true, true);
        let mut size_buf = [0_u8; 24];
        let size = fmt_usize_stack(meta_json.len(), &mut size_buf);
        with_err_buf(|err| {
            push_r2_error_json(err, "PreconditionFailed", "precondition failed");
            op_ctx.complete_body(
                AW_OK,
                412,
                &[("CF-R2-Error", err), ("CF-R2-Metadata-Size", size)],
                HostBody::from_string_or_slice(meta_json),
            );
        });
    });
}

async fn put_object<H: WorkerHost>(
    env: &ObjOpEnv<'_, H>,
    meta: &JVal,
    payload: &[u8],
    req_stream: *const AwHostStream,
) {
    let Some(key) = meta.get("object").and_then(JVal::as_str) else {
        complete_r2_error(&env.op_ctx, 400, "InvalidMetadata", "missing object");
        return;
    };
    let obj_host = match env.host.obj_binding(env.binding) {
        Ok(obj_host) => obj_host,
        Err(err) => {
            complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string());
            return;
        }
    };
    let put_opt = parse_put_ex_opt(meta);
    let put_res = if req_stream.is_null() {
        obj_host.put_ex(key, payload, put_opt).await
    } else {
        let mut src = ReqStreamChunkSource::new(req_stream, env.op_ctx.wake_fd());
        obj_host.put_stream(key, put_opt, &mut src).await
    };
    match put_res {
        Ok(Some(rich)) => {
            with_json_buf(|out| {
                push_rich_meta_json(out, &rich, Some((0, rich.meta.size_byte)), true, true);
                complete_r2_meta_str(&env.op_ctx, out);
            });
        }
        Ok(None) => complete_r2_error(&env.op_ctx, 412, "PreconditionFailed", "object exists"),
        Err(err) => complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string()),
    }
}

async fn delete_objects<H: WorkerHost>(env: &ObjOpEnv<'_, H>, meta: &JVal) {
    let keys: Vec<&str> = meta
        .get("objects")
        .and_then(JVal::as_arr)
        .map(|items| items.iter().filter_map(JVal::as_str).collect())
        .or_else(|| meta.get("object").and_then(JVal::as_str).map(|k| vec![k]))
        .unwrap_or_default();
    let obj_host = match env.host.obj_binding(env.binding) {
        Ok(obj_host) => obj_host,
        Err(err) => {
            complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string());
            return;
        }
    };
    match obj_host.delete_batch(&keys).await {
        Ok(_) => env.op_ctx.complete_payload(AW_OK, 200, &[], &[]),
        Err(err) => complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string()),
    }
}

async fn handle_put<H: WorkerHost>(
    env: &ObjOpEnv<'_, H>,
    body: &[u8],
    meta_size: Option<usize>,
    req_stream: *const AwHostStream,
) {
    let Some(meta_len) = meta_size else {
        complete_r2_error(&env.op_ctx, 400, "InvalidMetadata", "missing metadata size");
        return;
    };
    if meta_len > body.len() {
        complete_r2_error(&env.op_ctx, 400, "InvalidMetadata", "truncated metadata");
        return;
    }
    let Ok(meta) = json_parse(&body[..meta_len]) else {
        complete_r2_error(&env.op_ctx, 400, "InvalidMetadata", "bad metadata");
        return;
    };
    match meta.get("method").and_then(JVal::as_str).unwrap_or("") {
        "put" => put_object(env, &meta, &body[meta_len..], req_stream).await,
        "delete" => delete_objects(env, &meta).await,
        _ => env.op_ctx.complete_payload(AW_OK, 405, &[], &[]),
    }
}

async fn handle_list<H: WorkerHost>(env: &ObjOpEnv<'_, H>, req: &JVal) {
    let prefix = req.get("prefix").and_then(JVal::as_str).map(Box::from);
    let cursor = req
        .get("cursor")
        .or_else(|| req.get("startAfter"))
        .and_then(JVal::as_str)
        .map(Box::from);
    let delimiter = req.get("delimiter").and_then(JVal::as_str).map(Box::from);
    let limit = req
        .get("limit")
        .and_then(json_u64)
        .and_then(|v| usize::try_from(v).ok())
        .unwrap_or(1000)
        .clamp(1, 1000);
    let (mut include_http, mut include_custom) = (false, false);
    if let Some(inc) = req.get("include").and_then(JVal::as_arr) {
        for item in inc {
            match json_u64(item) {
                Some(0) => include_http = true,
                Some(1) => include_custom = true,
                _ => {}
            }
        }
    }
    let obj_host = match env.host.obj_binding(env.binding) {
        Ok(obj_host) => obj_host,
        Err(err) => {
            complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string());
            return;
        }
    };
    let list_opt = ObjListExOpt {
        base: ObjListOpt {
            prefix,
            limit,
            cursor,
            delimiter,
        },
        include_http_meta: include_http,
        include_custom_meta: include_custom,
    };
    match obj_host.list_ex(list_opt).await {
        Ok(list) => {
            with_json_buf(|out| {
                out.push_str("{\"objects\":[");
                for (idx, rich) in list.object_li.iter().enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    push_rich_meta_json(
                        out,
                        rich,
                        Some((0, rich.meta.size_byte)),
                        include_http,
                        include_custom,
                    );
                }
                out.push_str("],\"truncated\":");
                out.push_str(if list.truncated { "true" } else { "false" });
                if let Some(cursor_val) = list.cursor.as_deref()
                    && !cursor_val.is_empty()
                {
                    out.push_str(",\"cursor\":");
                    push_json_str(out, cursor_val);
                }
                out.push_str(",\"delimitedPrefixes\":[");
                for (idx, pref) in list.delimited_prefix_li.iter().enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    push_json_str(out, pref);
                }
                out.push_str("]}");
                complete_r2_meta_str(&env.op_ctx, out);
            });
        }
        Err(err) => complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string()),
    }
}

async fn handle_get<H: WorkerHost + 'static>(
    env: &ObjOpEnv<'_, H>,
    obj_host: &H::Obj<'_>,
    key: &str,
    req: &JVal,
) {
    let parsed_range = parse_req_range(req);
    let parsed_only_if = req.get("onlyIf").map(ParsedOnlyIf::from_jval);
    let mut range_spec: Option<RangeSpec> = None;
    if !matches!(parsed_range, ParsedRange::None) {
        let rich = match obj_host.head_ex(key).await {
            Ok(Some(rich)) => rich,
            Ok(None) => {
                complete_r2_error(&env.op_ctx, 404, "NoSuchKey", key);
                return;
            }
            Err(err) => {
                complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string());
                return;
            }
        };
        if let Some(cond) = &parsed_only_if
            && !cond.matches_rich(&rich)
        {
            complete_precondition_failed(&env.op_ctx, &rich);
            return;
        }
        let Ok(resolved) = resolve_range_against_size(&parsed_range, rich.meta.size_byte) else {
            complete_r2_error(
                &env.op_ctx,
                416,
                "InvalidRange",
                "requested range not satisfiable",
            );
            return;
        };
        if let Some((off, len)) = resolved {
            if len == 0 {
                with_json_buf(|payload| {
                    push_rich_meta_json(payload, &rich, Some((off, 0)), true, true);
                    complete_r2_meta_str(&env.op_ctx, payload);
                });
                return;
            }
            let Ok(len_u32) = u32::try_from(len) else {
                with_json_buf(|meta_json| {
                    push_rich_meta_json(meta_json, &rich, Some((off, len)), true, true);
                    complete_obj_stream(
                        &env.op_ctx,
                        meta_json,
                        ObjStreamStart {
                            host: ptr::from_ref(env.host),
                            binding: Box::from(env.binding),
                            key: Box::from(key),
                            offset: off,
                            remaining: len,
                        },
                    );
                });
                return;
            };
            range_spec = Some(RangeSpec { off, len: len_u32 });
        }
    }
    let only_if_opt = parsed_only_if
        .as_ref()
        .filter(|c| c.is_single_spi_compatible())
        .and_then(ParsedOnlyIf::to_spi);
    match obj_host
        .get_ex(
            key,
            ObjGetOpt {
                range: range_spec,
                only_if: only_if_opt,
            },
        )
        .await
    {
        Ok(ObjGetExRes::Inline { meta, range, data }) => {
            if let Some(cond) = &parsed_only_if
                && !cond.matches_rich(&meta)
            {
                complete_precondition_failed(&env.op_ctx, &meta);
                return;
            }
            let range_pair = range.map_or((0, meta.meta.size_byte), |r| (r.off, u64::from(r.len)));
            with_json_buf(|meta_json| {
                push_rich_meta_json(meta_json, &meta, Some(range_pair), true, true);
                let meta_len = meta_json.len();
                with_scratch(|payload| {
                    payload.reserve(meta_len.saturating_add(data.len()));
                    payload.extend_from_slice(meta_json.as_bytes());
                    payload.extend_from_slice(&data);
                    complete_r2_meta(&env.op_ctx, meta_len, HostBody::from_vec_or_slice(payload));
                });
            });
        }
        Ok(ObjGetExRes::Stream {
            meta,
            range,
            total_len,
            offset,
            remaining,
        }) => {
            if let Some(cond) = &parsed_only_if
                && !cond.matches_rich(&meta)
            {
                complete_precondition_failed(&env.op_ctx, &meta);
                return;
            }
            let range_pair = range.map_or((0, total_len), |r| (r.off, u64::from(r.len)));
            with_json_buf(|meta_json| {
                push_rich_meta_json(meta_json, &meta, Some(range_pair), true, true);
                complete_obj_stream(
                    &env.op_ctx,
                    meta_json,
                    ObjStreamStart {
                        host: ptr::from_ref(env.host),
                        binding: Box::from(env.binding),
                        key: Box::from(key),
                        offset,
                        remaining,
                    },
                );
            });
        }
        Ok(ObjGetExRes::NotFound) => complete_r2_error(&env.op_ctx, 404, "NoSuchKey", key),
        Ok(ObjGetExRes::PreconditionFailed(rich)) => {
            complete_precondition_failed(&env.op_ctx, &rich);
        }
        Err(err) => complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string()),
    }
}

async fn handle_single<H: WorkerHost + 'static>(
    env: &ObjOpEnv<'_, H>,
    req: &JVal,
    req_method: &str,
) {
    let Some(key) = req.get("object").and_then(JVal::as_str) else {
        complete_r2_error(&env.op_ctx, 400, "InvalidMetadata", "missing object");
        return;
    };
    let obj_host = match env.host.obj_binding(env.binding) {
        Ok(obj_host) => obj_host,
        Err(err) => {
            complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string());
            return;
        }
    };
    match req_method {
        "head" => match obj_host.head_ex(key).await {
            Ok(Some(rich)) => {
                with_json_buf(|meta_json| {
                    push_rich_meta_json(
                        meta_json,
                        &rich,
                        Some((0, rich.meta.size_byte)),
                        true,
                        true,
                    );
                    complete_r2_meta_str(&env.op_ctx, meta_json);
                });
            }
            Ok(None) => complete_r2_error(&env.op_ctx, 404, "NoSuchKey", key),
            Err(err) => complete_r2_error(&env.op_ctx, 500, "InternalError", &err.to_string()),
        },
        "get" => handle_get(env, &obj_host, key, req).await,
        _ => env.op_ctx.complete_payload(AW_OK, 405, &[], &[]),
    }
}

async fn handle_obj_op<H: WorkerHost + 'static>(host: &H, op: ParsedHostOp, op_ctx: HostOpCtx) {
    let meta_size =
        find_header(&op.header_li, "CF-R2-Metadata-Size").and_then(|v| v.parse::<usize>().ok());
    let r2_req = find_header(&op.header_li, "CF-R2-Request").map(str::to_owned);
    let env = ObjOpEnv {
        host,
        binding: &op.binding,
        op_ctx,
    };
    if op.method == WorkerMethod::Put {
        handle_put(&env, &op.body, meta_size, op.request_stream).await;
        return;
    }
    let parsed = r2_req
        .as_deref()
        .and_then(|text| json_parse(text.as_bytes()).ok());
    let Some(req) = parsed else {
        complete_r2_error(&env.op_ctx, 400, "InvalidMetadata", "missing CF-R2-Request");
        return;
    };
    let req_method = req.get("method").and_then(JVal::as_str).unwrap_or("");
    if req_method == "list" {
        handle_list(&env, &req).await;
        return;
    }
    handle_single(&env, &req, req_method).await;
}

pub(crate) fn submit<H: WorkerHost + 'static>(submit: HostSubmitCtx) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_OBJ, |host, op, ctx| {
        Box::pin(handle_obj_op(host, op, ctx))
    })
}
