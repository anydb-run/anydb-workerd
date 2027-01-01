use core::cell::RefCell;
use core::fmt::Write as _;
use core::mem::ManuallyDrop;
use core::mem::align_of;
use core::mem::size_of;
use core::mem::take;
use core::str::from_utf8;

use anydb_spi_type::Datum;
use anydb_spi_type::SqlType;
use anydb_spi_worker::SqlFlatSink;
use anydb_spi_worker::SqlHost;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlStmtRef;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerResult;

use super::AW_HOST_SQL;
use super::HostOpCtx;
use super::HostSubmitCtx;
use super::ParsedHostOp;
use super::codec::FrameReader;
use super::codec::FrameWriter;
use super::is_unknown_commit_msg;
use super::submit_binding_op;
use crate::ffi::AW_OK;

const OUT_INIT_CAP: usize = 4096;
const OUT_MAX_RETAIN: usize = 1024 * 1024;
const SCRATCH_INIT_CAP: usize = 32;
const SCRATCH_MAX_RETAIN: usize = 4096;
const STACK_PARAM_CAP: usize = 16;
const MAX_BIN_STMTS: usize = 4096;
const MAX_BIN_PARAMS: usize = 65536;

const BIN_VERSION_1: u8 = 1;
const FLAG_KEEP_ROW: u8 = 0x01;
const FLAG_IS_BATCH: u8 = 0x02;
const FLAG_FORMAT_NONE: u8 = 0x04;
const FLAG_MASK: u8 = FLAG_KEEP_ROW | FLAG_IS_BATCH | FLAG_FORMAT_NONE;

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_INT64: u8 = 2;
const TAG_FLOAT64: u8 = 3;
const TAG_TEXT: u8 = 4;
const TAG_BYTEA: u8 = 5;

const STMT_HDR_LEN: usize = 25;

thread_local! {
    static SQL_BIN_BUF: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(OUT_INIT_CAP));
    static SQL_FMT_BUF: RefCell<String> = RefCell::new(String::with_capacity(256));
    static SQL_PARAM_SCRATCH: RefCell<(Vec<Datum<'static>>, Vec<(&'static str, usize, usize)>)> =
        const { RefCell::new((Vec::new(), Vec::new())) };
    static SQL_STMT_SCRATCH: RefCell<Vec<SqlStmtRef<'static>>> = const { RefCell::new(Vec::new()) };
}

struct BinOutGuard(Vec<u8>);

fn take_tls<T: Default + 'static>(cell: &'static std::thread::LocalKey<RefCell<T>>) -> T {
    cell.try_with(|c| {
        c.try_borrow_mut()
            .map(|mut v| take(&mut *v))
            .unwrap_or_default()
    })
    .unwrap_or_default()
}

fn put_tls<T: 'static>(cell: &'static std::thread::LocalKey<RefCell<T>>, val: T) {
    let _ = cell.try_with(|c| c.try_borrow_mut().map(|mut s| *s = val));
}

fn take_bin_buf() -> BinOutGuard {
    let mut buf = take_tls(&SQL_BIN_BUF);
    buf.clear();
    if buf.capacity() < OUT_INIT_CAP {
        buf.reserve(OUT_INIT_CAP);
    }
    BinOutGuard(buf)
}

impl Drop for BinOutGuard {
    fn drop(&mut self) {
        let mut buf = take(&mut self.0);
        buf.clear();
        if buf.capacity() > OUT_MAX_RETAIN {
            buf.shrink_to(OUT_INIT_CAP);
        }
        put_tls(&SQL_BIN_BUF, buf);
    }
}

fn reuse_empty_vec<TFrom, TTo>(mut vec: Vec<TFrom>) -> Vec<TTo> {
    vec.clear();
    assert_eq!(size_of::<TFrom>(), size_of::<TTo>());
    assert_eq!(align_of::<TFrom>(), align_of::<TTo>());
    let mut md = ManuallyDrop::new(vec);
    let ptr = md.as_mut_ptr().cast::<TTo>();
    let cap = md.capacity();
    // SAFETY: `vec` was cleared (`len == 0`) and `TFrom`/`TTo` differ only in lifetime,
    // sharing identical size and alignment, so transferring the empty backing allocation is sound.
    unsafe { Vec::from_raw_parts(ptr, 0, cap) }
}

struct SqlParamGuard<'a> {
    params: Vec<Datum<'a>>,
    spans: Vec<(&'a str, usize, usize)>,
}

struct SqlStmtGuard<'b> {
    stmts: Vec<SqlStmtRef<'b>>,
}

fn take_sql_params<'a>() -> SqlParamGuard<'a> {
    let (params, spans) = take_tls(&SQL_PARAM_SCRATCH);
    SqlParamGuard {
        params: reuse_empty_vec(params),
        spans: reuse_empty_vec(spans),
    }
}

fn take_sql_stmts<'b>() -> SqlStmtGuard<'b> {
    SqlStmtGuard {
        stmts: reuse_empty_vec(take_tls(&SQL_STMT_SCRATCH)),
    }
}

fn shrink_if_over<T>(v: &mut Vec<T>) {
    if v.capacity() > SCRATCH_MAX_RETAIN {
        v.shrink_to(SCRATCH_INIT_CAP);
    }
}

impl Drop for SqlParamGuard<'_> {
    fn drop(&mut self) {
        let mut params: Vec<Datum<'static>> = reuse_empty_vec(take(&mut self.params));
        let mut spans: Vec<(&'static str, usize, usize)> = reuse_empty_vec(take(&mut self.spans));
        shrink_if_over(&mut params);
        shrink_if_over(&mut spans);
        put_tls(&SQL_PARAM_SCRATCH, (params, spans));
    }
}

impl Drop for SqlStmtGuard<'_> {
    fn drop(&mut self) {
        let mut stmts: Vec<SqlStmtRef<'static>> = reuse_empty_vec(take(&mut self.stmts));
        shrink_if_over(&mut stmts);
        put_tls(&SQL_STMT_SCRATCH, stmts);
    }
}

struct BinSqlReader<'a>(FrameReader<'a>);

impl<'a> BinSqlReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self(FrameReader::new(buf))
    }

    fn remaining(&self) -> usize {
        self.0.remaining()
    }

    fn read_arr<const N: usize>(&mut self, msg: &'static str) -> Result<[u8; N], &'static str> {
        self.0.read_bytes(N)?.try_into().map_err(|_| msg)
    }

    fn read_u8(&mut self) -> Result<u8, &'static str> {
        Ok(self.read_arr::<1>("invalid u8 frame")?[0])
    }

    fn read_u32_le(&mut self) -> Result<u32, &'static str> {
        self.0.read_u32_le()
    }

    fn read_i64_le(&mut self) -> Result<i64, &'static str> {
        Ok(i64::from_le_bytes(self.read_arr::<8>("invalid i64 frame")?))
    }

    fn read_f64_le(&mut self) -> Result<f64, &'static str> {
        Ok(f64::from_bits(u64::from_le_bytes(
            self.read_arr::<8>("invalid f64 frame")?,
        )))
    }

    fn read_len_bytes(&mut self) -> Result<&'a [u8], &'static str> {
        self.0.read_len_bytes()
    }

    fn read_len_str(&mut self) -> Result<&'a str, &'static str> {
        from_utf8(self.read_len_bytes()?).map_err(|_| "invalid UTF-8 in SQL binary frame")
    }

    fn read_param(&mut self) -> Result<Datum<'a>, &'static str> {
        match self.read_u8()? {
            TAG_NULL => Ok(Datum::Null),
            TAG_BOOL => match self.read_u8()? {
                0 => Ok(Datum::Bool(false)),
                1 => Ok(Datum::Bool(true)),
                _ => Err("invalid SQL bool parameter"),
            },
            TAG_INT64 => Ok(Datum::Int8(self.read_i64_le()?)),
            TAG_FLOAT64 => Ok(Datum::Float8(self.read_f64_le()?)),
            TAG_TEXT => Ok(Datum::Text(self.read_len_str()?)),
            TAG_BYTEA => Ok(Datum::Bytea(self.read_len_bytes()?)),
            _ => Err("invalid SQL parameter tag"),
        }
    }
}

fn read_bin_header<'a>(body: &'a [u8]) -> Result<(u8, usize, BinSqlReader<'a>), &'static str> {
    let mut reader = BinSqlReader::new(body);
    if reader.read_u8()? != BIN_VERSION_1 {
        return Err("unsupported SQL binary frame version");
    }
    let flags = reader.read_u8()?;
    if (flags & !FLAG_MASK) != 0 {
        return Err("invalid SQL binary frame flags");
    }
    let stmt_cnt = reader.read_u32_le()? as usize;
    if stmt_cnt == 0 {
        return Err("no SQL statements");
    }
    if stmt_cnt > MAX_BIN_STMTS || stmt_cnt > reader.remaining() / 8 {
        return Err("SQL statement count out of range");
    }
    Ok((flags, stmt_cnt, reader))
}

fn parse_bin_params<'a>(
    mut reader: BinSqlReader<'a>,
    stmt_cnt: usize,
    out: &mut SqlParamGuard<'a>,
) -> Result<(), &'static str> {
    out.spans.reserve(stmt_cnt);
    for _ in 0..stmt_cnt {
        let sql = reader.read_len_str()?;
        let param_cnt = reader.read_u32_le()? as usize;
        if param_cnt > MAX_BIN_PARAMS || param_cnt > reader.remaining() {
            return Err("SQL parameter count out of range");
        }
        let start = out.params.len();
        out.params.reserve(param_cnt);
        for _ in 0..param_cnt {
            out.params.push(reader.read_param()?);
        }
        out.spans.push((sql, start, out.params.len()));
    }
    if reader.remaining() != 0 {
        return Err("trailing bytes in SQL request frame");
    }
    Ok(())
}

fn build_stmt_refs<'a, 'b>(
    params: &'b [Datum<'a>],
    spans: &[(&'a str, usize, usize)],
    out: &mut Vec<SqlStmtRef<'b>>,
) where
    'a: 'b,
{
    out.reserve(spans.len());
    for &(sql, start, end) in spans {
        out.push(SqlStmtRef {
            sql,
            param_li: &params[start..end],
        });
    }
}

#[inline]
fn db_err(msg: &str) -> WorkerErr {
    WorkerErr::Db(Box::from(msg))
}

#[inline]
fn hex_nibble(b: u8) -> WorkerResult<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(db_err("invalid hex digit in bytea result")),
    }
}

fn write_pg_bytea_raw(out: &mut Vec<u8>, raw: &[u8]) -> WorkerResult<()> {
    out.push(TAG_BYTEA);
    let len_pos = out.len();
    out.extend_from_slice(&[0_u8; 4]);
    if let Some(hex) = raw.strip_prefix(b"\\x") {
        let (pairs, rem) = hex.as_chunks::<2>();
        if !rem.is_empty() {
            return Err(db_err("odd hex length in bytea result"));
        }
        out.reserve(pairs.len());
        for &[hi, lo] in pairs {
            out.push((hex_nibble(hi)? << 4) | hex_nibble(lo)?);
        }
    } else {
        let mut idx = 0;
        while idx < raw.len() {
            let byte = if raw[idx] != b'\\' {
                idx += 1;
                raw[idx - 1]
            } else if raw.get(idx + 1) == Some(&b'\\') {
                idx += 2;
                b'\\'
            } else if let (
                Some(&d0 @ b'0'..=b'3'),
                Some(&d1 @ b'0'..=b'7'),
                Some(&d2 @ b'0'..=b'7'),
            ) = (raw.get(idx + 1), raw.get(idx + 2), raw.get(idx + 3))
            {
                idx += 4;
                ((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0')
            } else {
                return Err(db_err("invalid escape in bytea result"));
            };
            out.push(byte);
        }
    }
    let bytea_len =
        u32::try_from(out.len() - len_pos - 4).map_err(|_| db_err("bytea cell exceeds u32"))?;
    out[len_pos..len_pos + 4].copy_from_slice(&bytea_len.to_le_bytes());
    Ok(())
}

fn write_bin_len_bytes(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) -> WorkerResult<()> {
    let len = u32::try_from(bytes.len()).map_err(|_| db_err("SQL cell length exceeds u32"))?;
    out.push(tag);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn write_i64_cell(out: &mut Vec<u8>, val: i64) {
    out.push(TAG_INT64);
    out.extend_from_slice(&val.to_le_bytes());
}

fn write_finite_f64_bin(out: &mut Vec<u8>, val: f64) {
    if val.is_finite() {
        out.push(TAG_FLOAT64);
        out.extend_from_slice(&val.to_bits().to_le_bytes());
    } else {
        out.push(TAG_NULL);
    }
}

fn write_typed_bin_cell(out: &mut Vec<u8>, ty: SqlType, bytes: &[u8]) -> WorkerResult<()> {
    if ty == SqlType::Bytea {
        return write_pg_bytea_raw(out, bytes);
    }
    let text = from_utf8(bytes)
        .map_err(|_| WorkerErr::Db(format!("invalid UTF-8 in SQL column {ty:?}").into()))?;
    match ty {
        SqlType::Bool => match text {
            "t" | "true" | "1" => out.extend_from_slice(&[TAG_BOOL, 1]),
            "f" | "false" | "0" => out.extend_from_slice(&[TAG_BOOL, 0]),
            _ => {
                return Err(WorkerErr::Db(
                    format!("invalid boolean cell `{text}`").into(),
                ));
            }
        },
        SqlType::Int1
        | SqlType::Uint1
        | SqlType::Int2
        | SqlType::Uint2
        | SqlType::Int4
        | SqlType::Uint4
        | SqlType::Int8
        | SqlType::Oid => {
            let val = text
                .parse::<i64>()
                .map_err(|e| WorkerErr::Db(format!("invalid integer cell `{text}`: {e}").into()))?;
            write_i64_cell(out, val);
        }
        SqlType::Float4 | SqlType::Float8 => {
            let val = text
                .parse::<f64>()
                .map_err(|e| WorkerErr::Db(format!("invalid float cell `{text}`: {e}").into()))?;
            write_finite_f64_bin(out, val);
        }
        _ => write_bin_len_bytes(out, TAG_TEXT, text.as_bytes())?,
    }
    Ok(())
}

fn write_large_int_bin(out: &mut Vec<u8>, v: i128) {
    match i64::try_from(v) {
        Ok(i) => write_i64_cell(out, i),
        Err(_) => write_finite_f64_bin(out, v as f64),
    }
}

fn write_datum_bin(out: &mut Vec<u8>, val: Datum<'_>) -> WorkerResult<()> {
    match val {
        Datum::Null => out.push(TAG_NULL),
        Datum::Bool(b) => out.extend_from_slice(&[TAG_BOOL, u8::from(b)]),
        Datum::Int1(v) => write_i64_cell(out, i64::from(v)),
        Datum::Uint1(v) => write_i64_cell(out, i64::from(v)),
        Datum::Int2(v) => write_i64_cell(out, i64::from(v)),
        Datum::Uint2(v) => write_i64_cell(out, i64::from(v)),
        Datum::Int4(v) => write_i64_cell(out, i64::from(v)),
        Datum::Uint4(v) => write_i64_cell(out, i64::from(v)),
        Datum::Int8(v) => write_i64_cell(out, v),
        Datum::Oid(v) => write_i64_cell(out, i64::from(v)),
        Datum::Uint8(v) => write_large_int_bin(out, i128::from(v)),
        Datum::Int128(v) => write_large_int_bin(out, v.get()),
        Datum::Uint128(v) => write_large_int_bin(out, i128::try_from(v.get()).unwrap_or(i128::MAX)),
        Datum::Float4(v) => write_finite_f64_bin(out, f64::from(v)),
        Datum::Float8(v) => write_finite_f64_bin(out, v),
        Datum::Text(s) => write_bin_len_bytes(out, TAG_TEXT, s.as_bytes())?,
        Datum::Bytea(b) => write_bin_len_bytes(out, TAG_BYTEA, b)?,
        other => SQL_FMT_BUF.with(|cell| {
            let mut tmp = cell.borrow_mut();
            tmp.clear();
            let _ = write!(tmp, "{other:?}");
            let res = write_bin_len_bytes(out, TAG_TEXT, tmp.as_bytes());
            tmp.clear();
            res
        })?,
    }
    Ok(())
}

struct BinSqlSink {
    out: BinOutGuard,
    none_format: bool,
    stmt_cnt: usize,
    stmt_open: bool,
    stmt_hdr_off: usize,
    row_cnt_off: usize,
    col_cnt: usize,
    row_cnt: usize,
}

impl BinSqlSink {
    fn new(none_format: bool) -> Self {
        let mut out = take_bin_buf();
        out.0.extend_from_slice(&[1, 0, 0, 0, 0]);
        Self {
            out,
            none_format,
            stmt_cnt: 0,
            stmt_open: false,
            stmt_hdr_off: 0,
            row_cnt_off: 0,
            col_cnt: 0,
            row_cnt: 0,
        }
    }

    fn finish(&mut self) -> WorkerResult<()> {
        let cnt = u32::try_from(self.stmt_cnt).map_err(|_| db_err("SQL stmt count exceeds u32"))?;
        self.out.0[1..5].copy_from_slice(&cnt.to_le_bytes());
        Ok(())
    }

    fn open_row(&mut self, got: usize, expected: Option<usize>) -> WorkerResult<bool> {
        if !self.stmt_open {
            self.begin_stmt(&[])?;
        }
        let exp = expected.unwrap_or(self.col_cnt);
        if got != exp || exp != self.col_cnt {
            return Err(WorkerErr::Db(
                format!(
                    "SQL row column count mismatch: expected {} cols, got {got} cells",
                    self.col_cnt
                )
                .into(),
            ));
        }
        self.row_cnt += 1;
        Ok(!self.none_format)
    }
}

impl SqlFlatSink for BinSqlSink {
    fn begin_stmt(&mut self, col_li: &[(&str, SqlType)]) -> WorkerResult<()> {
        if self.stmt_open {
            return Ok(());
        }
        let col_cnt =
            u32::try_from(col_li.len()).map_err(|_| db_err("SQL column count exceeds u32"))?;
        self.stmt_hdr_off = self.out.0.len();
        self.out.0.extend_from_slice(&[0_u8; STMT_HDR_LEN]);
        self.out.0.extend_from_slice(&col_cnt.to_le_bytes());
        for &(name, _) in col_li {
            let len =
                u32::try_from(name.len()).map_err(|_| db_err("SQL column name exceeds u32"))?;
            self.out.0.extend_from_slice(&len.to_le_bytes());
            self.out.0.extend_from_slice(name.as_bytes());
        }
        self.row_cnt_off = self.out.0.len();
        self.out.0.extend_from_slice(&[0_u8; 4]);
        self.stmt_open = true;
        self.col_cnt = col_li.len();
        self.row_cnt = 0;
        Ok(())
    }

    fn push_flat_row(
        &mut self,
        buf: &[u8],
        span_li: &[(u32, u32)],
        col_ty_li: &[SqlType],
    ) -> WorkerResult<()> {
        if !self.open_row(span_li.len(), Some(col_ty_li.len()))? {
            return Ok(());
        }
        for (&(pos, len), &ty) in span_li.iter().zip(col_ty_li.iter()) {
            if pos == u32::MAX {
                self.out.0.push(TAG_NULL);
            } else {
                let slice = buf
                    .get(pos as usize..(pos as usize).saturating_add(len as usize))
                    .ok_or_else(|| db_err("flat row span out of bounds"))?;
                write_typed_bin_cell(&mut self.out.0, ty, slice)?;
            }
        }
        Ok(())
    }

    fn push_slice_row(
        &mut self,
        cell_li: &[Option<&[u8]>],
        col_ty_li: &[SqlType],
    ) -> WorkerResult<()> {
        if !self.open_row(cell_li.len(), Some(col_ty_li.len()))? {
            return Ok(());
        }
        for (&cell, &ty) in cell_li.iter().zip(col_ty_li.iter()) {
            match cell {
                Some(bytes) => write_typed_bin_cell(&mut self.out.0, ty, bytes)?,
                None => self.out.0.push(TAG_NULL),
            }
        }
        Ok(())
    }

    fn push_datum_row(&mut self, row: &[Datum<'_>]) -> WorkerResult<()> {
        if !self.open_row(row.len(), None)? {
            return Ok(());
        }
        for &val in row {
            write_datum_bin(&mut self.out.0, val)?;
        }
        Ok(())
    }

    fn end_stmt(&mut self, meta: SqlMeta) -> WorkerResult<()> {
        if !self.stmt_open {
            self.begin_stmt(&[])?;
        }
        let duration_ms = meta.duration_us as f64 / 1000.0;
        let hdr = &mut self.out.0[self.stmt_hdr_off..self.stmt_hdr_off + STMT_HDR_LEN];
        hdr[0..8].copy_from_slice(&duration_ms.to_bits().to_le_bytes());
        hdr[8..16].copy_from_slice(&meta.changes.to_le_bytes());
        hdr[16..24].copy_from_slice(&(meta.last_row_id.unwrap_or(0) as u64).to_le_bytes());
        hdr[24] = u8::from(meta.last_row_id.is_some());
        let row_cnt =
            u32::try_from(self.row_cnt).map_err(|_| db_err("SQL row count exceeds u32"))?;
        self.out.0[self.row_cnt_off..self.row_cnt_off + 4].copy_from_slice(&row_cnt.to_le_bytes());
        self.stmt_cnt += 1;
        self.stmt_open = false;
        self.col_cnt = 0;
        self.row_cnt = 0;
        Ok(())
    }
}

fn write_bin_error(buf: &mut Vec<u8>, msg: &str) {
    buf.clear();
    let mut writer = FrameWriter::new(buf);
    writer.write_u8(0);
    writer.write_len_bytes(msg.as_bytes());
}

async fn exec_sql_bin<H: WorkerHost>(
    sql_host: &H::Sql<'_>,
    body: &[u8],
    sink: &mut BinSqlSink,
) -> Result<(), String> {
    let (flags, stmt_cnt, mut reader) = read_bin_header(body).map_err(String::from)?;
    let keep_row = (flags & FLAG_KEEP_ROW) != 0;
    if (flags & FLAG_IS_BATCH) == 0 && stmt_cnt == 1 {
        let sql = reader.read_len_str().map_err(String::from)?;
        let param_cnt = reader.read_u32_le().map_err(String::from)? as usize;
        if param_cnt > MAX_BIN_PARAMS || param_cnt > reader.remaining() {
            return Err(String::from("SQL parameter count out of range"));
        }
        let mut stack = [Datum::Null; STACK_PARAM_CAP];
        let mut param_guard = (param_cnt > STACK_PARAM_CAP).then(take_sql_params);
        let param_li = if let Some(pg) = param_guard.as_mut() {
            pg.params.reserve(param_cnt);
            for _ in 0..param_cnt {
                pg.params.push(reader.read_param().map_err(String::from)?);
            }
            &pg.params[..]
        } else {
            for dst in &mut stack[..param_cnt] {
                *dst = reader.read_param().map_err(String::from)?;
            }
            &stack[..param_cnt]
        };
        if reader.remaining() != 0 {
            return Err(String::from("trailing bytes in SQL request frame"));
        }
        let stmt_ref = SqlStmtRef { sql, param_li };
        return sql_host
            .query_flat_into(&stmt_ref, keep_row, sink)
            .await
            .map_err(|e| e.to_string());
    }
    let mut param_guard = take_sql_params();
    parse_bin_params(reader, stmt_cnt, &mut param_guard).map_err(String::from)?;
    let mut stmt_guard = take_sql_stmts();
    build_stmt_refs(
        &param_guard.params,
        &param_guard.spans,
        &mut stmt_guard.stmts,
    );
    sql_host
        .batch_flat_into(&stmt_guard.stmts, sink)
        .await
        .map_err(|e| e.to_string())
}

async fn handle_sql_bin<H: WorkerHost + 'static>(host: &H, op: ParsedHostOp, op_ctx: HostOpCtx) {
    let format_none = op.body.get(1).is_some_and(|&f| (f & FLAG_FORMAT_NONE) != 0);
    let mut sink = BinSqlSink::new(format_none);
    let res: Result<(), String> = match host.sql_binding(&op.binding) {
        Ok(sql_host) => match exec_sql_bin::<H>(&sql_host, &op.body, &mut sink).await {
            Ok(()) => sink.finish().map_err(|e| e.to_string()),
            Err(msg) => Err(msg),
        },
        Err(err) => Err(err.to_string()),
    };
    if op_ctx.is_cancelled() {
        return;
    }
    if let Err(msg) = res {
        if is_unknown_commit_msg(&msg) {
            op_ctx.mark_unknown_commit();
        }
        write_bin_error(&mut sink.out.0, &msg);
    }
    op_ctx.complete_payload(AW_OK, 200, &[], &sink.out.0);
}

pub(crate) fn submit<H: WorkerHost + 'static>(submit: HostSubmitCtx) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_SQL, |host, op, ctx| {
        Box::pin(handle_sql_bin(host, op, ctx))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_str(buf: &mut Vec<u8>, s: &str) {
        buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
        buf.extend_from_slice(s.as_bytes());
    }

    #[test]
    fn bin_req_decodes_borrowed_slices_and_rejects_malformed() {
        let mut req = vec![BIN_VERSION_1, FLAG_KEEP_ROW | FLAG_IS_BATCH];
        req.extend_from_slice(&1_u32.to_le_bytes());
        push_str(&mut req, "SELECT $1");
        req.extend_from_slice(&6_u32.to_le_bytes());
        req.extend_from_slice(&[TAG_NULL, TAG_BOOL, 1, TAG_INT64]);
        req.extend_from_slice(&(-42_i64).to_le_bytes());
        req.push(TAG_FLOAT64);
        req.extend_from_slice(&3.5_f64.to_bits().to_le_bytes());
        req.push(TAG_TEXT);
        push_str(&mut req, "hello");
        req.push(TAG_BYTEA);
        req.extend_from_slice(&3_u32.to_le_bytes());
        req.extend_from_slice(&[0x00, 0x7f, 0xff]);
        {
            let (flags, cnt, reader) = read_bin_header(&req).unwrap();
            assert_eq!(flags, FLAG_KEEP_ROW | FLAG_IS_BATCH);
            let mut param_guard = take_sql_params();
            parse_bin_params(reader, cnt, &mut param_guard).unwrap();
            let mut stmt_guard = take_sql_stmts();
            build_stmt_refs(
                &param_guard.params,
                &param_guard.spans,
                &mut stmt_guard.stmts,
            );
            assert_eq!(stmt_guard.stmts[0].sql, "SELECT $1");
            let exp = [
                Datum::Null,
                Datum::Bool(true),
                Datum::Int8(-42),
                Datum::Float8(3.5),
                Datum::Text("hello"),
                Datum::Bytea(&[0, 127, 255]),
            ];
            assert_eq!(stmt_guard.stmts[0].param_li, &exp);
            for bad in [
                &[][..],
                &[2, 1, 1, 0, 0, 0],
                &[1, 0x80, 1, 0, 0, 0],
                &[1, 1, 0, 0, 0, 0],
                &[1, 1, 1, 0, 0, 0, 5, 0, 0, 0, b'a'],
                &[1, 1, 1, 0, 0, 0, 1, 0, 0, 0, b'q', 1, 0, 0, 0, 9],
                &[1, 1, 1, 0, 0, 0, 1, 0, 0, 0, b'q', 1, 0, 0, 0, 1, 2],
            ] {
                let mut pg = take_sql_params();
                let res =
                    read_bin_header(bad).and_then(|(_, c, r)| parse_bin_params(r, c, &mut pg));
                assert!(res.is_err());
            }
        }
        req.push(0xaa);
        let (_, cnt2, r2) = read_bin_header(&req).unwrap();
        assert!(parse_bin_params(r2, cnt2, &mut take_sql_params()).is_err());
    }

    #[test]
    fn bin_sink_streams_bytea_floats_and_none_format() {
        let mut sink = BinSqlSink::new(false);
        let cols = [
            ("b_hex", SqlType::Bytea),
            ("b_esc", SqlType::Bytea),
            ("f_nan", SqlType::Float8),
            ("f_inf", SqlType::Float8),
            ("f_ok", SqlType::Float8),
            ("flag", SqlType::Bool),
            ("num", SqlType::Int8),
            ("nil", SqlType::Text),
        ];
        sink.begin_stmt(&cols).unwrap();
        let tys: Vec<_> = cols.iter().map(|c| c.1).collect();
        let raw_cells: [Option<&[u8]>; 8] = [
            Some(b"\\x007fff"),
            Some(b"\\\\\\001\\377x"),
            Some(b"NaN"),
            Some(b"-Infinity"),
            Some(b"2.5"),
            Some(b"t"),
            Some(b"-99"),
            None,
        ];
        sink.push_slice_row(&raw_cells, &tys).unwrap();
        let meta = SqlMeta {
            changes: 3,
            last_row_id: Some(77),
            duration_us: 1500,
        };
        sink.end_stmt(meta).unwrap();
        sink.finish().unwrap();
        let mut r = BinSqlReader::new(&sink.out.0);
        assert_eq!(r.read_u8().unwrap(), 1);
        assert_eq!(r.read_u32_le().unwrap(), 1);
        assert_eq!(r.read_f64_le().unwrap(), 1.5);
        assert_eq!(r.read_i64_le().unwrap(), 3);
        assert_eq!(r.read_i64_le().unwrap(), 77);
        assert_eq!(r.read_u8().unwrap(), 1);
        assert_eq!(r.read_u32_le().unwrap(), 8);
        for (name, _) in cols {
            assert_eq!(r.read_len_str().unwrap(), name);
        }
        assert_eq!(r.read_u32_le().unwrap(), 1);
        let mut exp = Vec::from(&[TAG_BYTEA, 3, 0, 0, 0, 0, 127, 255][..]);
        exp.extend_from_slice(&[TAG_BYTEA, 4, 0, 0, 0, b'\\', 1, 255, b'x']);
        exp.extend_from_slice(&[TAG_NULL, TAG_NULL, TAG_FLOAT64]);
        exp.extend_from_slice(&2.5_f64.to_bits().to_le_bytes());
        exp.extend_from_slice(&[TAG_BOOL, 1, TAG_INT64]);
        exp.extend_from_slice(&(-99_i64).to_le_bytes());
        exp.push(TAG_NULL);
        assert_eq!(&sink.out.0[sink.out.0.len() - r.remaining()..], &exp);
        assert!(write_pg_bytea_raw(&mut Vec::new(), b"\\x0").is_err());
        assert!(write_pg_bytea_raw(&mut Vec::new(), b"\\9").is_err());
        let mut flat_sink = BinSqlSink::new(false);
        flat_sink.begin_stmt(&[("a", SqlType::Bytea)]).unwrap();
        let (f_spans, f_tys) = (&[(0, 4)], &[SqlType::Bytea]);
        flat_sink.push_flat_row(b"\\xab", f_spans, f_tys).unwrap();
        assert!(flat_sink.out.0.ends_with(&[TAG_BYTEA, 1, 0, 0, 0, 0xab]));
        let mut none_sink = BinSqlSink::new(true);
        none_sink.begin_stmt(&[("x", SqlType::Int8)]).unwrap();
        none_sink.push_datum_row(&[Datum::Int8(123)]).unwrap();
        none_sink.end_stmt(SqlMeta::default()).unwrap();
        none_sink.finish().unwrap();
        assert_eq!(none_sink.out.0.len(), 39);
        assert_eq!(&none_sink.out.0[35..], &1_u32.to_le_bytes());
        let mut err_buf = Vec::new();
        write_bin_error(&mut err_buf, "boom");
        assert_eq!(&err_buf, &[0, 4, 0, 0, 0, b'b', b'o', b'o', b'm']);
        let mut zero_col = BinSqlSink::new(false);
        zero_col.begin_stmt(&[]).unwrap();
        assert!(zero_col.push_datum_row(&[Datum::Int8(1)]).is_err());
    }
}
