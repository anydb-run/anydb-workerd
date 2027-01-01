use core::cell::RefCell;
use core::fmt::Display;
use core::fmt::Write as _;
use core::mem::take;
use core::str::from_utf8;

use anydb_spi_type::Datum;
use anydb_spi_type::OwnedDatum;
use anydb_spi_type::SqlType;
use anydb_spi_worker::SqlFlatSink;
use anydb_spi_worker::SqlHost;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlStmt;
use anydb_spi_worker::SqlStmtRef;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerResult;

use super::AW_HOST_SQL;
use super::HostOpCtx;
use super::HostSubmitCtx;
use super::LocalBoxFuture;
use super::ParsedHostOp;
use super::codec::push_json_str;
use super::is_unknown_commit_msg;
use super::submit_binding_op;
use crate::ffi::AW_OK;

const OUT_INIT_CAP: usize = 4096;
const OUT_MAX_RETAIN: usize = 1024 * 1024;
const MAX_JSON_DEPTH: usize = 64;
const STACK_PARAM_CAP: usize = 16;

// Static decimal LUT preserves D1 `[0,1,255]` BLOB JSON arrays with zero per-byte allocation.
const BYTE_DEC_LUT: [&str; 256] = [
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16",
    "17", "18", "19", "20", "21", "22", "23", "24", "25", "26", "27", "28", "29", "30", "31", "32",
    "33", "34", "35", "36", "37", "38", "39", "40", "41", "42", "43", "44", "45", "46", "47", "48",
    "49", "50", "51", "52", "53", "54", "55", "56", "57", "58", "59", "60", "61", "62", "63", "64",
    "65", "66", "67", "68", "69", "70", "71", "72", "73", "74", "75", "76", "77", "78", "79", "80",
    "81", "82", "83", "84", "85", "86", "87", "88", "89", "90", "91", "92", "93", "94", "95", "96",
    "97", "98", "99", "100", "101", "102", "103", "104", "105", "106", "107", "108", "109", "110",
    "111", "112", "113", "114", "115", "116", "117", "118", "119", "120", "121", "122", "123",
    "124", "125", "126", "127", "128", "129", "130", "131", "132", "133", "134", "135", "136",
    "137", "138", "139", "140", "141", "142", "143", "144", "145", "146", "147", "148", "149",
    "150", "151", "152", "153", "154", "155", "156", "157", "158", "159", "160", "161", "162",
    "163", "164", "165", "166", "167", "168", "169", "170", "171", "172", "173", "174", "175",
    "176", "177", "178", "179", "180", "181", "182", "183", "184", "185", "186", "187", "188",
    "189", "190", "191", "192", "193", "194", "195", "196", "197", "198", "199", "200", "201",
    "202", "203", "204", "205", "206", "207", "208", "209", "210", "211", "212", "213", "214",
    "215", "216", "217", "218", "219", "220", "221", "222", "223", "224", "225", "226", "227",
    "228", "229", "230", "231", "232", "233", "234", "235", "236", "237", "238", "239", "240",
    "241", "242", "243", "244", "245", "246", "247", "248", "249", "250", "251", "252", "253",
    "254", "255",
];

thread_local! {
    static SQL_OUT_BUF: RefCell<String> = RefCell::new(String::with_capacity(OUT_INIT_CAP));
}

struct OutBufGuard(String);

fn take_out_buf() -> OutBufGuard {
    let mut buf = SQL_OUT_BUF
        .try_with(|c| {
            c.try_borrow_mut()
                .map(|mut s| take(&mut *s))
                .unwrap_or_default()
        })
        .unwrap_or_default();
    buf.clear();
    if buf.capacity() < OUT_INIT_CAP {
        buf.reserve(OUT_INIT_CAP);
    }
    OutBufGuard(buf)
}

impl Drop for OutBufGuard {
    fn drop(&mut self) {
        let mut buf = take(&mut self.0);
        buf.clear();
        if buf.capacity() > OUT_MAX_RETAIN {
            buf.shrink_to(OUT_INIT_CAP);
        }
        let _ = SQL_OUT_BUF.try_with(|c| {
            if let Ok(mut slot) = c.try_borrow_mut() {
                *slot = buf;
            }
        });
    }
}

struct JsonCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    fn peek_ws(&mut self) -> Option<u8> {
        while let Some(&b) = self.bytes.get(self.pos) {
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else {
                return Some(b);
            }
        }
        None
    }

    fn expect(&mut self, byte: u8) -> Result<(), String> {
        if self.peek_ws() == Some(byte) {
            self.pos += 1;
            Ok(())
        } else {
            Err(format!("expected `{}` at {}", byte as char, self.pos))
        }
    }

    fn eat_literal(&mut self, lit: &[u8]) -> Result<(), String> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(format!("invalid JSON literal at {}", self.pos))
        }
    }

    fn read_delimited(
        &mut self,
        open: u8,
        close: u8,
        mut item: impl FnMut(&mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        self.expect(open)?;
        if self.peek_ws() == Some(close) {
            self.pos += 1;
            return Ok(());
        }
        loop {
            item(self)?;
            match self.peek_ws() {
                Some(b',') => self.pos += 1,
                Some(b) if b == close => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => return Err(format!("expected `{}` at {}", close as char, self.pos)),
            }
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        let slice = self
            .bytes
            .get(self.pos..self.pos + 4)
            .ok_or_else(|| String::from("truncated unicode escape"))?;
        self.pos += 4;
        let hex = from_utf8(slice).map_err(|_| String::from("invalid unicode escape"))?;
        u16::from_str_radix(hex, 16).map_err(|_| String::from("invalid unicode hex"))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.expect(b'"')?;
        let mut out = String::new();
        loop {
            let start = self.pos;
            while matches!(self.bytes.get(self.pos), Some(&b) if b != b'"' && b != b'\\') {
                self.pos += 1;
            }
            let seg = from_utf8(&self.bytes[start..self.pos])
                .map_err(|_| String::from("invalid UTF-8 in JSON string"))?;
            let delim = *self.bytes.get(self.pos).ok_or("unterminated JSON string")?;
            self.pos += 1;
            if delim == b'"' {
                if out.is_empty() {
                    return Ok(String::from(seg));
                }
                out.push_str(seg);
                return Ok(out);
            }
            out.push_str(seg);
            let esc = *self.bytes.get(self.pos).ok_or("unterminated escape")?;
            self.pos += 1;
            match esc {
                b'"' | b'\\' | b'/' => out.push(esc as char),
                b'b' => out.push('\u{0008}'),
                b'f' => out.push('\u{000c}'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => self.push_uni_esc(&mut out)?,
                _ => return Err(String::from("invalid JSON string escape")),
            }
        }
    }

    fn push_uni_esc(&mut self, out: &mut String) -> Result<(), String> {
        let hi = self.parse_hex4()?;
        let cp = if (0xD800..=0xDBFF).contains(&hi)
            && self.bytes.get(self.pos..self.pos + 2) == Some(b"\\u")
        {
            self.pos += 2;
            let lo = self.parse_hex4()?;
            if (0xDC00..=0xDFFF).contains(&lo) {
                0x10000 + ((u32::from(hi) - 0xD800) << 10) + (u32::from(lo) - 0xDC00)
            } else {
                u32::from(hi)
            }
        } else {
            u32::from(hi)
        };
        if let Some(ch) = char::from_u32(cp) {
            out.push(ch);
        }
        Ok(())
    }

    fn parse_number(&mut self) -> Result<(Option<i64>, f64), String> {
        let start = self.pos;
        self.pos += usize::from(self.bytes.get(self.pos) == Some(&b'-'));
        let mut is_float = false;
        while let Some(&b) = self.bytes.get(self.pos) {
            if b.is_ascii_digit() {
                self.pos += 1;
            } else if matches!(b, b'.' | b'e' | b'E') {
                is_float = true;
                self.pos += 1;
                let has_sign = matches!(self.bytes.get(self.pos), Some(b'+' | b'-'));
                self.pos += usize::from(matches!(b, b'e' | b'E') && has_sign);
            } else {
                break;
            }
        }
        let raw = from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| String::from("invalid UTF-8 in JSON number"))?;
        if !is_float && let Ok(i) = raw.parse::<i64>() {
            return Ok((Some(i), i as f64));
        }
        let f = raw
            .parse::<f64>()
            .map_err(|_| format!("invalid JSON number `{raw}`"))?;
        Ok((None, f))
    }

    fn skip_val(&mut self, depth: usize) -> Result<(), String> {
        if depth >= MAX_JSON_DEPTH {
            return Err(String::from("JSON nesting limit exceeded"));
        }
        match self.peek_ws() {
            Some(b'n') => self.eat_literal(b"null"),
            Some(b't') => self.eat_literal(b"true"),
            Some(b'f') => self.eat_literal(b"false"),
            Some(b'"') => self.parse_string().map(|_| ()),
            Some(b'[') => self.read_delimited(b'[', b']', |c| c.skip_val(depth + 1)),
            Some(b'{') => self.read_delimited(b'{', b'}', |c| {
                let _ = c.parse_string()?;
                c.expect(b':')?;
                c.skip_val(depth + 1)
            }),
            Some(b'-' | b'0'..=b'9') => self.parse_number().map(|_| ()),
            _ => Err(format!("unexpected JSON token at {}", self.pos)),
        }
    }

    fn parse_byte_array(&mut self) -> Result<OwnedDatum, String> {
        let mut bytes = Vec::new();
        self.read_delimited(b'[', b']', |c| match c.peek_ws() {
            Some(b'-' | b'0'..=b'9') => {
                let (i, f) = c.parse_number()?;
                bytes.push(i.map_or(f as u8, |v| v as u8));
                Ok(())
            }
            _ => c.skip_val(1),
        })?;
        Ok(OwnedDatum::Bytea(bytes.into_boxed_slice()))
    }

    fn parse_param_datum(&mut self) -> Result<OwnedDatum, String> {
        match self.peek_ws() {
            Some(b'n') => self.eat_literal(b"null").map(|()| OwnedDatum::Null),
            Some(b't') => self.eat_literal(b"true").map(|()| OwnedDatum::Bool(true)),
            Some(b'f') => self.eat_literal(b"false").map(|()| OwnedDatum::Bool(false)),
            Some(b'"') => Ok(OwnedDatum::Text(self.parse_string()?.into_boxed_str())),
            Some(b'[') => self.parse_byte_array(),
            Some(b'{') => self
                .skip_val(1)
                .map(|()| OwnedDatum::Text(Box::from("[object]"))),
            Some(b'-' | b'0'..=b'9') => match self.parse_number()? {
                (Some(i), _) => Ok(OwnedDatum::Int8(i)),
                (None, f) => Ok(OwnedDatum::Float8(f)),
            },
            _ => Err(format!("unexpected param token at {}", self.pos)),
        }
    }

    fn parse_query_obj(&mut self) -> Result<SqlStmt, String> {
        let (mut sql, mut param_li) = (None, Vec::new());
        self.read_delimited(b'{', b'}', |c| {
            let key = c.parse_string()?;
            c.expect(b':')?;
            match key.as_str() {
                "sql" => {
                    sql = Some(c.parse_string()?);
                    Ok(())
                }
                "params" if c.peek_ws() == Some(b'[') => c.read_delimited(b'[', b']', |c| {
                    param_li.push(c.parse_param_datum()?);
                    Ok(())
                }),
                _ => c.skip_val(1),
            }
        })?;
        Ok(SqlStmt::new(sql.ok_or("missing sql")?).with_param_li(param_li))
    }
}

fn parse_d1_queries(body: &[u8]) -> Result<(Vec<SqlStmt>, bool), String> {
    let mut cursor = JsonCursor {
        bytes: body,
        pos: 0,
    };
    let (stmts, is_array) = match cursor.peek_ws() {
        Some(b'{') => (vec![cursor.parse_query_obj()?], false),
        Some(b'[') => {
            let mut stmts = Vec::new();
            cursor.read_delimited(b'[', b']', |c| {
                stmts.push(c.parse_query_obj()?);
                Ok(())
            })?;
            (stmts, true)
        }
        _ => return Err(String::from("invalid D1 request body")),
    };
    if cursor.peek_ws().is_some() {
        return Err(format!("trailing JSON bytes at {}", cursor.pos));
    }
    if stmts.is_empty() {
        return Err(String::from("no SQL statements"));
    }
    Ok((stmts, is_array))
}

#[inline]
fn hex_nibble(b: u8) -> WorkerResult<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(WorkerErr::Db(Box::from(
            "invalid hex digit in bytea result",
        ))),
    }
}

fn push_pg_bytea_dec_json(out: &mut String, raw: &[u8]) -> WorkerResult<()> {
    out.push('[');
    let mut first = true;
    let mut emit = |b: u8| {
        if !first {
            out.push(',');
        }
        first = false;
        out.push_str(BYTE_DEC_LUT[usize::from(b)]);
    };
    if let Some(hex) = raw.strip_prefix(b"\\x") {
        let (pairs, rem) = hex.as_chunks::<2>();
        if !rem.is_empty() {
            return Err(WorkerErr::Db(Box::from("odd hex length in bytea result")));
        }
        for &[hi, lo] in pairs {
            emit((hex_nibble(hi)? << 4) | hex_nibble(lo)?);
        }
        out.push(']');
        return Ok(());
    }
    let mut idx = 0;
    while idx < raw.len() {
        let byte = if raw[idx] != b'\\' {
            idx += 1;
            raw[idx - 1]
        } else if raw.get(idx + 1) == Some(&b'\\') {
            idx += 2;
            b'\\'
        } else if let (Some(&d0 @ b'0'..=b'3'), Some(&d1 @ b'0'..=b'7'), Some(&d2 @ b'0'..=b'7')) =
            (raw.get(idx + 1), raw.get(idx + 2), raw.get(idx + 3))
        {
            idx += 4;
            ((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0')
        } else {
            return Err(WorkerErr::Db(Box::from("invalid escape in bytea result")));
        };
        emit(byte);
    }
    out.push(']');
    Ok(())
}

#[inline]
fn valid_json_int(bytes: &[u8]) -> bool {
    match bytes.strip_prefix(b"-").unwrap_or(bytes) {
        [b'0'] => true,
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    }
}

fn valid_json_float(bytes: &[u8]) -> bool {
    let s = bytes.strip_prefix(b"-").unwrap_or(bytes);
    let mut i = s.iter().take_while(|b| b.is_ascii_digit()).count();
    if i == 0 || (i > 1 && s[0] == b'0') {
        return false;
    }
    if s.get(i) == Some(&b'.') {
        let frac = s[i + 1..].iter().take_while(|b| b.is_ascii_digit()).count();
        if frac == 0 {
            return false;
        }
        i += 1 + frac;
    }
    if matches!(s.get(i), Some(b'e' | b'E')) {
        i += 1 + usize::from(matches!(s.get(i + 1), Some(b'+' | b'-')));
        let exp = s[i..].iter().take_while(|b| b.is_ascii_digit()).count();
        if exp == 0 {
            return false;
        }
        i += exp;
    }
    i == s.len()
}

fn push_typed_raw_cell(out: &mut String, ty: SqlType, bytes: &[u8]) -> WorkerResult<()> {
    if ty == SqlType::Bytea {
        return push_pg_bytea_dec_json(out, bytes);
    }
    let text = from_utf8(bytes)
        .map_err(|_| WorkerErr::Db(format!("invalid UTF-8 in SQL column {ty:?}").into()))?;
    match ty {
        SqlType::Bool => match text {
            "t" | "true" | "1" => out.push_str("true"),
            "f" | "false" | "0" => out.push_str("false"),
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
        | SqlType::Oid => push_raw_int(out, bytes, text)?,
        SqlType::Float4 | SqlType::Float8 => {
            if valid_json_float(bytes) {
                out.push_str(text);
            } else {
                let val = text.parse::<f64>().map_err(|e| {
                    WorkerErr::Db(format!("invalid float cell `{text}`: {e}").into())
                })?;
                push_finite_f64(out, val);
            }
        }
        _ => push_json_str(out, text),
    }
    Ok(())
}

fn push_raw_int(out: &mut String, bytes: &[u8], text: &str) -> WorkerResult<()> {
    if valid_json_int(bytes) {
        out.push_str(text);
    } else {
        let val = text
            .parse::<i64>()
            .map_err(|e| WorkerErr::Db(format!("invalid integer cell `{text}`: {e}").into()))?;
        push_disp(out, val);
    }
    Ok(())
}

#[inline]
fn push_disp(out: &mut String, val: impl Display) {
    let _ = write!(out, "{val}");
}

#[inline]
fn push_finite_f64(out: &mut String, val: f64) {
    if val.is_finite() {
        let _ = write!(out, "{val}");
    } else {
        out.push_str("null");
    }
}

fn push_datum_json(out: &mut String, val: Datum<'_>) {
    match val {
        Datum::Null => out.push_str("null"),
        Datum::Bool(b) => out.push_str(if b { "true" } else { "false" }),
        Datum::Int1(v) => push_disp(out, v),
        Datum::Uint1(v) => push_disp(out, v),
        Datum::Int2(v) => push_disp(out, v),
        Datum::Uint2(v) => push_disp(out, v),
        Datum::Int4(v) => push_disp(out, v),
        Datum::Uint4(v) => push_disp(out, v),
        Datum::Int8(v) => push_disp(out, v),
        Datum::Uint8(v) => push_disp(out, v),
        Datum::Int128(v) => push_disp(out, v.get()),
        Datum::Uint128(v) => push_disp(out, v.get()),
        Datum::Oid(v) => push_disp(out, v),
        Datum::Float4(v) => push_finite_f64(out, f64::from(v)),
        Datum::Float8(v) => push_finite_f64(out, v),
        Datum::Text(s) => push_json_str(out, s),
        Datum::Bytea(bytes) => {
            out.push('[');
            for (idx, &byte) in bytes.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(BYTE_DEC_LUT[usize::from(byte)]);
            }
            out.push(']');
        }
        other => push_json_str(out, &format!("{other:?}")),
    }
}

struct JsonSqlSink {
    out: OutBufGuard,
    none_format: bool,
    stmt_idx: usize,
    stmt_open: bool,
    results_open: bool,
    row_cnt: usize,
}

impl JsonSqlSink {
    fn open_row(&mut self, got: usize, expected: Option<usize>) -> WorkerResult<bool> {
        if let Some(exp) = expected
            && got != exp
        {
            return Err(WorkerErr::Db(
                format!("SQL row column count mismatch: expected {exp} cols, got {got} cells")
                    .into(),
            ));
        }
        if !self.stmt_open {
            self.begin_stmt(&[])?;
        }
        if self.none_format {
            self.row_cnt += 1;
            return Ok(false);
        }
        if self.row_cnt > 0 {
            self.out.0.push(',');
        }
        self.out.0.push('[');
        Ok(true)
    }
}

impl SqlFlatSink for JsonSqlSink {
    fn begin_stmt(&mut self, col_li: &[(&str, SqlType)]) -> WorkerResult<()> {
        if !self.stmt_open {
            if self.stmt_idx > 0 {
                self.out.0.push(',');
            }
            self.out.0.push_str("{\"success\":true");
            self.stmt_open = true;
            self.results_open = false;
            self.row_cnt = 0;
        }
        if !self.none_format && !self.results_open {
            self.out.0.push_str(",\"results\":{\"columns\":[");
            for (idx, (name, _)) in col_li.iter().enumerate() {
                if idx > 0 {
                    self.out.0.push(',');
                }
                push_json_str(&mut self.out.0, name);
            }
            self.out.0.push_str("],\"rows\":[");
            self.results_open = true;
        }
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
        for (idx, (&(pos, len), &ty)) in span_li.iter().zip(col_ty_li.iter()).enumerate() {
            if idx > 0 {
                self.out.0.push(',');
            }
            if pos == u32::MAX {
                self.out.0.push_str("null");
            } else {
                let slice = buf
                    .get(pos as usize..(pos as usize).saturating_add(len as usize))
                    .ok_or_else(|| WorkerErr::Db(Box::from("flat row span out of bounds")))?;
                push_typed_raw_cell(&mut self.out.0, ty, slice)?;
            }
        }
        self.out.0.push(']');
        self.row_cnt += 1;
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
        for (idx, (&cell, &ty)) in cell_li.iter().zip(col_ty_li.iter()).enumerate() {
            if idx > 0 {
                self.out.0.push(',');
            }
            match cell {
                Some(bytes) => push_typed_raw_cell(&mut self.out.0, ty, bytes)?,
                None => self.out.0.push_str("null"),
            }
        }
        self.out.0.push(']');
        self.row_cnt += 1;
        Ok(())
    }

    fn push_datum_row(&mut self, row: &[Datum<'_>]) -> WorkerResult<()> {
        if !self.open_row(row.len(), None)? {
            return Ok(());
        }
        for (idx, &val) in row.iter().enumerate() {
            if idx > 0 {
                self.out.0.push(',');
            }
            push_datum_json(&mut self.out.0, val);
        }
        self.out.0.push(']');
        self.row_cnt += 1;
        Ok(())
    }

    fn end_stmt(&mut self, meta: SqlMeta) -> WorkerResult<()> {
        if !self.stmt_open {
            self.begin_stmt(&[])?;
        }
        if !self.none_format {
            self.out.0.push_str(if self.results_open {
                "]}"
            } else {
                ",\"results\":{\"columns\":[],\"rows\":[]}"
            });
        }
        let changed = if meta.changes > 0 { "true" } else { "false" };
        let _ = write!(
            self.out.0,
            ",\"meta\":{{\"duration\":{},\"rows_read\":{},\"rows_written\":{},\"changes\":{},\"last_row_id\":{},\"changed_db\":{},\"size_after\":0,\"served_by_primary\":true,\"total_attempts\":1}}}}",
            meta.duration_us as f64 / 1000.0,
            self.row_cnt,
            meta.changes,
            meta.changes,
            meta.last_row_id.unwrap_or(0),
            changed,
        );
        self.stmt_idx += 1;
        (self.stmt_open, self.results_open, self.row_cnt) = (false, false, 0);
        Ok(())
    }
}

async fn exec_sql_host<H: WorkerHost>(
    sql_host: &H::Sql<'_>,
    stmts: &[SqlStmt],
    is_array: bool,
    keep_row: bool,
    sink: &mut JsonSqlSink,
) -> WorkerResult<()> {
    let total: usize = stmts.iter().map(|s| s.param_li.len()).sum();
    let (mut stack, mut flat) = ([Datum::Null; STACK_PARAM_CAP], Vec::new());
    if !is_array && stmts.len() == 1 {
        let src = &stmts[0].param_li;
        let param_li = if src.len() <= STACK_PARAM_CAP {
            for (dst, item) in stack.iter_mut().zip(src) {
                *dst = item.as_datum();
            }
            &stack[..src.len()]
        } else {
            flat.extend(src.iter().map(OwnedDatum::as_datum));
            &flat[..]
        };
        let stmt_ref = SqlStmtRef {
            sql: &stmts[0].sql,
            param_li,
        };
        return sql_host.query_flat_into(&stmt_ref, keep_row, sink).await;
    }
    flat.reserve(total);
    for stmt in stmts {
        flat.extend(stmt.param_li.iter().map(OwnedDatum::as_datum));
    }
    let mut off = 0;
    let refs: Vec<SqlStmtRef<'_>> = stmts
        .iter()
        .map(|s| {
            let end = off + s.param_li.len();
            let stmt_ref = SqlStmtRef {
                sql: &s.sql,
                param_li: &flat[off..end],
            };
            off = end;
            stmt_ref
        })
        .collect();
    sql_host.batch_flat_into(&refs, sink).await
}

async fn handle_sql<H: WorkerHost + 'static>(host: &H, op: ParsedHostOp, op_ctx: HostOpCtx) {
    let format = op
        .url
        .split_once("resultsFormat=")
        .and_then(|(_, rest)| rest.split('&').next())
        .unwrap_or("ROWS_AND_COLUMNS");
    let mut sink = JsonSqlSink {
        out: take_out_buf(),
        none_format: format == "NONE",
        stmt_idx: 0,
        stmt_open: false,
        results_open: false,
        row_cnt: 0,
    };
    let res: Result<(), String> = match parse_d1_queries(&op.body) {
        Ok((stmts, is_array)) => match host.sql_binding(&op.binding) {
            Ok(sql_host) => {
                sink.out.0.push('[');
                let keep_row = !op.url.contains("/execute");
                exec_sql_host::<H>(&sql_host, &stmts, is_array, keep_row, &mut sink)
                    .await
                    .map(|()| sink.out.0.push(']'))
                    .map_err(|e| e.to_string())
            }
            Err(err) => Err(err.to_string()),
        },
        Err(msg) => Err(msg),
    };
    if op_ctx.is_cancelled() {
        return;
    }
    if let Err(msg) = res {
        if is_unknown_commit_msg(&msg) {
            op_ctx.mark_unknown_commit();
        }
        sink.out.0.clear();
        sink.out.0.push_str("[{\"success\":false,\"error\":");
        push_json_str(&mut sink.out.0, &msg);
        sink.out.0.push_str("}]");
    }
    op_ctx.complete_payload(
        AW_OK,
        200,
        &[("content-type", "application/json")],
        sink.out.0.as_bytes(),
    );
}

fn handle_sql_op<'a, H: WorkerHost + 'static>(
    host: &'a H,
    op: ParsedHostOp,
    op_ctx: HostOpCtx,
) -> LocalBoxFuture<'a> {
    Box::pin(handle_sql(host, op, op_ctx))
}

pub(crate) fn submit<H: WorkerHost + 'static>(submit: HostSubmitCtx) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_SQL, handle_sql_op)
}
