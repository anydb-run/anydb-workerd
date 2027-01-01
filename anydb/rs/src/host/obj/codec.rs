use std::cell::RefCell;
use std::fmt::Write as _;

use anydb_spi_worker::ObjHttpMeta;
use anydb_spi_worker::ObjOnlyIf;
use anydb_spi_worker::ObjPutExOpt;
use anydb_spi_worker::ObjRichMeta;
use anydb_spi_worker::PutCond;

use super::super::codec::push_json_str;
use crate::json::JVal;

const U64_UNSET: u64 = u64::MAX;
const JSON_BUF_INIT_CAP: usize = 512;
const JSON_BUF_MAX_RETAIN: usize = 1024 * 1024;

thread_local! {
    static OBJ_JSON_BUF: RefCell<String> = RefCell::new(String::with_capacity(JSON_BUF_INIT_CAP));
}

/// Runs `f` against a reusable thread-local JSON string buffer, shrinking oversized buffers on exit.
pub(super) fn with_json_buf<R>(f: impl FnOnce(&mut String) -> R) -> R {
    OBJ_JSON_BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        if buf.capacity() < JSON_BUF_INIT_CAP {
            buf.reserve(JSON_BUF_INIT_CAP);
        }
        let res = f(&mut buf);
        buf.clear();
        if buf.capacity() > JSON_BUF_MAX_RETAIN {
            buf.shrink_to(JSON_BUF_INIT_CAP);
        }
        res
    })
}

fn http_meta_is_empty(f: &ObjHttpMeta) -> bool {
    f.content_type.is_none()
        && f.content_language.is_none()
        && f.content_disposition.is_none()
        && f.content_encoding.is_none()
        && f.cache_control.is_none()
        && f.cache_expiry_ms.is_none()
}

fn push_http_fields(out: &mut String, f: &ObjHttpMeta) {
    out.push_str(",\"httpFields\":{");
    let mut first = true;
    for (name, val) in [
        ("contentType", f.content_type.as_deref()),
        ("contentLanguage", f.content_language.as_deref()),
        ("contentDisposition", f.content_disposition.as_deref()),
        ("contentEncoding", f.content_encoding.as_deref()),
        ("cacheControl", f.cache_control.as_deref()),
    ] {
        if let Some(v) = val {
            if !first {
                out.push(',');
            }
            first = false;
            push_json_str(out, name);
            out.push(':');
            push_json_str(out, v);
        }
    }
    if let Some(expiry) = f.cache_expiry_ms {
        if !first {
            out.push(',');
        }
        let _ = write!(out, "\"cacheExpiry\":{expiry}");
    }
    out.push('}');
}

pub(super) fn push_rich_meta_json(
    out: &mut String,
    rich: &ObjRichMeta,
    range: Option<(u64, u64)>,
    include_http: bool,
    include_custom: bool,
) {
    let info = &rich.meta;
    let ver_hi = if info.version == 0 {
        info.etag
    } else {
        info.version
    };
    out.push_str("{\"name\":");
    push_json_str(out, info.key.as_str());
    let _ = write!(
        out,
        ",\"version\":\"{ver_hi:016x}{:016x}\",\"size\":{},\"etag\":\"{:016x}{:016x}\",\"uploaded\":{}",
        info.etag, info.size_byte, info.etag, info.etag, rich.uploaded_ms
    );
    if include_http && !http_meta_is_empty(&rich.http_meta) {
        push_http_fields(out, &rich.http_meta);
    }
    if include_custom && !rich.custom_meta.is_empty() {
        out.push_str(",\"customFields\":[");
        for (idx, (k, v)) in rich.custom_meta.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"k\":");
            push_json_str(out, k);
            out.push_str(",\"v\":");
            push_json_str(out, v);
            out.push('}');
        }
        out.push(']');
    }
    if let Some((off, len)) = range {
        let _ = write!(out, ",\"range\":{{\"offset\":{off},\"length\":{len}}}");
    }
    out.push_str(",\"checksums\":{},\"storageClass\":\"Standard\"}");
}

pub(super) fn push_r2_error_json(out: &mut String, code: &str, message: &str) {
    out.clear();
    let v4code = match code {
        "NoSuchKey" => 10007,
        "PreconditionFailed" => 10031,
        "InvalidObjectName" => 10020,
        "InvalidRange" => 10039,
        _ => 10001,
    };
    let _ = write!(out, "{{\"version\":1,\"v4code\":{v4code},\"message\":");
    push_json_str(out, message);
    out.push('}');
}

pub(super) fn json_u64(val: &JVal) -> Option<u64> {
    match val {
        JVal::Num(n) if *n >= 0.0 && n.is_finite() => Some(*n as u64).filter(|v| *v != U64_UNSET),
        JVal::Str(s) => s.parse::<u64>().ok().filter(|v| *v != U64_UNSET),
        _ => None,
    }
}

fn parse_etag_u64(raw: &str) -> Option<u64> {
    let t = raw
        .trim()
        .strip_prefix("W/")
        .unwrap_or(raw.trim())
        .trim_matches('"');
    if t.len() == 32 && t.as_bytes()[..16] == t.as_bytes()[16..] {
        u64::from_str_radix(&t[..16], 16).ok()
    } else if t.len() == 16 {
        u64::from_str_radix(t, 16).ok()
    } else {
        None
    }
}

#[derive(Default)]
pub(super) struct ParsedOnlyIf {
    pub(super) etag_matches: Vec<Option<u64>>,
    pub(super) etag_match_wildcard: bool,
    pub(super) etag_does_not_match: Vec<Option<u64>>,
    pub(super) etag_not_match_wildcard: bool,
    pub(super) uploaded_before_ms: Option<u64>,
    pub(super) uploaded_after_ms: Option<u64>,
    pub(super) seconds_granularity: bool,
}

impl ParsedOnlyIf {
    pub(super) fn from_jval(val: &JVal) -> Self {
        let mut out = Self::default();
        for (field, list, wc) in [
            (
                "etagMatches",
                &mut out.etag_matches,
                &mut out.etag_match_wildcard,
            ),
            (
                "etagDoesNotMatch",
                &mut out.etag_does_not_match,
                &mut out.etag_not_match_wildcard,
            ),
        ] {
            if let Some(arr) = val.get(field).and_then(JVal::as_arr) {
                for item in arr {
                    if item.get("type").and_then(JVal::as_str) == Some("wildcard") {
                        *wc = true;
                    } else if let Some(s) = item.get("value").and_then(JVal::as_str) {
                        list.push(parse_etag_u64(s));
                    }
                }
            }
        }
        out.uploaded_before_ms = val.get("uploadedBefore").and_then(json_u64);
        out.uploaded_after_ms = val.get("uploadedAfter").and_then(json_u64);
        out.seconds_granularity = matches!(val.get("secondsGranularity"), Some(JVal::Bool(true)));
        out
    }

    pub(super) fn is_single_spi_compatible(&self) -> bool {
        !self.etag_not_match_wildcard
            && self.etag_matches.len() <= 1
            && self.etag_does_not_match.len() <= 1
            && self.etag_matches.iter().all(Option::is_some)
            && self.etag_does_not_match.iter().all(Option::is_some)
    }

    pub(super) fn to_spi(&self) -> Option<ObjOnlyIf> {
        if self.etag_matches.is_empty()
            && self.etag_does_not_match.is_empty()
            && self.uploaded_before_ms.is_none()
            && self.uploaded_after_ms.is_none()
        {
            return None;
        }
        let sec = self.seconds_granularity;
        Some(ObjOnlyIf {
            etag_matches: self.etag_matches.first().copied().flatten(),
            etag_does_not_match: self.etag_does_not_match.first().copied().flatten(),
            uploaded_before_ms: self.uploaded_before_ms.map(|ms| {
                if sec {
                    (ms / 1000).saturating_add(1).saturating_mul(1000)
                } else {
                    ms
                }
            }),
            uploaded_after_ms: self.uploaded_after_ms.map(|ms| {
                if sec {
                    (ms / 1000).saturating_mul(1000)
                } else {
                    ms
                }
            }),
        })
    }

    pub(super) fn matches_rich(&self, rich: &ObjRichMeta) -> bool {
        if self.etag_not_match_wildcard {
            return false;
        }
        let target = Some(rich.meta.etag);
        if !self.etag_matches.is_empty()
            && !self.etag_match_wildcard
            && !self.etag_matches.contains(&target)
        {
            return false;
        }
        if self.etag_does_not_match.contains(&target) {
            return false;
        }
        if let Some(spi) = self.to_spi() {
            if let Some(before) = spi.uploaded_before_ms
                && (rich.uploaded_ms == 0 || rich.uploaded_ms >= before)
            {
                return false;
            }
            if let Some(after) = spi.uploaded_after_ms
                && (rich.uploaded_ms == 0 || rich.uploaded_ms <= after)
            {
                return false;
            }
        }
        true
    }
}

pub(super) enum ParsedRange {
    None,
    Invalid,
    Slice {
        offset: Option<u64>,
        length: Option<u64>,
        suffix: Option<u64>,
    },
    ByteRange {
        start: u64,
        end: Option<u64>,
    },
}

fn parse_range_header(header: &str) -> ParsedRange {
    let Some(spec) = header.trim().strip_prefix("bytes=") else {
        return ParsedRange::Invalid;
    };
    if spec.contains(',') {
        return ParsedRange::Invalid;
    }
    let Some((left, right)) = spec.split_once('-') else {
        return ParsedRange::Invalid;
    };
    let (left, right) = (left.trim(), right.trim());
    if left.is_empty() {
        return match right.parse::<u64>() {
            Ok(suf) if suf > 0 => ParsedRange::Slice {
                offset: None,
                length: None,
                suffix: Some(suf),
            },
            _ => ParsedRange::Invalid,
        };
    }
    let Ok(start) = left.parse::<u64>() else {
        return ParsedRange::Invalid;
    };
    let end = if right.is_empty() {
        None
    } else {
        match right.parse::<u64>() {
            Ok(v) if v >= start => Some(v),
            _ => return ParsedRange::Invalid,
        }
    };
    ParsedRange::ByteRange { start, end }
}

pub(super) fn parse_req_range(req: &JVal) -> ParsedRange {
    if let Some(header) = req.get("rangeHeader").and_then(JVal::as_str) {
        return parse_range_header(header);
    }
    let Some(r) = req.get("range") else {
        return ParsedRange::None;
    };
    ParsedRange::Slice {
        offset: r.get("offset").and_then(json_u64),
        length: r.get("length").and_then(json_u64),
        suffix: r.get("suffix").and_then(json_u64),
    }
}

pub(super) fn resolve_range_against_size(
    parsed: &ParsedRange,
    total_size: u64,
) -> Result<Option<(u64, u64)>, &'static str> {
    match parsed {
        ParsedRange::None => Ok(None),
        ParsedRange::Invalid => Err("invalid range"),
        ParsedRange::Slice {
            offset,
            length,
            suffix,
        } => {
            if let Some(suf) = *suffix {
                if suf == 0 || total_size == 0 {
                    return Err("invalid suffix range");
                }
                let len = suf.min(total_size);
                return Ok(Some((total_size - len, len)));
            }
            let off = offset.unwrap_or(0);
            if total_size == 0 {
                return if off == 0 && length.unwrap_or(0) == 0 {
                    Ok(Some((0, 0)))
                } else {
                    Err("range offset out of bounds")
                };
            }
            if off >= total_size {
                return Err("range offset out of bounds");
            }
            let max_len = total_size - off;
            Ok(Some((off, length.map_or(max_len, |l| l.min(max_len)))))
        }
        ParsedRange::ByteRange { start, end } => {
            if *start >= total_size {
                return Err("range not satisfiable");
            }
            let last = end.unwrap_or(total_size - 1).min(total_size - 1);
            if last < *start {
                return Err("invalid range");
            }
            Ok(Some((*start, last - *start + 1)))
        }
    }
}

pub(super) fn parse_put_ex_opt(meta: &JVal) -> ObjPutExOpt {
    let mut opt = ObjPutExOpt::default();
    if let Some(http) = meta.get("httpFields") {
        let field = |name: &str| http.get(name).and_then(JVal::as_str).map(Box::from);
        opt.http_meta = ObjHttpMeta {
            content_type: field("contentType"),
            content_language: field("contentLanguage"),
            content_disposition: field("contentDisposition"),
            content_encoding: field("contentEncoding"),
            cache_control: field("cacheControl"),
            cache_expiry_ms: http.get("cacheExpiry").and_then(json_u64),
        };
    }
    if let Some(items) = meta.get("customFields").and_then(JVal::as_arr) {
        for item in items {
            if let (Some(k), Some(v)) = (
                item.get("k").and_then(JVal::as_str),
                item.get("v").and_then(JVal::as_str),
            ) {
                opt.custom_meta.push((Box::from(k), Box::from(v)));
            }
        }
    }
    if let Some(only_if) = meta.get("onlyIf") {
        let parsed = ParsedOnlyIf::from_jval(only_if);
        if parsed.etag_not_match_wildcard {
            opt.cond = PutCond::if_absent();
        } else {
            opt.only_if = parsed.to_spi();
        }
    }
    opt
}
