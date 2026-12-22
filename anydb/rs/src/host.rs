use std::ffi::{CStr, CString, c_char, c_void};
use std::ptr;
use std::slice;
use std::time::Duration;

use anydb_spi_worker::{
  HeaderItem, WorkerMethod, WorkerReq, WorkerRes, WorkerResult, WorkerHost,
};

use crate::ffi::{AW_OK, AwHeader, AwHostCompleteFn, AwHostOp, AwHostResult};

const AW_HOST_FETCH: i32 = 1;
pub(crate) const AW_ERR_HOST: i32 = -5;
pub(crate) const AW_ERR_UNSUPPORTED: i32 = -6;
const HOST_TIMEOUT: Duration = Duration::from_secs(30);
const HOST_MAX_RES_BYTE: usize = 64 * 1024 * 1024;

pub(crate) fn wake_fd(fd: i32) {
  let value: u64 = 1;
  // SAFETY: writes an 8-byte eventfd counter to an owned fd.
  unsafe {
    let _ = libc::write(fd, ptr::from_ref(&value).cast::<c_void>(), 8);
  }
}

pub(crate) fn cstr_raw(ptr: *const c_char) -> String {
  if ptr.is_null() {
    return String::new();
  }
  // SAFETY: C ABI strings remain NUL-terminated for the callback duration.
  unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned()
}

pub(crate) fn copy_bytes(ptr: *const u8, len: usize) -> Vec<u8> {
  if ptr.is_null() || len == 0 {
    return Vec::new();
  }
  // SAFETY: C ABI buffer covers len bytes for the callback duration.
  unsafe { slice::from_raw_parts(ptr, len) }.to_vec()
}

fn method_from(raw: &str) -> WorkerMethod {
  match raw {
    "GET" => WorkerMethod::Get,
    "HEAD" => WorkerMethod::Head,
    "POST" => WorkerMethod::Post,
    "PUT" => WorkerMethod::Put,
    "PATCH" => WorkerMethod::Patch,
    "DELETE" => WorkerMethod::Delete,
    "OPTIONS" => WorkerMethod::Options,
    _ => WorkerMethod::Get,
  }
}

fn complete_error(complete: AwHostCompleteFn, ctx: *mut c_void, status: i32, message: &str) {
  let msg = CString::new(message).unwrap_or_default();
  let result = AwHostResult {
    status,
    http_status: 0,
    message: msg.as_ptr(),
    body: ptr::null(),
    body_len: 0,
    headers: ptr::null(),
    header_count: 0,
    stream: ptr::null(),
  };
  // SAFETY: C++ consumes the result synchronously before returning.
  unsafe { complete(ctx, &result) };
}

fn complete_fetch(
  complete: AwHostCompleteFn,
  ctx: *mut c_void,
  wake: i32,
  res: WorkerResult<WorkerRes>,
) {
  match res {
    Ok(res) => {
      let names: Vec<CString> = res
        .header_li
        .iter()
        .map(|h| CString::new(h.name.as_ref()).unwrap_or_default())
        .collect();
      let values: Vec<CString> = res
        .header_li
        .iter()
        .map(|h| CString::new(h.val.as_ref()).unwrap_or_default())
        .collect();
      let headers: Vec<AwHeader> = names
        .iter()
        .zip(values.iter())
        .map(|(name, value)| AwHeader {
          name: name.as_ptr(),
          value: value.as_ptr(),
        })
        .collect();
      let result = AwHostResult {
        status: AW_OK,
        http_status: i32::from(res.status),
        message: ptr::null(),
        body: res.body.as_ptr(),
        body_len: res.body.len(),
        headers: if headers.is_empty() { ptr::null() } else { headers.as_ptr() },
        header_count: headers.len(),
        stream: ptr::null(),
      };
      // SAFETY: C++ copies the result synchronously before returning.
      unsafe { complete(ctx, &result) };
    }
    Err(err) => complete_error(complete, ctx, AW_ERR_HOST, &err.to_string()),
  }
  wake_fd(wake);
}

pub struct HostBridge<H: WorkerHost> {
  pub host: *const H,
  pub wake_fd: i32,
}

impl<H: WorkerHost> HostBridge<H> {
  pub fn new(host: &H, wake_fd: i32) -> Self {
    Self { host: ptr::from_ref(host), wake_fd }
  }
}

pub unsafe extern "C" fn fetch_submit<H: WorkerHost + 'static>(
  user_data: *mut c_void,
  _op_id: u64,
  op: *const AwHostOp,
  complete: AwHostCompleteFn,
  complete_ctx: *mut c_void,
) -> i32 {
  if user_data.is_null() || op.is_null() {
    return AW_ERR_HOST;
  }
  // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
  let bridge = unsafe { &*(user_data as *const HostBridge<H>) };
  // SAFETY: op stays valid for this callback and fields are copied immediately.
  let op = unsafe { &*op };
  if op.kind != AW_HOST_FETCH || op.request.is_null() {
    return AW_ERR_UNSUPPORTED;
  }
  // SAFETY: request is owned by the C++ host call state during this callback.
  let request = unsafe { &*op.request };
  let method = method_from(&cstr_raw(request.method));
  let url = cstr_raw(request.url).into_boxed_str();
  let mut header_li = Vec::new();
  if !request.headers.is_null() && request.header_count > 0 {
    // SAFETY: headers contains header_count entries for this callback.
    let headers = unsafe { slice::from_raw_parts(request.headers, request.header_count) };
    for h in headers {
      header_li.push(HeaderItem::new(cstr_raw(h.name), cstr_raw(h.value)));
    }
  }
  let req = WorkerReq {
    method,
    url,
    header_li,
    body: copy_bytes(request.body, request.body_len),
  };
  let host = bridge.host;
  let wake = bridge.wake_fd;
  hio::spawn_local(async move {
    // SAFETY: host outlives the engine and every in-flight call.
    let host_ref = unsafe { &*host };
    let result = host_ref.fetch(req, HOST_TIMEOUT, HOST_MAX_RES_BYTE).await;
    complete_fetch(complete, complete_ctx, wake, result);
  });
  AW_OK
}

pub unsafe extern "C" fn unsupported_submit(
  _user_data: *mut c_void,
  _op_id: u64,
  _op: *const AwHostOp,
  _complete: AwHostCompleteFn,
  _complete_ctx: *mut c_void,
) -> i32 {
  AW_ERR_UNSUPPORTED
}

pub unsafe extern "C" fn host_wake<H: WorkerHost>(user_data: *mut c_void) {
  if user_data.is_null() {
    return;
  }
  // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
  let bridge = unsafe { &*(user_data as *const HostBridge<H>) };
  wake_fd(bridge.wake_fd);
}

use anydb_spi_worker::{
  ObjCall, ObjCallRes, ObjGetOpt, ObjGetRes, ObjInfo, ObjPutOpt, SqlCallKind, SqlMeta, SqlRes,
  SqlStmt, SqlVal,
};
use crate::json::{JVal, parse as json_parse, quote};

pub(crate) fn complete_payload(
  complete: AwHostCompleteFn,
  ctx: *mut c_void,
  wake: i32,
  status: i32,
  http_status: i32,
  header_pairs: &[(&str, &str)],
  body: &[u8],
) {
  let names: Vec<CString> = header_pairs.iter().map(|(n, _)| CString::new(*n).unwrap_or_default()).collect();
  let values: Vec<CString> = header_pairs.iter().map(|(_, v)| CString::new(*v).unwrap_or_default()).collect();
  let headers: Vec<AwHeader> = names
    .iter()
    .zip(values.iter())
    .map(|(name, value)| AwHeader { name: name.as_ptr(), value: value.as_ptr() })
    .collect();
  let result = AwHostResult {
    status,
    http_status,
    message: ptr::null(),
    body: body.as_ptr(),
    body_len: body.len(),
    headers: if headers.is_empty() { ptr::null() } else { headers.as_ptr() },
    header_count: headers.len(),
    stream: ptr::null(),
  };
  // SAFETY: C++ copies the result synchronously before returning.
  unsafe { complete(ctx, &result) };
  wake_fd(wake);
}

fn header_value(request: &crate::ffi::AwRequest, target: &str) -> Option<String> {
  if request.headers.is_null() || request.header_count == 0 {
    return None;
  }
  // SAFETY: headers covers header_count entries for this callback.
  let headers = unsafe { slice::from_raw_parts(request.headers, request.header_count) };
  for h in headers {
    if cstr_raw(h.name).eq_ignore_ascii_case(target) {
      return Some(cstr_raw(h.value));
    }
  }
  None
}

fn json_to_sqlval(val: &JVal) -> SqlVal {
  match val {
    JVal::Null => SqlVal::Null,
    JVal::Bool(b) => SqlVal::Bool(*b),
    JVal::Num(n) if n.fract() == 0.0 => SqlVal::I64(*n as i64),
    JVal::Num(n) => SqlVal::F64(*n),
    JVal::Str(s) => SqlVal::Text(s.clone().into_boxed_str()),
    JVal::Arr(items) => {
      let bytes: Vec<u8> = items
        .iter()
        .filter_map(|v| if let JVal::Num(n) = v { Some(*n as u8) } else { None })
        .collect();
      SqlVal::Blob(bytes)
    }
    JVal::Obj(_) => SqlVal::Text(Box::from("[object]")),
  }
}

fn sqlval_to_json(val: &SqlVal) -> String {
  match val {
    SqlVal::Null => String::from("null"),
    SqlVal::Bool(b) => String::from(if *b { "true" } else { "false" }),
    SqlVal::I64(v) => v.to_string(),
    SqlVal::F64(v) => v.to_string(),
    SqlVal::Text(s) => quote(s),
    SqlVal::Blob(bytes) => {
      let list: Vec<String> = bytes.iter().map(|b| b.to_string()).collect();
      format!("[{}]", list.join(","))
    }
  }
}

fn sql_meta_json(meta: &SqlMeta, row_cnt: usize) -> String {
  let changed = meta.changes > 0;
  format!(
    "{{\"duration\":{},\"rows_read\":{},\"rows_written\":{},\"changes\":{},\"last_row_id\":{},\"changed_db\":{},\"size_after\":0,\"served_by_primary\":true,\"total_attempts\":1}}",
    meta.duration_us as f64 / 1000.0,
    row_cnt,
    meta.changes,
    meta.changes,
    meta.last_row_id.unwrap_or(0),
    if changed { "true" } else { "false" }
  )
}

fn sql_result_json(res: &SqlRes, format: &str) -> String {
  let meta = sql_meta_json(&res.meta, res.row_li.len());
  if format == "NONE" {
    return format!("{{\"success\":true,\"meta\":{meta}}}");
  }
  let cols: Vec<String> = res.col_li.iter().map(|c| quote(c)).collect();
  let rows: Vec<String> = res
    .row_li
    .iter()
    .map(|row| {
      let cells: Vec<String> = row.iter().map(sqlval_to_json).collect();
      format!("[{}]", cells.join(","))
    })
    .collect();
  format!(
    "{{\"success\":true,\"meta\":{meta},\"results\":{{\"columns\":[{}],\"rows\":[{}]}}}}",
    cols.join(","),
    rows.join(",")
  )
}

fn parse_d1_queries(body: &[u8]) -> Result<Vec<SqlStmt>, String> {
  let root = json_parse(body)?;
  let query_li: Vec<&JVal> = match &root {
    JVal::Arr(items) => items.iter().collect(),
    JVal::Obj(_) => vec![&root],
    _ => return Err(String::from("invalid D1 request body")),
  };
  let mut stmts = Vec::new();
  for query in query_li {
    let sql = query
      .get("sql")
      .and_then(JVal::as_str)
      .ok_or_else(|| String::from("missing sql"))?;
    let mut stmt = SqlStmt::new(sql);
    if let Some(params) = query.get("params").and_then(JVal::as_arr) {
      stmt = stmt.with_param_li(params.iter().map(json_to_sqlval).collect::<Vec<SqlVal>>());
    }
    stmts.push(stmt);
  }
  Ok(stmts)
}

pub unsafe extern "C" fn sql_submit<H: WorkerHost + 'static>(
  user_data: *mut c_void,
  _op_id: u64,
  op: *const AwHostOp,
  complete: AwHostCompleteFn,
  complete_ctx: *mut c_void,
) -> i32 {
  if user_data.is_null() || op.is_null() {
    return AW_ERR_HOST;
  }
  // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
  let bridge = unsafe { &*(user_data as *const HostBridge<H>) };
  // SAFETY: op stays valid for this callback and fields are copied immediately.
  let op = unsafe { &*op };
  if op.request.is_null() {
    return AW_ERR_UNSUPPORTED;
  }
  // SAFETY: request is owned by the C++ host call state during this callback.
  let request = unsafe { &*op.request };
  let binding = cstr_raw(op.binding);
  let url = cstr_raw(request.url);
  let body = copy_bytes(request.body, request.body_len);
  let host = bridge.host;
  let wake = bridge.wake_fd;
  hio::spawn_local(async move {
    let result = async {
      let stmts = parse_d1_queries(&body)?;
      if stmts.is_empty() {
        return Err(String::from("no SQL statements"));
      }
      let kind = if stmts.len() > 1 {
        SqlCallKind::Batch
      } else if url.contains("/execute") {
        SqlCallKind::Run
      } else {
        SqlCallKind::All
      };
      let format = url
        .split_once("resultsFormat=")
        .and_then(|(_, rest)| rest.split('&').next())
        .unwrap_or("ROWS_AND_COLUMNS");
      // SAFETY: host outlives the engine and every in-flight call.
      let host_ref = unsafe { &*host };
      match host_ref.sql(&binding, kind, &stmts).await {
        Ok(res_li) => {
          let mut items = Vec::new();
          for (idx, stmt) in stmts.iter().enumerate() {
            let res = res_li.get(idx).cloned().unwrap_or_default();
            let _ = stmt;
            items.push(sql_result_json(&res, format));
          }
          Ok(format!("[{}]", items.join(",")))
        }
        Err(err) => Ok(format!(
          "[{{\"success\":false,\"error\":{}}}]",
          quote(&err.to_string())
        )),
      }
    }
    .await;
    match result {
      Ok(text) => {
        complete_payload(
          complete,
          complete_ctx,
          wake,
          AW_OK,
          200,
          &[("content-type", "application/json")],
          text.as_bytes(),
          );
      }
      Err(message) => complete_payload(
        complete,
        complete_ctx,
        wake,
        AW_OK,
        200,
        &[("content-type", "application/json")],
        format!("[{{\"success\":false,\"error\":{}}}]", quote(&message)).as_bytes(),
        ),
    }
  });
  AW_OK
}

fn r2_meta_json(info: &ObjInfo) -> String {
  let hex_etag = format!("{:016x}{:016x}", info.etag, info.etag);
  format!(
    "{{\"name\":{},\"version\":{},\"size\":{},\"etag\":{},\"uploaded\":0,\"httpFields\":{{}},\"customFields\":[],\"range\":{{\"offset\":0,\"length\":{}}},\"checksums\":{{}},\"storageClass\":\"Standard\"}}",
    quote(&info.key),
    quote(&hex_etag),
    info.size_byte,
    quote(&hex_etag),
    info.size_byte
  )
}

fn r2_error_json(code: &str, message: &str) -> String {
  let v4code = match code {
    "NoSuchKey" => 10007,
    "PreconditionFailed" => 10031,
    "InvalidObjectName" => 10020,
    "InvalidRange" => 10039,
    _ => 10001,
  };
  format!("{{\"version\":1,\"v4code\":{v4code},\"message\":{}}}", quote(message))
}

fn complete_r2_meta(
  complete: AwHostCompleteFn,
  ctx: *mut c_void,
  wake: i32,
  meta: &str,
  body: &[u8],
) {
  let size = meta.len().to_string();
  complete_payload(
    complete,
    ctx,
    wake,
    AW_OK,
    200,
    &[("CF-R2-Metadata-Size", &size)],
    body,
    );
}

fn r2_not_found(complete: AwHostCompleteFn, ctx: *mut c_void, wake: i32, message: &str) {
  let err = r2_error_json("NoSuchKey", message);
  complete_payload(
    complete,
    ctx,
    wake,
    AW_OK,
    404,
    &[("CF-R2-Error", &err)],
    &[],
    );
}

pub unsafe extern "C" fn obj_submit<H: WorkerHost + 'static>(
  user_data: *mut c_void,
  _op_id: u64,
  op: *const AwHostOp,
  complete: AwHostCompleteFn,
  complete_ctx: *mut c_void,
) -> i32 {
  if user_data.is_null() || op.is_null() {
    return AW_ERR_HOST;
  }
  // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
  let bridge = unsafe { &*(user_data as *const HostBridge<H>) };
  // SAFETY: op stays valid for this callback and fields are copied immediately.
  let op = unsafe { &*op };
  if op.request.is_null() {
    return AW_ERR_UNSUPPORTED;
  }
  // SAFETY: request is owned by the C++ host call state during this callback.
  let request = unsafe { &*op.request };
  let binding = cstr_raw(op.binding);
  let method = cstr_raw(request.method);
  let r2_req = header_value(request, "CF-R2-Request");
  let meta_size = header_value(request, "CF-R2-Metadata-Size").and_then(|v| v.parse::<usize>().ok());
  let body = copy_bytes(request.body, request.body_len);
  let host = bridge.host;
  let wake = bridge.wake_fd;
  hio::spawn_local(async move {
    // SAFETY: host outlives the engine and every in-flight call.
    let host_ref = unsafe { &*host };
    if method == "PUT" {
      let Some(meta_len) = meta_size else {
        complete_payload(complete, complete_ctx, wake, AW_OK, 400, &[("CF-R2-Error", &r2_error_json("InvalidMetadata", "missing metadata size"))], &[]);
        return;
      };
      if meta_len > body.len() {
        complete_payload(complete, complete_ctx, wake, AW_OK, 400, &[("CF-R2-Error", &r2_error_json("InvalidMetadata", "truncated metadata"))], &[]);
        return;
      }
      let Ok(meta) = json_parse(&body[..meta_len]) else {
        complete_payload(complete, complete_ctx, wake, AW_OK, 400, &[("CF-R2-Error", &r2_error_json("InvalidMetadata", "bad metadata"))], &[]);
        return;
      };
      let req_method = meta.get("method").and_then(JVal::as_str).unwrap_or("");
      if req_method == "put" {
        let Some(key) = meta.get("object").and_then(JVal::as_str) else {
          complete_payload(complete, complete_ctx, wake, AW_OK, 400, &[("CF-R2-Error", &r2_error_json("InvalidMetadata", "missing object"))], &[]);
          return;
        };
        let data = body[meta_len..].to_vec();
        match host_ref.obj(&binding, ObjCall::Put { key: Box::from(key), data, opt: ObjPutOpt::default() }).await {
          Ok(ObjCallRes::Put(Some(info))) => {
            let meta_json = r2_meta_json(&info);
            complete_r2_meta(complete, complete_ctx, wake, &meta_json, meta_json.as_bytes());
          }
          Ok(_) => complete_payload(complete, complete_ctx, wake, AW_OK, 412, &[("CF-R2-Error", &r2_error_json("PreconditionFailed", "object exists"))], &[]),
          Err(err) => complete_payload(complete, complete_ctx, wake, AW_OK, 500, &[("CF-R2-Error", &r2_error_json("InternalError", &err.to_string()))], &[]),
        }
        return;
      }
      if req_method == "delete" {
        let keys: Vec<String> = meta
          .get("objects")
          .and_then(JVal::as_arr)
          .map(|items| items.iter().filter_map(|v| v.as_str().map(String::from)).collect())
          .or_else(|| meta.get("object").and_then(JVal::as_str).map(|k| vec![String::from(k)]))
          .unwrap_or_default();
        match host_ref.obj(&binding, ObjCall::Delete { key_li: keys.into_iter().map(String::into_boxed_str).collect() }).await {
          Ok(_) => complete_payload(complete, complete_ctx, wake, AW_OK, 200, &[], &[]),
          Err(err) => complete_payload(complete, complete_ctx, wake, AW_OK, 500, &[("CF-R2-Error", &r2_error_json("InternalError", &err.to_string()))], &[]),
        }
        return;
      }
      complete_payload(complete, complete_ctx, wake, AW_OK, 405, &[], &[]);
      return;
    }
    let parsed = r2_req.as_deref().and_then(|text| json_parse(text.as_bytes()).ok());
    let Some(req) = parsed else {
      complete_payload(complete, complete_ctx, wake, AW_OK, 400, &[("CF-R2-Error", &r2_error_json("InvalidMetadata", "missing CF-R2-Request"))], &[]);
      return;
    };
    let req_method = req.get("method").and_then(JVal::as_str).unwrap_or("");
    if req_method == "list" {
      let prefix = req.get("prefix").and_then(JVal::as_str).map(Box::from);
      let cursor = req.get("cursor").and_then(JVal::as_str).map(Box::from);
      let delimiter = req.get("delimiter").and_then(JVal::as_str).map(Box::from);
      let limit = req
        .get("limit")
        .and_then(|v| if let JVal::Num(n) = v { Some(*n as usize) } else { None })
        .unwrap_or(1000)
        .clamp(1, 1000);
      match host_ref.obj(&binding, ObjCall::List { opt: anydb_spi_worker::ObjListOpt { prefix, limit, cursor, delimiter } }).await {
        Ok(ObjCallRes::List(list)) => {
          let objects: Vec<String> = list.object_li.iter().map(r2_meta_json).collect();
          let prefixes: Vec<String> = list.delimited_prefix_li.iter().map(|p| quote(p)).collect();
          let cursor_text = list.cursor.as_deref().map(quote).unwrap_or_else(|| String::from("\"\""));
          let meta_json = format!(
            "{{\"objects\":[{}],\"truncated\":{},\"cursor\":{},\"delimitedPrefixes\":[{}]}}",
            objects.join(","),
            if list.truncated { "true" } else { "false" },
            cursor_text,
            prefixes.join(",")
          );
          complete_r2_meta(complete, complete_ctx, wake, &meta_json, meta_json.as_bytes());
        }
        Ok(_) => complete_r2_meta(complete, complete_ctx, wake, "{\"objects\":[],\"truncated\":false,\"delimitedPrefixes\":[]}", b"{\"objects\":[],\"truncated\":false,\"delimitedPrefixes\":[]}"),
        Err(err) => complete_payload(complete, complete_ctx, wake, AW_OK, 500, &[("CF-R2-Error", &r2_error_json("InternalError", &err.to_string()))], &[]),
      }
      return;
    }
    let Some(key) = req.get("object").and_then(JVal::as_str) else {
      complete_payload(complete, complete_ctx, wake, AW_OK, 400, &[("CF-R2-Error", &r2_error_json("InvalidMetadata", "missing object"))], &[]);
      return;
    };
    match req_method {
      "head" => match host_ref.obj(&binding, ObjCall::Head { key: Box::from(key) }).await {
        Ok(ObjCallRes::Head(Some(info))) => {
          let meta_json = r2_meta_json(&info);
          complete_r2_meta(complete, complete_ctx, wake, &meta_json, meta_json.as_bytes());
        }
        Ok(_) => r2_not_found(complete, complete_ctx, wake, key),
        Err(err) => complete_payload(complete, complete_ctx, wake, AW_OK, 500, &[("CF-R2-Error", &r2_error_json("InternalError", &err.to_string()))], &[]),
      },
      "get" => match host_ref.obj(&binding, ObjCall::Get { key: Box::from(key), opt: ObjGetOpt::default() }).await {
        Ok(ObjCallRes::Get(ObjGetRes::Body(body))) => {
          let meta_json = r2_meta_json(&body.info);
          let mut payload = meta_json.as_bytes().to_vec();
          payload.extend_from_slice(&body.data);
          let size = meta_json.len().to_string();
          complete_payload(complete, complete_ctx, wake, AW_OK, 200, &[("CF-R2-Metadata-Size", &size)], &payload);
        }
        Ok(ObjCallRes::Get(ObjGetRes::NotFound)) => r2_not_found(complete, complete_ctx, wake, key),
        Ok(ObjCallRes::Get(ObjGetRes::PreconditionFailed(info))) => {
          let meta_json = r2_meta_json(&info);
          let err = r2_error_json("PreconditionFailed", "precondition failed");
          let size = meta_json.len().to_string();
          complete_payload(complete, complete_ctx, wake, AW_OK, 412, &[("CF-R2-Error", &err), ("CF-R2-Metadata-Size", &size)], meta_json.as_bytes());
        }
        Ok(_) => r2_not_found(complete, complete_ctx, wake, key),
        Err(err) => complete_payload(complete, complete_ctx, wake, AW_OK, 500, &[("CF-R2-Error", &r2_error_json("InternalError", &err.to_string()))], &[]),
      },
      _ => complete_payload(complete, complete_ctx, wake, AW_OK, 405, &[], &[]),
    }
  });
  AW_OK
}

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use anydb_spi_worker::SocketStream;
use crate::ffi::{AwHostStream, AwStreamDoneFn};

const AW_HOST_CONNECT: i32 = 2;
const STREAM_TIMEOUT: Duration = Duration::from_secs(30);

#[repr(C)]
struct HostStreamState<H: WorkerHost + 'static> {
  table: AwHostStream,
  stream: Rc<RefCell<Option<H::Stream>>>,
  closed: Rc<Cell<bool>>,
  wake_fd: i32,
}

unsafe fn stream_done(done: AwStreamDoneFn, ctx: *mut c_void, status: i32, message: &str, data: &[u8]) {
  let msg = if status == AW_OK { CString::default() } else { CString::new(message).unwrap_or_default() };
  // SAFETY: C++ consumes the callback data synchronously before returning.
  unsafe {
    done(
      ctx,
      status,
      if status == AW_OK { ptr::null() } else { msg.as_ptr() },
      if data.is_empty() { ptr::null() } else { data.as_ptr() },
      data.len(),
    );
  }
}

unsafe extern "C" fn stream_read<H: WorkerHost + 'static>(
  user_data: *mut c_void,
  _op_id: u64,
  max_len: usize,
  done: AwStreamDoneFn,
  ctx: *mut c_void,
) -> i32 {
  if user_data.is_null() {
    return AW_ERR_HOST;
  }
  // SAFETY: user_data points to the leaked HostStreamState<H>.
  let state = unsafe { &*(user_data as *const HostStreamState<H>) };
  if state.closed.get() {
    return AW_ERR_HOST;
  }
  let Some(mut stream) = state.stream.borrow_mut().take() else {
    return AW_ERR_HOST;
  };
  let stream_cell = Rc::clone(&state.stream);
  let closed = Rc::clone(&state.closed);
  let wake = state.wake_fd;
  hio::spawn_local(async move {
    let res = stream.read(max_len, STREAM_TIMEOUT).await;
    if !closed.get() {
      *stream_cell.borrow_mut() = Some(stream);
    }
    match res {
      Ok(data) => unsafe { stream_done(done, ctx, AW_OK, "", &data) },
      Err(err) => unsafe { stream_done(done, ctx, AW_ERR_HOST, &err.to_string(), &[]) },
    }
    wake_fd(wake);
  });
  AW_OK
}

unsafe extern "C" fn stream_write<H: WorkerHost + 'static>(
  user_data: *mut c_void,
  _op_id: u64,
  data: *const u8,
  len: usize,
  done: AwStreamDoneFn,
  ctx: *mut c_void,
) -> i32 {
  if user_data.is_null() {
    return AW_ERR_HOST;
  }
  // SAFETY: user_data points to the leaked HostStreamState<H>.
  let state = unsafe { &*(user_data as *const HostStreamState<H>) };
  if state.closed.get() {
    return AW_ERR_HOST;
  }
  let Some(mut stream) = state.stream.borrow_mut().take() else {
    return AW_ERR_HOST;
  };
  let payload = copy_bytes(data, len);
  let stream_cell = Rc::clone(&state.stream);
  let closed = Rc::clone(&state.closed);
  let wake = state.wake_fd;
  hio::spawn_local(async move {
    let res = stream.write_all(&payload, STREAM_TIMEOUT).await;
    if !closed.get() {
      *stream_cell.borrow_mut() = Some(stream);
    }
    match res {
      Ok(()) => unsafe { stream_done(done, ctx, AW_OK, "", &[]) },
      Err(err) => unsafe { stream_done(done, ctx, AW_ERR_HOST, &err.to_string(), &[]) },
    }
    wake_fd(wake);
  });
  AW_OK
}

unsafe extern "C" fn stream_shutdown<H: WorkerHost + 'static>(
  user_data: *mut c_void,
  _op_id: u64,
  done: AwStreamDoneFn,
  ctx: *mut c_void,
) -> i32 {
  if user_data.is_null() {
    return AW_ERR_HOST;
  }
  // SAFETY: user_data points to the leaked HostStreamState<H>.
  let state = unsafe { &*(user_data as *const HostStreamState<H>) };
  let Some(mut stream) = state.stream.borrow_mut().take() else {
    return AW_OK;
  };
  let stream_cell = Rc::clone(&state.stream);
  let closed = Rc::clone(&state.closed);
  let wake = state.wake_fd;
  hio::spawn_local(async move {
    let res = stream.shutdown_write().await;
    if !closed.get() {
      *stream_cell.borrow_mut() = Some(stream);
    }
    match res {
      Ok(()) => unsafe { stream_done(done, ctx, AW_OK, "", &[]) },
      Err(err) => unsafe { stream_done(done, ctx, AW_ERR_HOST, &err.to_string(), &[]) },
    }
    wake_fd(wake);
  });
  AW_OK
}

unsafe extern "C" fn stream_close<H: WorkerHost + 'static>(user_data: *mut c_void) {
  if user_data.is_null() {
    return;
  }
  // SAFETY: user_data points to the leaked HostStreamState<H>.
  let state = unsafe { &*(user_data as *const HostStreamState<H>) };
  state.closed.set(true);
  state.stream.borrow_mut().take();
}

pub unsafe extern "C" fn connect_submit<H: WorkerHost + 'static>(
  user_data: *mut c_void,
  _op_id: u64,
  op: *const AwHostOp,
  complete: AwHostCompleteFn,
  complete_ctx: *mut c_void,
) -> i32 {
  if user_data.is_null() || op.is_null() {
    return AW_ERR_HOST;
  }
  // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
  let bridge = unsafe { &*(user_data as *const HostBridge<H>) };
  // SAFETY: op stays valid for this callback and fields are copied immediately.
  let op = unsafe { &*op };
  if op.kind != AW_HOST_CONNECT || op.request.is_null() {
    return AW_ERR_UNSUPPORTED;
  }
  // SAFETY: request is owned by the C++ host call state during this callback.
  let request = unsafe { &*op.request };
  let target = cstr_raw(request.url);
  let host_raw = bridge.host;
  let wake = bridge.wake_fd;
  hio::spawn_local(async move {
    let rest = target.strip_prefix("tcp://").or_else(|| target.strip_prefix("tls://")).unwrap_or(&target);
    let use_tls = target.starts_with("tls://");
    let (host, port) = match rest.rsplit_once(':') {
      Some((h, p)) => (h, p.parse::<u16>().unwrap_or(0)),
      None => (rest, 0),
    };
    // SAFETY: host outlives the engine and every in-flight call.
    let host_ref = unsafe { &*host_raw };
    let connected = if use_tls {
      host_ref.connect_tls(host, port, STREAM_TIMEOUT).await
    } else {
      host_ref.connect_tcp(host, port, STREAM_TIMEOUT).await
    };
    match connected {
      Ok(stream) => {
        let state = Box::new(HostStreamState::<H> {
          table: AwHostStream {
            user_data: ptr::null_mut(),
            write: Some(stream_write::<H>),
            read: Some(stream_read::<H>),
            shutdown_write: Some(stream_shutdown::<H>),
            close: Some(stream_close::<H>),
            cancel: None,
          },
          stream: Rc::new(RefCell::new(Some(stream))),
          closed: Rc::new(Cell::new(false)),
          wake_fd: wake,
        });
        let boxed = Box::into_raw(state);
        // SAFETY: boxed remains allocated until stream_close (state itself is intentionally leaked).
        unsafe { (*boxed).table.user_data = boxed.cast::<c_void>(); }
        let result = AwHostResult {
          status: AW_OK,
          http_status: 200,
          message: ptr::null(),
          body: ptr::null(),
          body_len: 0,
          headers: ptr::null(),
          header_count: 0,
          stream: boxed.cast::<AwHostStream>(),
        };
        // SAFETY: C++ copies the result synchronously before returning.
        unsafe { complete(complete_ctx, &result) };
      }
      Err(err) => complete_error(complete, complete_ctx, AW_ERR_HOST, &err.to_string()),
    }
    wake_fd(wake);
  });
  AW_OK
}
