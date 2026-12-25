use std::ffi::c_void;

use anydb_spi_worker::ObjGetOpt;
use anydb_spi_worker::ObjGetRes;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::ObjListOpt;
use anydb_spi_worker::ObjPutOpt;
use anydb_spi_worker::WorkerHost;

use super::AW_ERR_HOST;
use super::AW_ERR_UNSUPPORTED;
use super::HostBridge;
use super::complete_payload;
use super::copy_bytes;
use super::cstr_raw;
use super::header_value;
use crate::ffi::AW_OK;
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostOp;
use crate::json::JVal;
use crate::json::parse as json_parse;
use crate::json::quote;

fn r2_meta_json(key: &str, size_byte: u64, etag: u64) -> String {
    let hex_etag = format!("{etag:016x}{etag:016x}");
    format!(
        "{{\"name\":{},\"version\":{},\"size\":{},\"etag\":{},\"uploaded\":0,\"httpFields\":{{}},\"customFields\":[],\"range\":{{\"offset\":0,\"length\":{}}},\"checksums\":{{}},\"storageClass\":\"Standard\"}}",
        quote(key),
        quote(&hex_etag),
        size_byte,
        quote(&hex_etag),
        size_byte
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
    format!(
        "{{\"version\":1,\"v4code\":{v4code},\"message\":{}}}",
        quote(message)
    )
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

fn complete_r2_error(
    complete: AwHostCompleteFn,
    ctx: *mut c_void,
    wake: i32,
    http_status: i32,
    code: &str,
    message: &str,
) {
    complete_payload(
        complete,
        ctx,
        wake,
        AW_OK,
        http_status,
        &[("CF-R2-Error", &r2_error_json(code, message))],
        &[],
    );
}

fn r2_not_found(complete: AwHostCompleteFn, ctx: *mut c_void, wake: i32, message: &str) {
    complete_r2_error(complete, ctx, wake, 404, "NoSuchKey", message);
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
    let meta_size =
        header_value(request, "CF-R2-Metadata-Size").and_then(|v| v.parse::<usize>().ok());
    let body = copy_bytes(request.body, request.body_len);
    let host = bridge.host;
    let wake = bridge.wake_fd;
    hio::spawn_local(async move {
        // SAFETY: host outlives the engine and every in-flight call.
        let host_ref = unsafe { &*host };
        if method == "PUT" {
            let Some(meta_len) = meta_size else {
                complete_r2_error(
                    complete,
                    complete_ctx,
                    wake,
                    400,
                    "InvalidMetadata",
                    "missing metadata size",
                );
                return;
            };
            if meta_len > body.len() {
                complete_r2_error(
                    complete,
                    complete_ctx,
                    wake,
                    400,
                    "InvalidMetadata",
                    "truncated metadata",
                );
                return;
            }
            let Ok(meta) = json_parse(&body[..meta_len]) else {
                complete_r2_error(
                    complete,
                    complete_ctx,
                    wake,
                    400,
                    "InvalidMetadata",
                    "bad metadata",
                );
                return;
            };
            let req_method = meta.get("method").and_then(JVal::as_str).unwrap_or("");
            if req_method == "put" {
                let Some(key) = meta.get("object").and_then(JVal::as_str) else {
                    complete_r2_error(
                        complete,
                        complete_ctx,
                        wake,
                        400,
                        "InvalidMetadata",
                        "missing object",
                    );
                    return;
                };
                let obj_host = match host_ref.obj_binding(&binding) {
                    Ok(obj_host) => obj_host,
                    Err(err) => {
                        complete_r2_error(
                            complete,
                            complete_ctx,
                            wake,
                            500,
                            "InternalError",
                            &err.to_string(),
                        );
                        return;
                    }
                };
                match obj_host
                    .put(key, &body[meta_len..], ObjPutOpt::default())
                    .await
                {
                    Ok(Some(info)) => {
                        let meta_json = r2_meta_json(info.key.as_str(), info.size_byte, info.etag);
                        complete_r2_meta(
                            complete,
                            complete_ctx,
                            wake,
                            &meta_json,
                            meta_json.as_bytes(),
                        );
                    }
                    Ok(None) => complete_r2_error(
                        complete,
                        complete_ctx,
                        wake,
                        412,
                        "PreconditionFailed",
                        "object exists",
                    ),
                    Err(err) => complete_r2_error(
                        complete,
                        complete_ctx,
                        wake,
                        500,
                        "InternalError",
                        &err.to_string(),
                    ),
                }
                return;
            }
            if req_method == "delete" {
                let keys: Vec<String> = meta
                    .get("objects")
                    .and_then(JVal::as_arr)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect()
                    })
                    .or_else(|| {
                        meta.get("object")
                            .and_then(JVal::as_str)
                            .map(|k| vec![String::from(k)])
                    })
                    .unwrap_or_default();
                let obj_host = match host_ref.obj_binding(&binding) {
                    Ok(obj_host) => obj_host,
                    Err(err) => {
                        complete_r2_error(
                            complete,
                            complete_ctx,
                            wake,
                            500,
                            "InternalError",
                            &err.to_string(),
                        );
                        return;
                    }
                };
                let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
                match obj_host.delete_batch(&key_refs).await {
                    Ok(_) => complete_payload(complete, complete_ctx, wake, AW_OK, 200, &[], &[]),
                    Err(err) => complete_r2_error(
                        complete,
                        complete_ctx,
                        wake,
                        500,
                        "InternalError",
                        &err.to_string(),
                    ),
                }
                return;
            }
            complete_payload(complete, complete_ctx, wake, AW_OK, 405, &[], &[]);
            return;
        }

        let parsed = r2_req
            .as_deref()
            .and_then(|text| json_parse(text.as_bytes()).ok());
        let Some(req) = parsed else {
            complete_r2_error(
                complete,
                complete_ctx,
                wake,
                400,
                "InvalidMetadata",
                "missing CF-R2-Request",
            );
            return;
        };
        let req_method = req.get("method").and_then(JVal::as_str).unwrap_or("");
        if req_method == "list" {
            let prefix = req.get("prefix").and_then(JVal::as_str).map(Box::from);
            let cursor = req.get("cursor").and_then(JVal::as_str).map(Box::from);
            let delimiter = req.get("delimiter").and_then(JVal::as_str).map(Box::from);
            let limit = req
                .get("limit")
                .and_then(|v| {
                    if let JVal::Num(n) = v {
                        Some(*n as usize)
                    } else {
                        None
                    }
                })
                .unwrap_or(1000)
                .clamp(1, 1000);
            let obj_host = match host_ref.obj_binding(&binding) {
                Ok(obj_host) => obj_host,
                Err(err) => {
                    complete_r2_error(
                        complete,
                        complete_ctx,
                        wake,
                        500,
                        "InternalError",
                        &err.to_string(),
                    );
                    return;
                }
            };
            match obj_host
                .list(ObjListOpt {
                    prefix,
                    limit,
                    cursor,
                    delimiter,
                })
                .await
            {
                Ok(list) => {
                    let objects: Vec<String> = list
                        .object_li
                        .iter()
                        .map(|info| r2_meta_json(info.key.as_str(), info.size_byte, info.etag))
                        .collect();
                    let prefixes: Vec<String> =
                        list.delimited_prefix_li.iter().map(|p| quote(p)).collect();
                    let cursor_text = list
                        .cursor
                        .as_deref()
                        .map(quote)
                        .unwrap_or_else(|| String::from("\"\""));
                    let meta_json = format!(
                        "{{\"objects\":[{}],\"truncated\":{},\"cursor\":{},\"delimitedPrefixes\":[{}]}}",
                        objects.join(","),
                        if list.truncated { "true" } else { "false" },
                        cursor_text,
                        prefixes.join(",")
                    );
                    complete_r2_meta(
                        complete,
                        complete_ctx,
                        wake,
                        &meta_json,
                        meta_json.as_bytes(),
                    );
                }
                Err(err) => complete_r2_error(
                    complete,
                    complete_ctx,
                    wake,
                    500,
                    "InternalError",
                    &err.to_string(),
                ),
            }
            return;
        }

        let Some(key) = req.get("object").and_then(JVal::as_str) else {
            complete_r2_error(
                complete,
                complete_ctx,
                wake,
                400,
                "InvalidMetadata",
                "missing object",
            );
            return;
        };
        let obj_host = match host_ref.obj_binding(&binding) {
            Ok(obj_host) => obj_host,
            Err(err) => {
                complete_r2_error(
                    complete,
                    complete_ctx,
                    wake,
                    500,
                    "InternalError",
                    &err.to_string(),
                );
                return;
            }
        };
        match req_method {
            "head" => match obj_host.head(key).await {
                Ok(Some(info)) => {
                    let meta_json = r2_meta_json(info.key.as_str(), info.size_byte, info.etag);
                    complete_r2_meta(
                        complete,
                        complete_ctx,
                        wake,
                        &meta_json,
                        meta_json.as_bytes(),
                    );
                }
                Ok(None) => r2_not_found(complete, complete_ctx, wake, key),
                Err(err) => complete_r2_error(
                    complete,
                    complete_ctx,
                    wake,
                    500,
                    "InternalError",
                    &err.to_string(),
                ),
            },
            "get" => match obj_host.get(key, ObjGetOpt::default()).await {
                Ok(ObjGetRes::Body(body)) => {
                    let meta_json =
                        r2_meta_json(body.meta.key.as_str(), body.meta.size_byte, body.meta.etag);
                    let mut payload = meta_json.as_bytes().to_vec();
                    payload.extend_from_slice(&body.data);
                    let size = meta_json.len().to_string();
                    complete_payload(
                        complete,
                        complete_ctx,
                        wake,
                        AW_OK,
                        200,
                        &[("CF-R2-Metadata-Size", &size)],
                        &payload,
                    );
                }
                Ok(ObjGetRes::NotFound) => r2_not_found(complete, complete_ctx, wake, key),
                Ok(ObjGetRes::PreconditionFailed(info)) => {
                    let meta_json = r2_meta_json(info.key.as_str(), info.size_byte, info.etag);
                    let err = r2_error_json("PreconditionFailed", "precondition failed");
                    let size = meta_json.len().to_string();
                    complete_payload(
                        complete,
                        complete_ctx,
                        wake,
                        AW_OK,
                        412,
                        &[("CF-R2-Error", &err), ("CF-R2-Metadata-Size", &size)],
                        meta_json.as_bytes(),
                    );
                }
                Err(err) => complete_r2_error(
                    complete,
                    complete_ctx,
                    wake,
                    500,
                    "InternalError",
                    &err.to_string(),
                ),
            },
            _ => complete_payload(complete, complete_ctx, wake, AW_OK, 405, &[], &[]),
        }
    });
    AW_OK
}
