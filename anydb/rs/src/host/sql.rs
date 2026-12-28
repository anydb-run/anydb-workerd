use std::ffi::c_void;
use std::rc::Rc;

use anydb_spi_type::OwnedDatum;
use anydb_spi_worker::SqlHost;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlRes;
use anydb_spi_worker::SqlStmt;
use anydb_spi_worker::WorkerHost;

use super::AW_ERR_HOST;
use super::AW_ERR_UNSUPPORTED;
use super::HostBridge;
use super::copy_bytes;
use super::cstr_raw;
use super::is_unknown_commit_msg;
use crate::ffi::AW_OK;
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostOp;
use crate::json::JVal;
use crate::json::parse as json_parse;
use crate::json::quote;

fn json_to_datum(val: &JVal) -> OwnedDatum {
    match val {
        JVal::Null => OwnedDatum::Null,
        JVal::Bool(b) => OwnedDatum::Bool(*b),
        JVal::Num(n) if n.fract() == 0.0 => OwnedDatum::Int8(*n as i64),
        JVal::Num(n) => OwnedDatum::Float8(*n),
        JVal::Str(s) => OwnedDatum::Text(s.clone().into_boxed_str()),
        JVal::Arr(items) => {
            let bytes: Vec<u8> = items
                .iter()
                .filter_map(|v| {
                    if let JVal::Num(n) = v {
                        Some(*n as u8)
                    } else {
                        None
                    }
                })
                .collect();
            OwnedDatum::Bytea(bytes.into_boxed_slice())
        }
        JVal::Obj(_) => OwnedDatum::Text(Box::from("[object]")),
    }
}

fn datum_to_json(val: &OwnedDatum) -> String {
    match val {
        OwnedDatum::Null => String::from("null"),
        OwnedDatum::Bool(b) => String::from(if *b { "true" } else { "false" }),
        OwnedDatum::Int1(v) => v.to_string(),
        OwnedDatum::Uint1(v) => v.to_string(),
        OwnedDatum::Int2(v) => v.to_string(),
        OwnedDatum::Uint2(v) => v.to_string(),
        OwnedDatum::Int4(v) => v.to_string(),
        OwnedDatum::Uint4(v) => v.to_string(),
        OwnedDatum::Int8(v) => v.to_string(),
        OwnedDatum::Uint8(v) => v.to_string(),
        OwnedDatum::Int128(v) => v.get().to_string(),
        OwnedDatum::Uint128(v) => v.get().to_string(),
        OwnedDatum::Oid(v) => v.to_string(),
        OwnedDatum::Float4(v) => v.to_string(),
        OwnedDatum::Float8(v) => v.to_string(),
        OwnedDatum::Text(s) => quote(s),
        OwnedDatum::Bytea(bytes) => {
            let list: Vec<String> = bytes.iter().map(|b| b.to_string()).collect();
            format!("[{}]", list.join(","))
        }
        other => quote(&format!("{other:?}")),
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
            let cells: Vec<String> = row.iter().map(datum_to_json).collect();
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
            stmt = stmt.with_param_li(
                params
                    .iter()
                    .map(json_to_datum)
                    .collect::<Vec<OwnedDatum>>(),
            );
        }
        stmts.push(stmt);
    }
    Ok(stmts)
}

pub unsafe extern "C" fn sql_submit<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() || op.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*user_data.cast::<HostBridge<H>>() };
    if !bridge.state.can_accept() {
        return AW_ERR_HOST;
    }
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
    let state = Rc::clone(&bridge.state);
    state.spawn_op(op_id, complete, complete_ctx, wake, move |op_ctx| {
        Box::pin(async move {
            let result = match parse_d1_queries(&body) {
                Err(err) => Err(err),
                Ok(stmts) => {
                    if stmts.is_empty() {
                        Err(String::from("no SQL statements"))
                    } else {
                        let format = url
                            .split_once("resultsFormat=")
                            .and_then(|(_, rest)| rest.split('&').next())
                            .unwrap_or("ROWS_AND_COLUMNS");
                        if op_ctx.is_cancelled() {
                            return;
                        }
                        // SAFETY: host outlives the engine and every in-flight call.
                        let host_ref = unsafe { &*host };
                        let sql_res = match host_ref.sql_binding(&binding) {
                            Ok(sql_host) => {
                                if stmts.len() > 1 {
                                    sql_host.batch(&stmts).await
                                } else if url.contains("/execute") {
                                    sql_host.exec(&stmts[0]).await.map(|meta| {
                                        vec![SqlRes {
                                            col_li: Vec::new(),
                                            row_li: Vec::new(),
                                            meta,
                                        }]
                                    })
                                } else {
                                    sql_host.query_all(&stmts[0]).await.map(|res| vec![res])
                                }
                            }
                            Err(err) => Err(err),
                        };
                        if op_ctx.is_cancelled() {
                            return;
                        }
                        match sql_res {
                            Ok(res_li) => {
                                let empty = SqlRes::default();
                                let items: Vec<String> = stmts
                                    .iter()
                                    .enumerate()
                                    .map(|(idx, _)| {
                                        sql_result_json(res_li.get(idx).unwrap_or(&empty), format)
                                    })
                                    .collect();
                                Ok(format!("[{}]", items.join(",")))
                            }
                            Err(err) => {
                                let message = err.to_string();
                                if is_unknown_commit_msg(&message) {
                                    op_ctx.mark_unknown_commit();
                                }
                                Ok(format!(
                                    "[{{\"success\":false,\"error\":{}}}]",
                                    quote(&message)
                                ))
                            }
                        }
                    }
                }
            };
            let payload = match result {
                Ok(text) => text,
                Err(message) => {
                    format!("[{{\"success\":false,\"error\":{}}}]", quote(&message))
                }
            };
            op_ctx.complete_payload(
                AW_OK,
                200,
                &[("content-type", "application/json")],
                payload.as_bytes(),
            );
        })
    });
    AW_OK
}
