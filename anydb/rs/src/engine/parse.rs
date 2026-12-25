use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::InboundEmailAction;
use anydb_spi_worker::TriggerOutcome;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerResult;

use crate::json::JVal;
use crate::json::parse as json_parse;

pub(super) fn parse_trigger_outcome(body: &[u8]) -> TriggerOutcome {
    let Ok(value) = json_parse(body) else {
        return TriggerOutcome::Retry {
            code: Box::from("BAD_RESPONSE"),
            msg: Box::from("invalid trigger response"),
        };
    };
    let status = value.get("status").and_then(JVal::as_str).unwrap_or("ack");
    let code = value
        .get("code")
        .and_then(JVal::as_str)
        .unwrap_or("WORKER_ERR");
    let msg = value.get("msg").and_then(JVal::as_str).unwrap_or("");
    match status {
        "ack" => TriggerOutcome::Ack,
        "reject" => TriggerOutcome::Reject {
            code: Box::from(code),
            msg: Box::from(msg),
        },
        _ => TriggerOutcome::Retry {
            code: Box::from(code),
            msg: Box::from(msg),
        },
    }
}

fn parse_header_li(value: &JVal) -> Vec<HeaderItem> {
    let Some(items) = value.get("header_li").and_then(JVal::as_arr) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let name = item.get("name").and_then(JVal::as_str)?;
            let val = item
                .get("val")
                .or_else(|| item.get("value"))
                .and_then(JVal::as_str)?;
            Some(HeaderItem::new(name, val))
        })
        .collect()
}

fn parse_action_body(value: &JVal) -> Option<Vec<u8>> {
    match value.get("body") {
        Some(JVal::Str(text)) => Some(text.as_bytes().to_vec()),
        Some(JVal::Arr(items)) => Some(
            items
                .iter()
                .filter_map(|item| match item {
                    JVal::Num(num) if (0.0..=255.0).contains(num) => Some(*num as u8),
                    _ => None,
                })
                .collect(),
        ),
        _ => None,
    }
}

pub(super) fn parse_email_action(body: &[u8]) -> WorkerResult<InboundEmailAction> {
    let value = json_parse(body).map_err(|err| {
        WorkerErr::Engine(format!("invalid email action json: {err}").into_boxed_str())
    })?;
    let action = value
        .get("action")
        .and_then(JVal::as_str)
        .unwrap_or("accept");
    match action {
        "accept" => Ok(InboundEmailAction::Accept),
        "forward" => {
            let to = value.get("to").and_then(JVal::as_str).unwrap_or("");
            if to.is_empty() {
                return Err(WorkerErr::Engine(Box::from(
                    "forward action missing recipient",
                )));
            }
            Ok(InboundEmailAction::Forward {
                to: Box::from(to),
                header_li: parse_header_li(&value),
            })
        }
        "reject" => Ok(InboundEmailAction::Reject {
            reason: value
                .get("reason")
                .and_then(JVal::as_str)
                .unwrap_or("")
                .into(),
        }),
        "reply" => Ok(InboundEmailAction::Reply {
            body: parse_action_body(&value).unwrap_or_default(),
        }),
        "store" => Ok(InboundEmailAction::Store {
            mailbox: value.get("mailbox").and_then(JVal::as_str).map(Box::from),
        }),
        other => Err(WorkerErr::Engine(
            format!("unknown email action `{other}`").into_boxed_str(),
        )),
    }
}
