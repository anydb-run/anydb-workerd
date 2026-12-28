use anydb_spi_worker::EmailBindingSpec;

use crate::json::quote;

pub(super) fn wrapper_source(entry: &str, email_binding_li: &[EmailBindingSpec]) -> String {
    let entry_path = entry.trim_start_matches("./").trim_start_matches('/');
    let import_lit = quote(&format!("./{entry_path}"));
    let email_bindings = email_binding_li
        .iter()
        .map(|spec| quote(&spec.binding))
        .collect::<Vec<_>>()
        .join(",");
    let template = r#"import INNER from __ENTRY_LIT__;
const HDR = 'x-anydb-trigger';
const EMAIL_BINDINGS = [__EMAIL_BINDINGS__];
let CURRENT_TRACE_ID = 0;
let CURRENT_HOP_DEPTH = 0;
let RAW_STUB = null;
function encodeBytes(value) {
  if (value === null || value === undefined) return [];
  if (typeof value === 'string') return Array.from(new TextEncoder().encode(value));
  if (value instanceof Uint8Array) return Array.from(value);
  if (value instanceof ArrayBuffer) return Array.from(new Uint8Array(value));
  if (ArrayBuffer.isView(value)) return Array.from(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  if (Array.isArray(value)) return value.map((item) => Number(item) & 255);
  return [];
}
function headerList(headers) {
  const list = [];
  if (!headers) return list;
  if (typeof headers.forEach === 'function') {
    headers.forEach((value, name) => list.push({ name: String(name), val: String(value) }));
  } else if (Array.isArray(headers)) {
    for (const item of headers) {
      if (!item) continue;
      list.push({ name: String(item.name), val: String(item.val !== undefined ? item.val : item.value) });
    }
  } else {
    for (const name of Object.keys(headers)) list.push({ name, val: String(headers[name]) });
  }
  return list;
}
function prepareEnv(env) {
  if (!env) return env;
  if (!env.__anydb_email_prepared__) {
    RAW_STUB = env.__anydb_email_raw__ || null;
    try { delete env.__anydb_email_raw__; } catch (_) {}
    try { Object.defineProperty(env, '__anydb_email_prepared__', { value: true, enumerable: false }); } catch (_) {}
    for (const name of EMAIL_BINDINGS) {
      const stub = env[name];
      if (!stub || typeof stub.fetch !== 'function') continue;
      env[name] = {
        async send(msg) {
          const body = msg || {};
          const reqBody = {
            from: body.from === undefined ? '' : String(body.from),
            to: body.to === undefined ? '' : String(body.to),
            subject: body.subject === undefined ? '' : String(body.subject),
            body: encodeBytes(body.body),
            header_li: headerList(body.header_li || body.headers),
            trace_id: CURRENT_TRACE_ID,
            hop_depth: CURRENT_HOP_DEPTH,
          };
          const res = await stub.fetch('https://anydb.internal/email/send', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify(reqBody),
          });
          if (!res.ok) throw new Error(await res.text());
          return await res.json();
        },
      };
    }
  }
  return env;
}
function makeRawStream(blob) {
  let offset = 0;
  return new ReadableStream({
    async pull(controller) {
      if (offset >= blob.len) { controller.close(); return; }
      const readLen = Math.min(65536, blob.len - offset);
      if (!RAW_STUB) { controller.error(new Error('raw email stream unavailable')); return; }
      const res = await RAW_STUB.fetch('https://anydb.internal/email/raw', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ ...blob, offset, read_len: readLen }),
      });
      if (!res.ok) { controller.error(new Error(await res.text())); return; }
      const bytes = new Uint8Array(await res.arrayBuffer());
      if (bytes.length === 0) { controller.close(); return; }
      controller.enqueue(bytes);
      offset += bytes.length;
    },
  });
}
function makeMessage(data) {
  const headerObj = new Headers();
  for (const h of data.headers || []) {
    if (h && h.name !== undefined && h.val !== undefined) headerObj.set(String(h.name), String(h.val));
  }
  let action = { action: 'accept' };
  return {
    from: data.from,
    to: data.to,
    headers: headerObj,
    rawSize: data.raw_size,
    get raw() {
      return makeRawStream({
        tenant_id: data.tenant_id,
        account_id: data.account_id,
        message_id: data.message_id,
        object_key: data.object_key,
        len: data.raw_size,
      });
    },
    async forward(to, extraHeaders) {
      action = { action: 'forward', to: String(to), header_li: headerList(extraHeaders) };
    },
    setReject(reason) {
      action = { action: 'reject', reason: reason === undefined ? '' : String(reason) };
    },
    async reply(msg) {
      action = { action: 'reply', body: encodeBytes(msg) };
    },
    async store(mailbox) {
      action = { action: 'store', mailbox: mailbox === undefined || mailbox === null ? null : String(mailbox) };
    },
    _anydbAction() { return action; },
  };
}
function triggerEvent(data) {
  const text = typeof data.payload === 'string' ? data.payload : '';
  return {
    event_id: data.event_id,
    source: data.source,
    source_path: data.source_path,
    event_kind: data.event_kind,
    tsMs: data.ts_ms,
    attempt: data.attempt,
    payload: text,
    json() { return JSON.parse(text || '{}'); },
  };
}
function isUnknownCommitMessage(msg) {
  const text = String(msg).toLowerCase();
  return text.includes('08007')
    || text.includes('commit outcome is unknown')
    || text.includes('commit outcome unknown')
    || text.includes('outcome undetermined');
}
async function handleTrigger(req, env, ctx) {
  try {
    if (typeof INNER.trigger !== 'function') {
      return new Response(JSON.stringify({ status: 'reject', code: 'NO_TRIGGER', msg: 'module has no trigger handler' }), { status: 200, headers: { 'content-type': 'application/json' } });
    }
    const data = await req.json();
    const out = await INNER.trigger(triggerEvent(data), env, ctx);
    return new Response(JSON.stringify(out || { status: 'ack' }), { status: 200, headers: { 'content-type': 'application/json' } });
  } catch (err) {
    const msg = String(err && err.message ? err.message : err);
    if (isUnknownCommitMessage(msg)) {
      return new Response(JSON.stringify({ status: 'reject', code: 'COMMIT_OUTCOME_UNKNOWN', msg }), { status: 200, headers: { 'content-type': 'application/json' } });
    }
    return new Response(JSON.stringify({ status: 'retry', code: 'WORKER_ERR', msg }), { status: 200, headers: { 'content-type': 'application/json' } });
  }
}
async function handleEmail(req, env, ctx) {
  try {
    const data = await req.json();
    prepareEnv(env);
    const message = makeMessage(data || {});
    const prevTrace = CURRENT_TRACE_ID;
    const prevHop = CURRENT_HOP_DEPTH;
    CURRENT_TRACE_ID = Number(data.trace_id || 0);
    CURRENT_HOP_DEPTH = Number(data.hop_depth || 0);
    try {
      if (typeof INNER.email === 'function') await INNER.email(message, env, ctx);
    } finally {
      CURRENT_TRACE_ID = prevTrace;
      CURRENT_HOP_DEPTH = prevHop;
    }
    return new Response(JSON.stringify(message._anydbAction()), {
      status: 200,
      headers: { 'content-type': 'application/json' },
    });
  } catch (err) {
    return new Response(String(err && err.message ? err.message : err), { status: 500 });
  }
}
export default {
  async fetch(req, env, ctx) {
    prepareEnv(env);
    if (req.headers.get(HDR) === '1') return handleTrigger(req, env, ctx);
    if (req.headers.get('x-anydb-email') === '1') return handleEmail(req, env, ctx);
    if (typeof INNER.fetch === 'function') return INNER.fetch(req, env, ctx);
    return new Response('not found', { status: 404 });
  },
  async scheduled(ctrl, env, ctx) {
    prepareEnv(env);
    if (typeof INNER.scheduled === 'function') return INNER.scheduled(ctrl, env, ctx);
  },
  async alarm(ctrl, env, ctx) {
    prepareEnv(env);
    if (typeof INNER.alarm === 'function') return INNER.alarm(ctrl, env, ctx);
  },
  async email(message, env, ctx) {
    prepareEnv(env);
    if (typeof INNER.email === 'function') return INNER.email(message, env, ctx);
  },
};
"#;
    template
        .replace("__ENTRY_LIT__", &import_lit)
        .replace("__EMAIL_BINDINGS__", &email_bindings)
}
