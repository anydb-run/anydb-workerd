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
const MAX_EMAIL_STREAM_BYTES = 25 * 1024 * 1024;
async function readStreamBytes(stream) {
  const reader = stream.getReader();
  const out = [];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (out.length + value.length > MAX_EMAIL_STREAM_BYTES) {
      throw new Error('email raw stream exceeds maximum message size');
    }
    for (let i = 0; i < value.length; i += 1) out.push(value[i]);
  }
  return out;
}
function normalizeAddrItem(item) {
  if (item === null || item === undefined) return '';
  if (typeof item === 'string') return item;
  if (typeof item === 'object') {
    return {
      name: item.name === undefined ? '' : String(item.name),
      email: item.email === undefined ? '' : String(item.email),
    };
  }
  return String(item);
}
function normalizeAddrList(val) {
  if (val === null || val === undefined) return [];
  return Array.isArray(val) ? val.map(normalizeAddrItem) : [normalizeAddrItem(val)];
}
function rejectCtl(field, val) {
  if (/[\r\n\0]/.test(val)) throw new Error('header injection control byte in ' + field);
}
function formatAddrField(item, field) {
  if (typeof item === 'string') {
    rejectCtl(field, item);
    return item.trim();
  }
  if (item && typeof item === 'object') {
    const email = String(item.email || '').trim();
    const name = item.name === undefined ? '' : String(item.name).trim();
    rejectCtl(field, email);
    rejectCtl(field + '.name', name);
    if (!email) throw new Error('missing email in ' + field);
    if (!name) return email;
    return '"' + name.replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '" <' + email + '>';
  }
  throw new Error('invalid address in ' + field);
}
function base64Bytes(bytes) {
  const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
  let out = '';
  let col = 0;
  for (let i = 0; i < bytes.length; i += 3) {
    const b0 = bytes[i];
    const has1 = i + 1 < bytes.length;
    const has2 = i + 2 < bytes.length;
    const b1 = has1 ? bytes[i + 1] : 0;
    const b2 = has2 ? bytes[i + 2] : 0;
    const quad = [
      chars[b0 >> 2],
      chars[((b0 & 3) << 4) | (b1 >> 4)],
      has1 ? chars[((b1 & 15) << 2) | (b2 >> 6)] : '=',
      has2 ? chars[b2 & 63] : '=',
    ];
    for (const ch of quad) {
      if (col === 76) { out += '\r\n'; col = 0; }
      out += ch;
      col += 1;
    }
  }
  return out;
}
function assertReplyAllowed(from, headers) {
  const cleanFrom = String(from || '').trim().replace(/^</, '').replace(/>$/, '');
  if (!cleanFrom) throw new Error('cannot auto-reply to empty reverse-path');
  const autoSub = String(headers.get('auto-submitted') || '').trim().toLowerCase();
  if (autoSub && autoSub !== 'no') throw new Error('auto-reply suppressed by Auto-Submitted');
  const suppress = String(headers.get('x-auto-response-suppress') || '');
  if (suppress.split(/[,;]/).some((s) => s.trim().toLowerCase() === 'all')) {
    throw new Error('auto-reply suppressed by X-Auto-Response-Suppress');
  }
  const prec = String(headers.get('precedence') || '').trim().toLowerCase();
  if (prec === 'bulk' || prec === 'junk' || prec === 'list') {
    throw new Error('auto-reply suppressed by Precedence');
  }
}
const RESERVED_REPLY_HDRS = new Set([
  'from', 'to', 'cc', 'bcc', 'subject', 'reply-to', 'in-reply-to', 'references',
  'auto-submitted', 'mime-version', 'content-type', 'content-transfer-encoding', 'content-disposition',
]);
function buildJsReplyMime(builder, origFrom, origHeaders) {
  const fromStr = formatAddrField(builder.from, 'from');
  const toStr = formatAddrField(origFrom, 'to');
  const subject = String(builder.subject === undefined ? '' : builder.subject);
  rejectCtl('subject', subject);
  const hdrs = [];
  hdrs.push('From: ' + fromStr);
  hdrs.push('To: ' + toStr);
  hdrs.push('Subject: ' + subject);
  if (builder.replyTo !== undefined && builder.replyTo !== null) {
    hdrs.push('Reply-To: ' + formatAddrField(builder.replyTo, 'replyTo'));
  }
  const origIdRaw = String(origHeaders.get('message-id') || '').trim();
  const origId = origIdRaw ? (origIdRaw.startsWith('<') && origIdRaw.endsWith('>') ? origIdRaw : '<' + origIdRaw + '>') : '';
  const origRefs = String(origHeaders.get('references') || '').trim();
  if (origId) hdrs.push('In-Reply-To: ' + origId);
  const refTokens = origRefs ? origRefs.split(/\s+/).filter(Boolean) : [];
  if (origId && !refTokens.includes(origId)) refTokens.push(origId);
  if (refTokens.length > 0) hdrs.push('References: ' + refTokens.join(' '));
  hdrs.push('Auto-Submitted: auto-replied');
  for (const h of headerList(builder.headers || builder.header_li)) {
    if (!h.name || !/^[!-9;-~]+$/.test(h.name)) throw new Error('invalid header name');
    rejectCtl(h.name, h.val);
    if (RESERVED_REPLY_HDRS.has(h.name.toLowerCase())) {
      throw new Error('custom header cannot override ' + h.name);
    }
    hdrs.push(h.name + ': ' + h.val);
  }
  const text = builder.text !== undefined ? String(builder.text).replace(/\r\n|\r|\n/g, '\r\n') : null;
  const html = builder.html !== undefined ? String(builder.html).replace(/\r\n|\r|\n/g, '\r\n') : null;
  const atts = Array.isArray(builder.attachments) ? builder.attachments : [];
  if (text === null && html === null && atts.length === 0) {
    throw new Error('reply builder requires text, html, or attachments');
  }
  const seed = (Date.now() >>> 0).toString(16);
  let bodyStr = '';
  hdrs.push('MIME-Version: 1.0');
  if (atts.length === 0 && text !== null && html === null) {
    hdrs.push('Content-Type: text/plain; charset="utf-8"');
    hdrs.push('Content-Transfer-Encoding: 8bit');
    bodyStr = text;
  } else if (atts.length === 0 && html !== null && text === null) {
    hdrs.push('Content-Type: text/html; charset="utf-8"');
    hdrs.push('Content-Transfer-Encoding: 8bit');
    bodyStr = html;
  } else if (atts.length === 0) {
    const bnd = 'anydb-reply-alt-' + seed;
    hdrs.push('Content-Type: multipart/alternative; boundary="' + bnd + '"');
    bodyStr = '--' + bnd + '\r\nContent-Type: text/plain; charset="utf-8"\r\n\r\n' + text + '\r\n'
      + '--' + bnd + '\r\nContent-Type: text/html; charset="utf-8"\r\n\r\n' + html + '\r\n--' + bnd + '--\r\n';
  } else {
    const mix = 'anydb-reply-mix-' + seed;
    hdrs.push('Content-Type: multipart/mixed; boundary="' + mix + '"');
    if (text !== null) bodyStr += '--' + mix + '\r\nContent-Type: text/plain; charset="utf-8"\r\n\r\n' + text + '\r\n';
    if (html !== null) bodyStr += '--' + mix + '\r\nContent-Type: text/html; charset="utf-8"\r\n\r\n' + html + '\r\n';
    for (const att of atts) {
      const fname = String(att.filename || 'attachment.bin').replace(/\\/g, '\\\\').replace(/"/g, '\\"');
      const ctype = String(att.type || 'application/octet-stream');
      rejectCtl('attachment.filename', fname);
      rejectCtl('attachment.type', ctype);
      const disp = att.disposition === 'inline' ? 'inline' : 'attachment';
      bodyStr += '--' + mix + '\r\nContent-Type: ' + ctype + '; name="' + fname + '"\r\n'
        + 'Content-Disposition: ' + disp + '; filename="' + fname + '"\r\n';
      if (disp === 'inline' && att.contentId) {
        const cid = String(att.contentId);
        rejectCtl('attachment.contentId', cid);
        bodyStr += 'Content-ID: <' + cid + '>\r\n';
      }
      bodyStr += 'Content-Transfer-Encoding: base64\r\n\r\n' + base64Bytes(encodeBytes(att.content)) + '\r\n';
    }
    bodyStr += '--' + mix + '--\r\n';
  }
  return encodeBytes(hdrs.join('\r\n') + '\r\n\r\n' + bodyStr);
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
function isBuilderPayload(msg) {
  return msg.text !== undefined
    || msg.html !== undefined
    || msg.attachments !== undefined
    || msg.cc !== undefined
    || msg.bcc !== undefined
    || msg.replyTo !== undefined
    || Array.isArray(msg.to)
    || (msg.from && typeof msg.from === 'object');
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
          let reqBody;
          if (body.raw !== undefined) {
            const rawBytes = (typeof ReadableStream !== 'undefined' && body.raw instanceof ReadableStream)
              ? await readStreamBytes(body.raw)
              : encodeBytes(body.raw);
            reqBody = {
              mode: 'raw',
              from: body.from === undefined ? '' : String(body.from),
              to: body.to === undefined ? '' : String(body.to),
              body: rawBytes,
              trace_id: CURRENT_TRACE_ID,
              hop_depth: CURRENT_HOP_DEPTH,
            };
          } else if (isBuilderPayload(body)) {
            const atts = Array.isArray(body.attachments) ? body.attachments : [];
            reqBody = {
              mode: 'builder',
              from: normalizeAddrItem(body.from),
              to_li: normalizeAddrList(body.to),
              cc_li: normalizeAddrList(body.cc),
              bcc_li: normalizeAddrList(body.bcc),
              reply_to: body.replyTo !== undefined && body.replyTo !== null ? normalizeAddrItem(body.replyTo) : null,
              subject: body.subject === undefined ? '' : String(body.subject),
              text: body.text === undefined ? null : String(body.text),
              html: body.html === undefined ? null : String(body.html),
              header_li: headerList(body.header_li || body.headers),
              attachment_li: atts.map((att) => ({
                disposition: att && att.disposition === 'inline' ? 'inline' : 'attachment',
                contentId: att && att.contentId ? String(att.contentId) : '',
                filename: att && att.filename ? String(att.filename) : 'attachment.bin',
                type: att && att.type ? String(att.type) : 'application/octet-stream',
                content: encodeBytes(att ? att.content : null),
              })),
              trace_id: CURRENT_TRACE_ID,
              hop_depth: CURRENT_HOP_DEPTH,
            };
          } else {
            reqBody = {
              mode: 'legacy',
              from: body.from === undefined ? '' : String(body.from),
              to: body.to === undefined ? '' : String(body.to),
              subject: body.subject === undefined ? '' : String(body.subject),
              body: encodeBytes(body.body),
              header_li: headerList(body.header_li || body.headers),
              trace_id: CURRENT_TRACE_ID,
              hop_depth: CURRENT_HOP_DEPTH,
            };
          }
          const res = await stub.fetch('https://anydb.internal/email/send', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify(reqBody),
          });
          if (!res.ok) throw new Error(await res.text());
          const out = await res.json();
          if (out && out.messageId === undefined && out.message_id !== undefined) {
            out.messageId = String(out.message_id);
          }
          return out;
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
  const canForward = data.can_be_forwarded !== undefined ? Boolean(data.can_be_forwarded) : true;
  let action = { action: 'accept' };
  return {
    from: data.from,
    to: data.to,
    headers: headerObj,
    rawSize: data.raw_size,
    canBeForwarded: canForward,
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
      if (!canForward) throw new Error('email message cannot be forwarded');
      action = { action: 'forward', to: String(to), header_li: headerList(extraHeaders) };
    },
    setReject(reason) {
      action = { action: 'reject', reason: reason === undefined ? '' : String(reason) };
    },
    async reply(msg) {
      if (typeof msg === 'string' || Array.isArray(msg) || msg instanceof Uint8Array || msg instanceof ArrayBuffer || ArrayBuffer.isView(msg)) {
        action = { action: 'reply', body: encodeBytes(msg) };
        return;
      }
      assertReplyAllowed(data.from, headerObj);
      if (msg && typeof msg === 'object' && msg.raw !== undefined) {
        const bodyBytes = (typeof ReadableStream !== 'undefined' && msg.raw instanceof ReadableStream)
          ? await readStreamBytes(msg.raw)
          : encodeBytes(msg.raw);
        action = { action: 'reply', body: bodyBytes };
        return;
      }
      if (msg && typeof msg === 'object') {
        action = { action: 'reply', body: buildJsReplyMime(msg, data.from, headerObj) };
        return;
      }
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
