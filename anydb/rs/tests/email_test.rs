use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_obj::ObjMeta;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::EmailBinding;
use anydb_spi_worker::EmailBindingSpec;
use anydb_spi_worker::EmailBlobRef;
use anydb_spi_worker::FetchHost;
use anydb_spi_worker::FnPath;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::InboundEmailAction;
use anydb_spi_worker::InboundEmailEvent;
use anydb_spi_worker::ObjGetOpt;
use anydb_spi_worker::ObjGetRes;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::ObjListOpt;
use anydb_spi_worker::ObjListRes;
use anydb_spi_worker::ObjPutOpt;
use anydb_spi_worker::OutboundEmailReq;
use anydb_spi_worker::OutboundEmailRes;
use anydb_spi_worker::SocketHost;
use anydb_spi_worker::SocketStream;
use anydb_spi_worker::SqlHost;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlRes;
use anydb_spi_worker::SqlStmt;
use anydb_spi_worker::SqlTx;
use anydb_spi_worker::WorkerBundle;
use anydb_spi_worker::WorkerChunk;
use anydb_spi_worker::WorkerChunkKind;
use anydb_spi_worker::WorkerEngine;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerQuota;
use anydb_spi_worker::WorkerReq;
use anydb_spi_worker::WorkerRes;
use anydb_spi_worker::WorkerResult;
use anydb_worker_workerd::WorkerdEngine;
use hio::Runtime;

#[derive(Default)]
struct EmailState {
    raw: Vec<u8>,
    read_call_cnt: usize,
    max_read_len: usize,
    send_li: Vec<(String, OutboundEmailReq, TriggerCtx)>,
    depth_exceeded_cnt: usize,
}

struct DisabledStream;

impl SocketStream for DisabledStream {
    async fn read(&mut self, _max_len: usize, _t: Duration) -> WorkerResult<Vec<u8>> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn write_all(&mut self, _buf: &[u8], _t: Duration) -> WorkerResult<()> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn shutdown_write(&mut self) -> WorkerResult<()> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn upgrade_tls(self, _name: &str, _t: Duration) -> WorkerResult<Self> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

struct DisabledObj;

impl ObjHost for DisabledObj {
    async fn head(&self, _key: &str) -> WorkerResult<Option<ObjMeta>> {
        Err(WorkerErr::Obj(Box::from("disabled")))
    }

    async fn get(&self, _key: &str, _opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
        Err(WorkerErr::Obj(Box::from("disabled")))
    }

    async fn put(
        &self,
        _key: &str,
        _data: &[u8],
        _opt: ObjPutOpt,
    ) -> WorkerResult<Option<ObjMeta>> {
        Err(WorkerErr::Obj(Box::from("disabled")))
    }

    async fn delete_batch(&self, _key_li: &[&str]) -> WorkerResult<usize> {
        Err(WorkerErr::Obj(Box::from("disabled")))
    }

    async fn list(&self, _opt: ObjListOpt) -> WorkerResult<ObjListRes> {
        Err(WorkerErr::Obj(Box::from("disabled")))
    }
}

struct DisabledSqlTx;

impl SqlTx for DisabledSqlTx {
    async fn query_all(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn exec(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn commit(self) -> WorkerResult<()> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn rollback(self) -> WorkerResult<()> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }
}

struct DisabledSql;

impl SqlHost for DisabledSql {
    type Tx = DisabledSqlTx;

    async fn query_all(&self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn exec(&self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn batch(&self, _stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }
}

struct EmailHost {
    state: Rc<RefCell<EmailState>>,
}

impl FetchHost for EmailHost {
    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl SocketHost for EmailHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for EmailHost {
    type Obj<'a> = DisabledObj;
    type Sql<'a> = DisabledSql;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(DisabledObj)
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(DisabledSql)
    }
}

impl EmailBinding for EmailHost {
    async fn send_email(
        &self,
        binding: &str,
        req: OutboundEmailReq,
        ctx: TriggerCtx,
    ) -> WorkerResult<OutboundEmailRes> {
        let mut state = self.state.borrow_mut();
        if binding != "SEND_EMAIL" {
            return Err(WorkerErr::EmailDenied(Box::from("unknown binding")));
        }
        if !req.from.ends_with("@example.com") {
            return Err(WorkerErr::EmailDenied(Box::from(
                "sender domain not allowed",
            )));
        }
        if ctx.hop_depth >= 4 {
            state.depth_exceeded_cnt += 1;
            return Err(WorkerErr::LoopDepthExceeded);
        }
        let index = state.send_li.len() as u64 + 1;
        state.send_li.push((binding.to_owned(), req, ctx));
        Ok(OutboundEmailRes {
            message_id: 100 + index,
            outbox_id: 200 + index,
            accepted: 1,
        })
    }

    async fn read_email_raw(
        &self,
        blob: &EmailBlobRef,
        offset: u64,
        len: usize,
    ) -> WorkerResult<Vec<u8>> {
        let mut state = self.state.borrow_mut();
        state.read_call_cnt += 1;
        state.max_read_len = state.max_read_len.max(len);
        if blob.tenant_id.get() != 7 || blob.account_id != 11 || blob.message_id != 22 {
            return Err(WorkerErr::EmailDenied(Box::from("blob tenant mismatch")));
        }
        if blob.len != state.raw.len() as u64 {
            return Err(WorkerErr::EmailDenied(Box::from("blob length mismatch")));
        }
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        let end = start.saturating_add(len).min(state.raw.len());
        if start > state.raw.len() {
            return Err(WorkerErr::EmailDenied(Box::from("offset overflow")));
        }
        Ok(state.raw[start..end].to_vec())
    }

    async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
        Err(WorkerErr::EmailDenied(Box::from("disabled")))
    }
}

fn tenant_id() -> TenantId {
    TenantId::new(7).expect("tenant")
}

fn make_bundle(source: &str) -> WorkerBundle {
    WorkerBundle {
        path: FnPath::parse_single(tenant_id(), "mail/email-worker", Some("v1")).expect("path"),
        compat_date: Box::from("2025-01-01"),
        compat_flag_li: Vec::new(),
        entry: Box::from("main.js"),
        chunk_li: vec![WorkerChunk {
            path: Box::from("main.js"),
            kind: WorkerChunkKind::Esm,
            data: source.as_bytes().to_vec(),
        }],
        db_binding_li: Vec::new(),
        bucket_binding_li: Vec::new(),
        email_binding_li: vec![EmailBindingSpec {
            binding: Box::from("SEND_EMAIL"),
            allow_domain_li: vec![Box::from("example.com")],
            max_send_per_call: 4,
        }],
        valkey_binding_li: Vec::new(),
        env_var_li: Vec::new(),
        quota: WorkerQuota::default(),
    }
}

fn make_event(
    raw_len: u64,
    trace_id: u64,
    hop_depth: u8,
    headers: Vec<HeaderItem>,
) -> InboundEmailEvent {
    let tenant = tenant_id();
    InboundEmailEvent {
        tenant_id: tenant,
        message_id: 22,
        from: Box::from("sender@remote.test"),
        to: Box::from("worker@example.com"),
        header_li: headers,
        raw_size_byte: raw_len,
        can_be_forwarded: true,
        blob: EmailBlobRef {
            tenant_id: tenant,
            account_id: 11,
            message_id: 22,
            object_key: Box::from("mail/7/11/22.eml"),
            len: raw_len,
        },
        trace_id,
        hop_depth,
    }
}

#[test]
fn email_streams_20mib_in_bounded_chunks_and_send_binding_writes_outbox() {
    let raw_len = 20 * 1024 * 1024;
    let state = Rc::new(RefCell::new(EmailState {
        raw: vec![b'x'; raw_len],
        ..EmailState::default()
    }));
    let host = EmailHost {
        state: Rc::clone(&state),
    };
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let mut engine = WorkerdEngine::new_with_email(&host, 32 * 1024 * 1024, 8).expect("engine");
        let source = r#"
      export default {
        async email(message, env, ctx) {
          const reader = message.raw.getReader();
          let total = 0;
          let maxChunk = 0;
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            total += value.length;
            if (value.length > maxChunk) maxChunk = value.length;
          }
          const sent = await env.SEND_EMAIL.send({
            from: 'worker@example.com',
            to: 'rcpt@remote.test',
            subject: 'reply',
            body: 'hello reply',
          });
          await message.forward('target@example.com', {
            'x-total': String(total),
            'x-max-chunk': String(maxChunk),
            'x-sent': JSON.stringify(sent),
          });
        }
      };
    "#;
        let bundle = make_bundle(source);
        engine.preload(&bundle).expect("preload");
        let action = engine
            .call_email(
                &bundle,
                &make_event(raw_len as u64, 55, 1, Vec::new()),
                &host,
            )
            .await
            .expect("call_email");
        let InboundEmailAction::Forward { to, header_li } = action else {
            panic!("expected forward action");
        };
        assert_eq!(to.as_ref(), "target@example.com");
        let find = |name: &str| {
            header_li
                .iter()
                .find(|h| h.name.as_ref() == name)
                .map(|h| h.val.to_string())
        };
        assert_eq!(find("x-total").as_deref(), Some("20971520"));
        let max_chunk: usize = find("x-max-chunk")
            .expect("max chunk")
            .parse()
            .expect("usize");
        assert!(max_chunk <= 65536, "chunk must stay bounded: {max_chunk}");
        let sent = find("x-sent").expect("sent json");
        assert!(sent.contains("\"accepted\":1"), "send result: {sent}");
        let guard = state.borrow();
        assert!(guard.read_call_cnt >= 320, "reads: {}", guard.read_call_cnt);
        assert_eq!(guard.max_read_len, 65536);
        assert_eq!(guard.send_li.len(), 1);
        assert_eq!(guard.send_li[0].0, "SEND_EMAIL");
        assert_eq!(guard.send_li[0].1.subject.as_ref(), "reply");
        assert_eq!(guard.send_li[0].1.body, b"hello reply");
        assert_eq!(guard.send_li[0].2.trace_id, 55);
        assert_eq!(guard.send_li[0].2.hop_depth, 1);
    }));
}

#[test]
fn email_actions_and_denied_send_are_structured() {
    let state = Rc::new(RefCell::new(EmailState {
        raw: b"From: a@b\r\n\r\nbody".to_vec(),
        ..EmailState::default()
    }));
    let host = EmailHost {
        state: Rc::clone(&state),
    };
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let mut engine = WorkerdEngine::new_with_email(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = r#"
      export default {
        async email(message, env, ctx) {
          const action = message.headers.get('x-action');
          if (action === 'reject') {
            message.setReject('policy denied');
          } else if (action === 'reply') {
            await message.reply('auto reply');
          } else if (action === 'store') {
            await message.store('Inbox');
          } else if (action === 'deny') {
            try {
              await env.SEND_EMAIL.send({ from: 'worker@evil.test', to: 'x@y.z', body: 'x' });
              message.setReject('should not happen');
            } catch (err) {
              message.setReject('denied: ' + String(err && err.message ? err.message : err));
            }
          } else if (action === 'loop') {
            try {
              await env.SEND_EMAIL.send({ from: 'worker@example.com', to: 'x@y.z', body: 'x' });
              message.setReject('should not happen');
            } catch (err) {
              message.setReject('loop: ' + String(err && err.message ? err.message : err));
            }
          }
        }
      };
    "#;
        let bundle = make_bundle(source);
        engine.preload(&bundle).expect("preload");

        let accept = engine
            .call_email(&bundle, &make_event(20, 1, 0, Vec::new()), &host)
            .await
            .expect("accept");
        assert_eq!(accept, InboundEmailAction::Accept);

        let reject = engine
            .call_email(
                &bundle,
                &make_event(20, 2, 0, vec![HeaderItem::new("x-action", "reject")]),
                &host,
            )
            .await
            .expect("reject");
        assert_eq!(
            reject,
            InboundEmailAction::Reject {
                reason: Box::from("policy denied")
            }
        );

        let reply = engine
            .call_email(
                &bundle,
                &make_event(20, 3, 0, vec![HeaderItem::new("x-action", "reply")]),
                &host,
            )
            .await
            .expect("reply");
        assert_eq!(
            reply,
            InboundEmailAction::Reply {
                body: b"auto reply".to_vec()
            }
        );

        let store = engine
            .call_email(
                &bundle,
                &make_event(20, 4, 0, vec![HeaderItem::new("x-action", "store")]),
                &host,
            )
            .await
            .expect("store");
        assert_eq!(
            store,
            InboundEmailAction::Store {
                mailbox: Some(Box::from("Inbox"))
            }
        );

        let denied = engine
            .call_email(
                &bundle,
                &make_event(20, 5, 0, vec![HeaderItem::new("x-action", "deny")]),
                &host,
            )
            .await
            .expect("deny");
        let InboundEmailAction::Reject { reason } = denied else {
            panic!("expected denied reject");
        };
        assert!(
            reason.contains("sender domain not allowed"),
            "reason: {reason}"
        );

        let looped = engine
            .call_email(
                &bundle,
                &make_event(20, 6, 4, vec![HeaderItem::new("x-action", "loop")]),
                &host,
            )
            .await
            .expect("loop");
        let InboundEmailAction::Reject { reason } = looped else {
            panic!("expected loop reject");
        };
        assert!(reason.contains("loop"), "reason: {reason}");
        let guard = state.borrow();
        assert_eq!(guard.depth_exceeded_cnt, 1);
        assert!(guard.send_li.is_empty());
    }));
}

#[test]
fn cloudflare_email_module_builder_and_reply_headers_work_end_to_end() {
    let state = Rc::new(RefCell::new(EmailState {
        raw: b"From: sender@remote.test\r\nMessage-ID: <m1@remote.test>\r\n\r\nhi".to_vec(),
        ..EmailState::default()
    }));
    let host = EmailHost {
        state: Rc::clone(&state),
    };
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let mut engine = WorkerdEngine::new_with_email(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = r#"
      import { EmailMessage } from 'cloudflare:email';
      export default {
        async email(message, env, ctx) {
          const mode = message.headers.get('x-mode');
          if (mode === 'send-builder') {
            const out = await env.SEND_EMAIL.send({
              from: { name: 'Bot', email: 'worker@example.com' },
              to: ['to@remote.test'],
              cc: 'cc@remote.test',
              bcc: 'bcc@remote.test',
              replyTo: 'reply@example.com',
              subject: 'Builder MIME',
              text: 'plain',
              html: '<b>html</b>',
              attachments: [{
                disposition: 'attachment',
                filename: 'note.txt',
                type: 'text/plain',
                content: 'attached',
              }],
            });
            await message.forward('fwd@example.com', { 'x-msg-id': out.messageId });
          } else if (mode === 'send-raw') {
            const msg = new EmailMessage(
              'worker@example.com',
              'raw@remote.test',
              'From: worker@example.com\r\nTo: raw@remote.test\r\nSubject: Raw\r\n\r\nraw body',
            );
            await env.SEND_EMAIL.send(msg);
          } else if (mode === 'reply-builder') {
            await message.reply({
              from: 'worker@example.com',
              subject: 'Re: Hi',
              text: 'reply plain',
              html: '<p>reply html</p>',
            });
          } else if (mode === 'cant-forward' && !message.canBeForwarded) {
            message.setReject('cannot forward');
          }
        }
      };
    "#;
        let bundle = make_bundle(source);
        engine.preload(&bundle).expect("preload");

        let fwd = engine
            .call_email(
                &bundle,
                &make_event(60, 11, 0, vec![HeaderItem::new("x-mode", "send-builder")]),
                &host,
            )
            .await
            .expect("send-builder");
        assert!(matches!(fwd, InboundEmailAction::Forward { .. }));

        let _ = engine
            .call_email(
                &bundle,
                &make_event(60, 12, 0, vec![HeaderItem::new("x-mode", "send-raw")]),
                &host,
            )
            .await
            .expect("send-raw");

        let reply = engine
            .call_email(
                &bundle,
                &make_event(
                    60,
                    13,
                    0,
                    vec![
                        HeaderItem::new("x-mode", "reply-builder"),
                        HeaderItem::new("Message-ID", "orig-1@remote.test"),
                        HeaderItem::new("References", "<root@remote.test>"),
                    ],
                ),
                &host,
            )
            .await
            .expect("reply-builder");
        let InboundEmailAction::Reply { body } = reply else {
            panic!("expected reply action");
        };
        let reply_text = String::from_utf8(body).expect("utf8 reply");
        assert!(reply_text.contains("In-Reply-To: <orig-1@remote.test>\r\n"));
        assert!(reply_text.contains("References: <root@remote.test> <orig-1@remote.test>\r\n"));
        assert!(reply_text.contains("Auto-Submitted: auto-replied\r\n"));

        let mut no_fwd_ev = make_event(60, 14, 0, vec![HeaderItem::new("x-mode", "cant-forward")]);
        no_fwd_ev.can_be_forwarded = false;
        let rejected = engine
            .call_email(&bundle, &no_fwd_ev, &host)
            .await
            .expect("cant-forward");
        assert_eq!(
            rejected,
            InboundEmailAction::Reject {
                reason: Box::from("cannot forward")
            }
        );

        let guard = state.borrow();
        assert_eq!(guard.send_li.len(), 2);
        let builder_req = &guard.send_li[0].1;
        assert!(
            builder_req
                .header_li
                .iter()
                .any(|h| h.name.as_ref() == "Cc")
        );
        assert!(
            builder_req
                .header_li
                .iter()
                .any(|h| h.name.as_ref() == "x-anydb-envelope-bcc")
        );
        assert!(!builder_req.is_raw_mime());
        assert!(guard.send_li[1].1.is_raw_mime());
    }));
}
