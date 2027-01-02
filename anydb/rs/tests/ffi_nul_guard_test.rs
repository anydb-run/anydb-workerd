use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_obj::ObjMeta;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::Jurisdiction;
use anydb_spi_type::LocationHint;
use anydb_spi_type::ReadConsistency;
use anydb_spi_type::TenantId;
use anydb_spi_worker::BucketBindingSpec;
use anydb_spi_worker::DbBindingSpec;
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
use anydb_spi_worker::ScheduledEvent;
use anydb_spi_worker::SocketHost;
use anydb_spi_worker::SocketStream;
use anydb_spi_worker::SqlHost;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlRes;
use anydb_spi_worker::SqlStmt;
use anydb_spi_worker::SqlTx;
use anydb_spi_worker::ValkeyBindingSpec;
use anydb_spi_worker::ValkeyCmd;
use anydb_spi_worker::ValkeyHost;
use anydb_spi_worker::ValkeyValue;
use anydb_spi_worker::WorkerBundle;
use anydb_spi_worker::WorkerChunk;
use anydb_spi_worker::WorkerChunkKind;
use anydb_spi_worker::WorkerEngine;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerMethod;
use anydb_spi_worker::WorkerQuota;
use anydb_spi_worker::WorkerReq;
use anydb_spi_worker::WorkerRes;
use anydb_spi_worker::WorkerResult;
use anydb_worker_workerd::WorkerdEngine;
use hio::Runtime;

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

type SeenValkeyLog = Rc<RefCell<Vec<(String, Vec<u8>)>>>;

#[derive(Default)]
struct GuardTestHost {
    seen_valkey: SeenValkeyLog,
}

impl FetchHost for GuardTestHost {
    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl SocketHost for GuardTestHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for GuardTestHost {
    type Obj<'a> = DisabledObj;
    type Sql<'a> = DisabledSql;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(DisabledObj)
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(DisabledSql)
    }
}

impl EmailBinding for GuardTestHost {
    async fn send_email(
        &self,
        _binding: &str,
        _req: OutboundEmailReq,
        _ctx: TriggerCtx,
    ) -> WorkerResult<OutboundEmailRes> {
        Ok(OutboundEmailRes {
            message_id: 1,
            outbox_id: 1,
            accepted: 1,
        })
    }

    async fn read_email_raw(
        &self,
        _blob: &EmailBlobRef,
        _offset: u64,
        _len: usize,
    ) -> WorkerResult<Vec<u8>> {
        Ok(Vec::new())
    }

    async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
        Err(WorkerErr::EmailDenied(Box::from("disabled")))
    }
}

impl ValkeyHost for GuardTestHost {
    async fn valkey_exec(&self, binding: &str, cmd: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
        let key = cmd.arg_li.get(1).cloned().unwrap_or_default();
        self.seen_valkey
            .borrow_mut()
            .push((binding.to_owned(), key));
        Ok(ValkeyValue::Simple(b"OK".to_vec()))
    }

    async fn valkey_pipeline(
        &self,
        binding: &str,
        cmd_li: &[ValkeyCmd],
    ) -> WorkerResult<Vec<ValkeyValue>> {
        let mut out = Vec::with_capacity(cmd_li.len());
        for cmd in cmd_li {
            out.push(self.valkey_exec(binding, cmd).await?);
        }
        Ok(out)
    }
}

fn base_bundle(tenant: TenantId, module: &str, version: &str) -> WorkerBundle {
    let source = br#"
      export default {
        async fetch(req, env) {
          const url = new URL(req.url);
          if (url.pathname === '/vk') {
            await env.CACHE.set('k1', 'v1');
            return new Response('vk-ok');
          }
          return new Response('fetch-ok:' + (env.MODE || 'none'));
        },
        async scheduled() {
          return;
        },
        async email() {
          return;
        }
      };
    "#;
    WorkerBundle {
        path: FnPath::parse_single(tenant, module, Some(version)).expect("path"),
        compat_date: Box::from("2025-01-01"),
        compat_flag_li: Vec::new(),
        entry: Box::from("main.js"),
        chunk_li: vec![WorkerChunk {
            path: Box::from("main.js"),
            kind: WorkerChunkKind::Esm,
            data: source.to_vec(),
        }],
        db_binding_li: vec![DbBindingSpec {
            binding: Box::from("DB"),
            tenant_id: tenant,
            db_name: Box::from("main"),
            read_only: false,
        }],
        bucket_binding_li: vec![BucketBindingSpec {
            binding: Box::from("BUCKET"),
            tenant_id: tenant,
            prefix: Box::from("obj/"),
            read_only: false,
            jurisdiction: Jurisdiction::default(),
            location_hint: LocationHint::default(),
            default_consistency: ReadConsistency::default(),
        }],
        email_binding_li: vec![EmailBindingSpec {
            binding: Box::from("SEND_EMAIL"),
            allow_domain_li: vec![Box::from("example.com")],
            max_send_per_call: 2,
        }],
        valkey_binding_li: vec![ValkeyBindingSpec {
            binding: Box::from("CACHE"),
            tenant_id: tenant,
            db: 0,
            prefix: Box::from("app:"),
            read_only: false,
            allow_script: false,
        }],
        env_var_li: vec![(Box::from("MODE"), Box::from("prod"))],
        quota: WorkerQuota::default(),
    }
}

fn ok_req(path: &str) -> WorkerReq {
    WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("https://worker.test{path}")),
        header_li: Vec::new(),
        body: Vec::new(),
    }
}

fn ok_email_event(tenant: TenantId) -> InboundEmailEvent {
    InboundEmailEvent {
        tenant_id: tenant,
        message_id: 22,
        from: Box::from("sender@remote.test"),
        to: Box::from("worker@example.com"),
        header_li: vec![HeaderItem::new("x-trace", "ok")],
        raw_size_byte: 0,
        can_be_forwarded: true,
        blob: EmailBlobRef {
            tenant_id: tenant,
            account_id: 11,
            message_id: 22,
            object_key: Box::from("mail/7/11/22.eml"),
            len: 0,
        },
        trace_id: 1,
        hop_depth: 0,
    }
}

fn assert_nul_bundle_rejected(err: WorkerErr, label: &str) {
    assert!(
        matches!(err, WorkerErr::Bundle(_)),
        "{label}: expected WorkerErr::Bundle, got {err:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("NUL"),
        "{label}: expected NUL diagnostic, got {msg}"
    );
}

#[test]
fn bundle_ffi_rejects_interior_nul_across_all_fields() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = GuardTestHost::default();
        let mut engine =
            WorkerdEngine::new_with_email_and_valkey(&host, 16 * 1024 * 1024, 8).expect("engine");
        let tenant = TenantId::new(7).expect("tenant");

        let valid = base_bundle(tenant, "ops/nul_valid", "v1");
        engine.preload(&valid).expect("valid bundle preload");
        let vk_res = engine
            .call_fetch(&valid, ok_req("/vk"), &host)
            .await
            .expect("valid valkey fetch");
        assert_eq!(vk_res.status, 200);
        assert_eq!(vk_res.body, b"vk-ok");
        assert_eq!(
            host.seen_valkey.borrow().as_slice(),
            &[(String::from("CACHE"), b"app:k1".to_vec())]
        );

        let mut cases: Vec<(&str, WorkerBundle)> = Vec::new();

        let mut b = base_bundle(tenant, "ops/nul_vk_prefix", "v1");
        b.valkey_binding_li[0].prefix = Box::from("app:\0");
        cases.push(("valkey.prefix", b));

        let mut b = base_bundle(tenant, "ops/nul_vk_binding", "v1");
        b.valkey_binding_li[0].binding = Box::from("CACHE\0");
        cases.push(("valkey.binding", b));

        let mut b = base_bundle(tenant, "ops/nul_sql_binding", "v1");
        b.db_binding_li[0].binding = Box::from("DB\0");
        cases.push(("sql.binding", b));

        let mut b = base_bundle(tenant, "ops/nul_sql_db", "v1");
        b.db_binding_li[0].db_name = Box::from("main\0");
        cases.push(("sql.db_name", b));

        let mut b = base_bundle(tenant, "ops/nul_bucket_binding", "v1");
        b.bucket_binding_li[0].binding = Box::from("BUCKET\0");
        cases.push(("bucket.binding", b));

        let mut b = base_bundle(tenant, "ops/nul_bucket_prefix", "v1");
        b.bucket_binding_li[0].prefix = Box::from("obj/\0");
        cases.push(("bucket.prefix", b));

        let mut b = base_bundle(tenant, "ops/nul_email_binding", "v1");
        b.email_binding_li[0].binding = Box::from("SEND_EMAIL\0");
        cases.push(("email.binding", b));

        let mut b = base_bundle(tenant, "ops/nul_env_name", "v1");
        b.env_var_li[0].0 = Box::from("MODE\0");
        cases.push(("env.name", b));

        let mut b = base_bundle(tenant, "ops/nul_env_val", "v1");
        b.env_var_li[0].1 = Box::from("prod\0");
        cases.push(("env.value", b));

        let mut b = base_bundle(tenant, "ops/nul_chunk_path", "v1");
        b.chunk_li[0].path = Box::from("main\0.js");
        cases.push(("chunk.path", b));

        let mut b = base_bundle(tenant, "ops/nul_entry", "v1");
        b.entry = Box::from("main\0.js");
        cases.push(("bundle.entry", b));

        let mut b = base_bundle(tenant, "ops/nul_compat_date", "v1");
        b.compat_date = Box::from("2025-01-01\0");
        cases.push(("bundle.compat_date", b));

        let mut b = base_bundle(tenant, "ops/nul_compat_flag", "v1");
        b.compat_flag_li.push(Box::from("nodejs_compat\0"));
        cases.push(("bundle.compat_flag", b));

        let mut b = base_bundle(tenant, "ops/nul_version", "v1\0evil");
        b.path.version = Some(Box::from("v1\0evil"));
        cases.push(("bundle.version", b));

        let mut b = base_bundle(tenant, "ops/nul_module", "v1");
        b.path.module = Box::from("ops/nul\0");
        cases.push(("bundle.module", b));

        for (label, bad_bundle) in cases {
            let preload_err = engine
                .preload(&bad_bundle)
                .expect_err("preload must fail closed on NUL");
            assert_nul_bundle_rejected(preload_err, label);

            let fetch_err = engine
                .call_fetch(&bad_bundle, ok_req("/"), &host)
                .await
                .expect_err("call_fetch must fail closed on NUL");
            assert_nul_bundle_rejected(fetch_err, label);
        }

        let after_res = engine
            .call_fetch(&valid, ok_req("/"), &host)
            .await
            .expect("valid fetch after NUL rejections");
        assert_eq!(after_res.status, 200);
        assert_eq!(after_res.body, b"fetch-ok:prod");
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}

#[test]
fn fetch_scheduled_and_email_reject_interior_nul_and_overflow() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = GuardTestHost::default();
        // Force one-shot compilation path as well (budget smaller than bundle weight).
        let mut engine = WorkerdEngine::new_with_email_and_valkey(&host, 512, 8).expect("engine");
        let tenant = TenantId::new(17).expect("tenant");
        let bundle = base_bundle(tenant, "ops/call_nul", "v1");

        let mut bad_url_req = ok_req("/ok");
        bad_url_req.url = Box::from("https://worker.test/a\0b");
        assert_nul_bundle_rejected(
            engine
                .call_fetch(&bundle, bad_url_req, &host)
                .await
                .expect_err("fetch url NUL must fail"),
            "req.url",
        );

        let mut bad_hdr_name = ok_req("/ok");
        bad_hdr_name
            .header_li
            .push(HeaderItem::new("x-bad\0name", "v"));
        assert_nul_bundle_rejected(
            engine
                .call_fetch(&bundle, bad_hdr_name, &host)
                .await
                .expect_err("fetch header name NUL must fail"),
            "req.header.name",
        );

        let mut bad_hdr_val = ok_req("/ok");
        bad_hdr_val
            .header_li
            .push(HeaderItem::new("x-bad-val", "a\0b"));
        assert_nul_bundle_rejected(
            engine
                .call_fetch(&bundle, bad_hdr_val, &host)
                .await
                .expect_err("fetch header val NUL must fail"),
            "req.header.val",
        );

        let bad_cron = ScheduledEvent {
            cron: Box::from("*/5 * * * *\0evil"),
            scheduled_time_ms: 1_735_689_600_000,
            payload: Vec::new(),
        };
        assert_nul_bundle_rejected(
            engine
                .call_scheduled(&bundle, &bad_cron, &host)
                .await
                .expect_err("scheduled cron NUL must fail"),
            "scheduled.cron",
        );

        let overflow_ts = ScheduledEvent {
            cron: Box::from("* * * * *"),
            scheduled_time_ms: 9_223_372_036_854_775_808,
            payload: Vec::new(),
        };
        let ts_err = engine
            .call_scheduled(&bundle, &overflow_ts, &host)
            .await
            .expect_err("scheduled_time_ms > i64::MAX must fail");
        assert!(
            matches!(ts_err, WorkerErr::Engine(_)),
            "expected WorkerErr::Engine, got {ts_err:?}"
        );

        let max_u64_ts = ScheduledEvent {
            cron: Box::from("* * * * *"),
            scheduled_time_ms: u64::MAX,
            payload: Vec::new(),
        };
        let max_err = engine
            .call_scheduled(&bundle, &max_u64_ts, &host)
            .await
            .expect_err("scheduled_time_ms = u64::MAX must fail");
        assert!(
            matches!(max_err, WorkerErr::Engine(_)),
            "expected WorkerErr::Engine, got {max_err:?}"
        );

        let mut bad_from = ok_email_event(tenant);
        bad_from.from = Box::from("sender\0@remote.test");
        assert_nul_bundle_rejected(
            engine
                .call_email(&bundle, &bad_from, &host)
                .await
                .expect_err("email from NUL must fail"),
            "email.from",
        );

        let mut bad_to = ok_email_event(tenant);
        bad_to.to = Box::from("rcpt\0@example.com");
        assert_nul_bundle_rejected(
            engine
                .call_email(&bundle, &bad_to, &host)
                .await
                .expect_err("email to NUL must fail"),
            "email.to",
        );

        let mut bad_key = ok_email_event(tenant);
        bad_key.blob.object_key = Box::from("mail/7/11/22.eml\0");
        assert_nul_bundle_rejected(
            engine
                .call_email(&bundle, &bad_key, &host)
                .await
                .expect_err("email object_key NUL must fail"),
            "email.object_key",
        );

        let mut bad_email_hdr_name = ok_email_event(tenant);
        bad_email_hdr_name
            .header_li
            .push(HeaderItem::new("x-hdr\0", "v"));
        assert_nul_bundle_rejected(
            engine
                .call_email(&bundle, &bad_email_hdr_name, &host)
                .await
                .expect_err("email header name NUL must fail"),
            "email.header.name",
        );

        let mut bad_email_hdr_val = ok_email_event(tenant);
        bad_email_hdr_val
            .header_li
            .push(HeaderItem::new("x-hdr", "v\0"));
        assert_nul_bundle_rejected(
            engine
                .call_email(&bundle, &bad_email_hdr_val, &host)
                .await
                .expect_err("email header val NUL must fail"),
            "email.header.val",
        );

        let fetch_ok = engine
            .call_fetch(&bundle, ok_req("/"), &host)
            .await
            .expect("valid fetch roundtrip");
        assert_eq!(fetch_ok.status, 200);
        assert_eq!(fetch_ok.body, b"fetch-ok:prod");

        let sched_ok = ScheduledEvent {
            cron: Box::from("*/5 * * * *"),
            scheduled_time_ms: 9_223_372_036_854_775_807,
            payload: Vec::new(),
        };
        engine
            .call_scheduled(&bundle, &sched_ok, &host)
            .await
            .expect("valid scheduled roundtrip at i64::MAX");

        let email_ok = engine
            .call_email(&bundle, &ok_email_event(tenant), &host)
            .await
            .expect("valid email roundtrip");
        assert_eq!(email_ok, InboundEmailAction::Accept);

        // Uncached invalid-JS bundle: NUL / overflow validation must reject before get_or_compile().
        let mut uncompilable = base_bundle(tenant, "ops/invalid_js_precheck", "v1");
        uncompilable.chunk_li[0].data = b"export default {{{ syntax error".to_vec();

        let mut bad_uncomp_req = ok_req("/precheck\0bad");
        bad_uncomp_req.header_li.push(HeaderItem::new("x-k", "v"));
        assert_nul_bundle_rejected(
            engine
                .call_fetch(&uncompilable, bad_uncomp_req, &host)
                .await
                .expect_err("fetch NUL must fail before compile"),
            "precheck.req.url",
        );

        let mut bad_uncomp_hdr = ok_req("/precheck");
        bad_uncomp_hdr.header_li.push(HeaderItem::new("x-k\0", "v"));
        assert_nul_bundle_rejected(
            engine
                .call_fetch(&uncompilable, bad_uncomp_hdr, &host)
                .await
                .expect_err("fetch header NUL must fail before compile"),
            "precheck.req.header",
        );

        let bad_uncomp_cron = ScheduledEvent {
            cron: Box::from("0 *\0 * * *"),
            scheduled_time_ms: 1_735_689_600_000,
            payload: Vec::new(),
        };
        assert_nul_bundle_rejected(
            engine
                .call_scheduled(&uncompilable, &bad_uncomp_cron, &host)
                .await
                .expect_err("scheduled NUL must fail before compile"),
            "precheck.scheduled.cron",
        );

        let bad_uncomp_ts = ScheduledEvent {
            cron: Box::from("0 * * * *"),
            scheduled_time_ms: u64::MAX,
            payload: Vec::new(),
        };
        let precheck_ts_err = engine
            .call_scheduled(&uncompilable, &bad_uncomp_ts, &host)
            .await
            .expect_err("scheduled overflow must fail before compile");
        assert!(
            matches!(&precheck_ts_err, WorkerErr::Engine(msg) if msg.contains("scheduled_time_ms")),
            "expected scheduled_time_ms overflow error before compile, got {precheck_ts_err:?}"
        );

        let mut bad_uncomp_email = ok_email_event(tenant);
        bad_uncomp_email.from = Box::from("bad\0@remote.test");
        assert_nul_bundle_rejected(
            engine
                .call_email(&uncompilable, &bad_uncomp_email, &host)
                .await
                .expect_err("email NUL must fail before compile"),
            "precheck.email.from",
        );

        // Confirm valid inputs on the same uncompilable bundle actually reach compile and fail there.
        let compile_err = engine
            .call_fetch(&uncompilable, ok_req("/"), &host)
            .await
            .expect_err("valid request must reach bundle compilation and fail on invalid JS");
        assert!(
            matches!(compile_err, WorkerErr::Engine(_)),
            "expected compile WorkerErr::Engine, got {compile_err:?}"
        );

        assert_eq!(engine.stats().cached_bundle_cnt, 0);
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}
