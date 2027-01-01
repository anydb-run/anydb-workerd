use std::time::Duration;

use anydb_spi_obj::ObjMeta;
use anydb_spi_type::TenantId;
use anydb_spi_worker::FetchHost;
use anydb_spi_worker::FnPath;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::ObjGetOpt;
use anydb_spi_worker::ObjGetRes;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::ObjListOpt;
use anydb_spi_worker::ObjListRes;
use anydb_spi_worker::ObjPutOpt;
use anydb_spi_worker::ScheduledEvent;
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

struct TestHost;

impl FetchHost for TestHost {
    async fn fetch(&self, req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Ok(WorkerRes {
            status: 200,
            header_li: vec![HeaderItem::new("x-path", req.url.as_ref())],
            body: b"host-ok".to_vec(),
        })
    }
}

impl SocketHost for TestHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for TestHost {
    type Obj<'a> = DisabledObj;
    type Sql<'a> = DisabledSql;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(DisabledObj)
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(DisabledSql)
    }
}

#[test]
fn engine_fetch_and_cache_behaviour() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = TestHost;
        let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch() {
          const res = await fetch('https://host.test/echo');
          return new Response((await res.text()) + ':js', { status: 202 });
        }
      };
    "#;
        let tenant = TenantId::new(7).expect("tenant");
        let bundle = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/demo", Some("v1")).expect("path"),
            compat_date: Box::from("2025-01-01"),
            compat_flag_li: Vec::new(),
            entry: Box::from("main.js"),
            chunk_li: vec![WorkerChunk {
                path: Box::from("main.js"),
                kind: WorkerChunkKind::Esm,
                data: source.to_vec(),
            }],
            db_binding_li: Vec::new(),
            bucket_binding_li: Vec::new(),
            email_binding_li: Vec::new(),
            valkey_binding_li: Vec::new(),
            env_var_li: Vec::new(),
            quota: WorkerQuota::default(),
        };
        engine.preload(&bundle).expect("preload");
        assert_eq!(engine.stats().cached_bundle_cnt, 1);
        let req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let res = engine.call_fetch(&bundle, req, &host).await.expect("fetch");
        assert_eq!(res.status, 202);
        assert_eq!(res.body, b"host-ok:js");
        assert_eq!(engine.evict(tenant, "ops/demo"), 1);
        assert_eq!(engine.stats().cached_bundle_cnt, 0);
        engine.set_mem_budget(1024);
        assert_eq!(engine.stats().budget_byte, 1024);
    }));
}

#[test]
fn oversized_bundle_runs_once_and_budget_shrink_evicts() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = TestHost;
        let mut engine = WorkerdEngine::new(&host, 2048, 8).expect("engine");
        let mut source =
            String::from("export default { async fetch() { return new Response('big'); } };");
        source.push_str(&" ".repeat(4096));
        let tenant = TenantId::new(7).expect("tenant");
        let big = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/big", Some("v1")).expect("path"),
            compat_date: Box::from("2025-01-01"),
            compat_flag_li: Vec::new(),
            entry: Box::from("main.js"),
            chunk_li: vec![WorkerChunk {
                path: Box::from("main.js"),
                kind: WorkerChunkKind::Esm,
                data: source.into_bytes(),
            }],
            db_binding_li: Vec::new(),
            bucket_binding_li: Vec::new(),
            email_binding_li: Vec::new(),
            valkey_binding_li: Vec::new(),
            env_var_li: Vec::new(),
            quota: WorkerQuota::default(),
        };
        engine.preload(&big).expect("oversized bundle is legal");
        assert_eq!(engine.stats().cached_bundle_cnt, 0);
        let req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let res = engine
            .call_fetch(&big, req, &host)
            .await
            .expect("one-shot fetch");
        assert_eq!(res.body, b"big");
        assert_eq!(engine.stats().cached_bundle_cnt, 0);

        let small = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/small", Some("v1")).expect("path"),
            compat_date: Box::from("2025-01-01"),
            compat_flag_li: Vec::new(),
            entry: Box::from("main.js"),
            chunk_li: vec![WorkerChunk {
                path: Box::from("main.js"),
                kind: WorkerChunkKind::Esm,
                data: b"export default { async fetch() { return new Response('s'); } };".to_vec(),
            }],
            db_binding_li: Vec::new(),
            bucket_binding_li: Vec::new(),
            email_binding_li: Vec::new(),
            valkey_binding_li: Vec::new(),
            env_var_li: Vec::new(),
            quota: WorkerQuota::default(),
        };
        engine.set_mem_budget(16 * 1024 * 1024);
        engine.preload(&small).expect("preload small");
        assert_eq!(engine.stats().cached_bundle_cnt, 1);
        engine.set_mem_budget(512);
        assert_eq!(engine.stats().cached_bundle_cnt, 0);
    }));
}

#[test]
fn scheduled_enforces_event_outcome_fail_closed() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = TestHost;
        let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
        let tenant = TenantId::new(7).expect("tenant");
        let mk_bundle = |module: &str, code: &[u8]| WorkerBundle {
            path: FnPath::parse_single(tenant, module, Some("v1")).expect("path"),
            compat_date: Box::from("2025-01-01"),
            compat_flag_li: Vec::new(),
            entry: Box::from("main.js"),
            chunk_li: vec![WorkerChunk {
                path: Box::from("main.js"),
                kind: WorkerChunkKind::Esm,
                data: code.to_vec(),
            }],
            db_binding_li: Vec::new(),
            bucket_binding_li: Vec::new(),
            email_binding_li: Vec::new(),
            valkey_binding_li: Vec::new(),
            env_var_li: Vec::new(),
            quota: WorkerQuota::default(),
        };
        let event = ScheduledEvent {
            cron: Box::from("* * * * *"),
            scheduled_time_ms: 1_735_689_600_000,
            payload: Vec::new(),
        };

        let ok_bundle = mk_bundle(
            "ops/sched_ok",
            b"export default { async scheduled() { return; } };",
        );
        engine
            .call_scheduled(&ok_bundle, &event, &host)
            .await
            .expect("ok scheduled must succeed");

        let err_bundle = mk_bundle(
            "ops/sched_err",
            b"export default { async scheduled() { throw new Error('cron-boom'); } };",
        );
        let err = match engine.call_scheduled(&err_bundle, &event, &host).await {
            Ok(()) => panic!("throwing scheduled() handler must fail closed"),
            Err(err) => err,
        };
        let text = err.to_string();
        assert!(
            text.contains("Exception(2)"),
            "expected Exception(2) diagnostic, got: {text}"
        );
    }));
}
