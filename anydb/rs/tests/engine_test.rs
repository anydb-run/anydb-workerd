use std::time::Duration;

use anydb_worker_spi::{
  FnPath, HeaderItem, NoopSocketStream, NoopSqlTx, ObjCall, ObjCallRes, SqlCallKind, SqlStmt,
  WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerEngine, WorkerErr, WorkerHost, WorkerMethod,
  WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_workerd::WorkerdEngine;
use hio::{Backend, RuntimeBuilder};

struct TestHost;

impl WorkerHost for TestHost {
  type Stream = NoopSocketStream;
  type Tx = NoopSqlTx;

  async fn fetch(&self, req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
    Ok(WorkerRes {
      status: 200,
      header_li: vec![HeaderItem::new("x-path", req.url.as_ref())],
      body: b"host-ok".to_vec(),
    })
  }

  async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
    Err(WorkerErr::EgressDenied(Box::from("disabled")))
  }

  async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
    Err(WorkerErr::EgressDenied(Box::from("disabled")))
  }

  async fn sql(&self, _b: &str, _k: SqlCallKind, _s: &[SqlStmt]) -> WorkerResult<Vec<anydb_worker_spi::SqlRes>> {
    Err(WorkerErr::Db(Box::from("disabled")))
  }

  async fn sql_begin(&self, _b: &str) -> WorkerResult<Self::Tx> {
    Err(WorkerErr::Db(Box::from("disabled")))
  }

  async fn obj(&self, _b: &str, _c: ObjCall) -> WorkerResult<ObjCallRes> {
    Err(WorkerErr::Obj(Box::from("disabled")))
  }
}

#[test]
fn engine_fetch_and_cache_behaviour() {
  let runtime = RuntimeBuilder::new().backend(Backend::Epoll).build().expect("runtime");
  runtime.block_on(async {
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
    let bundle = WorkerBundle {
      path: FnPath::parse_single(7, "ops/demo", Some("v1")).expect("path"),
      compat_date: Box::from("2025-01-01"),
      compat_flag_li: Vec::new(),
      entry: Box::from("main.js"),
      chunk_li: vec![WorkerChunk { path: Box::from("main.js"), kind: WorkerChunkKind::Esm, data: source.to_vec() }],
      db_binding_li: Vec::new(),
      bucket_binding_li: Vec::new(),
      env_var_li: Vec::new(),
      quota: WorkerQuota::default(),
    };
    engine.preload(&bundle).expect("preload");
    assert_eq!(engine.stats().cached_bundle_cnt, 1);
    let req = WorkerReq { method: WorkerMethod::Get, url: Box::from("https://worker.test/"), header_li: Vec::new(), body: Vec::new() };
    let res = engine.call_fetch(&bundle, req, &host).await.expect("fetch");
    assert_eq!(res.status, 202);
    assert_eq!(res.body, b"host-ok:js");
    assert_eq!(engine.evict(7, "ops/demo"), 1);
    assert_eq!(engine.stats().cached_bundle_cnt, 0);
    engine.set_mem_budget(1024);
    assert_eq!(engine.stats().budget_byte, 1024);
  });
}
