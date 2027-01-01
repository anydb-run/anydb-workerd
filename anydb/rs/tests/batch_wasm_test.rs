use std::time::Duration;

use anydb_spi_obj::ObjMeta;
use anydb_spi_type::OwnedDatum;
use anydb_spi_type::TenantId;
use anydb_spi_worker::DbBindingSpec;
use anydb_spi_worker::FetchHost;
use anydb_spi_worker::FnPath;
use anydb_spi_worker::ObjGetOpt;
use anydb_spi_worker::ObjGetRes;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::ObjListOpt;
use anydb_spi_worker::ObjListRes;
use anydb_spi_worker::ObjPutOpt;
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

struct BatchSqlHost;

impl SqlHost for BatchSqlHost {
    type Tx = DisabledSqlTx;

    async fn query_all(&self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        Err(WorkerErr::Db(Box::from("expected batch")))
    }

    async fn exec(&self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        Err(WorkerErr::Db(Box::from("expected batch")))
    }

    async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
        assert_eq!(stmt_li.len(), 2);
        let mut out = Vec::new();
        for stmt in stmt_li {
            let value = stmt.param_li.first().cloned().unwrap_or(OwnedDatum::Null);
            out.push(SqlRes {
                col_li: vec![Box::from("v")],
                row_li: vec![vec![value]],
                meta: SqlMeta {
                    changes: 1,
                    last_row_id: Some(1),
                    duration_us: 5,
                },
            });
        }
        Ok(out)
    }

    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }
}

struct BatchHost;

impl FetchHost for BatchHost {
    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl SocketHost for BatchHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for BatchHost {
    type Obj<'a> = DisabledObj;
    type Sql<'a> = BatchSqlHost;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(DisabledObj)
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(BatchSqlHost)
    }
}

// Minimal wasm module exporting add(i32, i32) -> i32.
const WASM_ADD: &[u8] = &[
    0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x07, 0x01, 0x60, 0x02, 0x7f, 0x7f, 0x01,
    0x7f, 0x03, 0x02, 0x01, 0x00, 0x07, 0x07, 0x01, 0x03, 0x61, 0x64, 0x64, 0x00, 0x00, 0x0a, 0x09,
    0x01, 0x07, 0x00, 0x20, 0x00, 0x20, 0x01, 0x6a, 0x0b,
];

#[test]
fn d1_batch_and_wasm_module_execute() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = BatchHost;
        let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      import add from './add.wasm';
      export default {
        async fetch(_req, env) {
          const inst = await WebAssembly.instantiate(add);
          const res = await env.DB.batch([
            env.DB.prepare('INSERT INTO t VALUES ($1)').bind(1),
            env.DB.prepare('INSERT INTO t VALUES ($1)').bind(2),
          ]);
          return new Response(`${inst.exports.add(2, 3)}:${res.length}:${res[0].meta.changes}:${res[1].meta.changes}`);
        }
      };
    "#;
        let tenant = TenantId::new(11).expect("tenant");
        let bundle = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/batch", Some("v1")).expect("path"),
            compat_date: Box::from("2025-01-01"),
            compat_flag_li: Vec::new(),
            entry: Box::from("main.js"),
            chunk_li: vec![
                WorkerChunk {
                    path: Box::from("main.js"),
                    kind: WorkerChunkKind::Esm,
                    data: source.to_vec(),
                },
                WorkerChunk {
                    path: Box::from("add.wasm"),
                    kind: WorkerChunkKind::Wasm,
                    data: WASM_ADD.to_vec(),
                },
            ],
            db_binding_li: vec![DbBindingSpec {
                binding: Box::from("DB"),
                tenant_id: tenant,
                db_name: Box::from("main"),
                read_only: false,
            }],
            bucket_binding_li: Vec::new(),
            email_binding_li: Vec::new(),
            valkey_binding_li: Vec::new(),
            env_var_li: Vec::new(),
            quota: WorkerQuota::default(),
        };
        engine.preload(&bundle).expect("preload");
        let req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let res = engine.call_fetch(&bundle, req, &host).await.expect("fetch");
        assert_eq!(res.status, 200);
        assert_eq!(res.body, b"5:2:1:1");
    }));
}
