use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_obj::ObjMeta;
use anydb_spi_type::TenantId;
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

struct EchoStream {
    pending: Rc<RefCell<Vec<u8>>>,
    cursor: Rc<RefCell<usize>>,
}

impl SocketStream for EchoStream {
    async fn read(&mut self, max_len: usize, _t: Duration) -> WorkerResult<Vec<u8>> {
        let pending = self.pending.borrow();
        let mut cursor = self.cursor.borrow_mut();
        if *cursor >= pending.len() {
            return Ok(Vec::new());
        }
        let end = (*cursor + max_len).min(pending.len());
        let out = pending[*cursor..end].to_vec();
        *cursor = end;
        Ok(out)
    }

    async fn write_all(&mut self, buf: &[u8], _t: Duration) -> WorkerResult<()> {
        self.pending.borrow_mut().extend_from_slice(buf);
        Ok(())
    }

    async fn shutdown_write(&mut self) -> WorkerResult<()> {
        Ok(())
    }

    async fn upgrade_tls(self, _name: &str, _t: Duration) -> WorkerResult<Self> {
        Err(WorkerErr::InvalidState(Box::from("no tls")))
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

struct EchoHost;

impl FetchHost for EchoHost {
    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl SocketHost for EchoHost {
    type Stream = EchoStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Ok(EchoStream {
            pending: Rc::new(RefCell::new(Vec::new())),
            cursor: Rc::new(RefCell::new(0)),
        })
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("no tls")))
    }
}

impl WorkerHost for EchoHost {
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
fn engine_socket_connect_roundtrip() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = EchoHost;
        let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      import { connect } from 'cloudflare:sockets';
      export default {
        async fetch() {
          const socket = connect({ hostname: 'echo.test', port: 1234 });
          const writer = socket.writable.getWriter();
          await writer.write(new TextEncoder().encode('ping'));
          const reader = socket.readable.getReader();
          const { value } = await reader.read();
          return new Response(new TextDecoder().decode(value));
        }
      };
    "#;
        let tenant = TenantId::new(9).expect("tenant");
        let bundle = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/socket", Some("v1")).expect("path"),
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
        let req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let res = engine.call_fetch(&bundle, req, &host).await.expect("fetch");
        assert_eq!(res.status, 200);
        assert_eq!(res.body, b"ping");
    }));
}
