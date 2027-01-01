use std::cell::Cell;
use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;
use std::str::from_utf8;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use anydb_spi_obj::Checksum;
use anydb_spi_obj::ObjKey;
use anydb_spi_obj::ObjMeta;
use anydb_spi_type::Datum;
use anydb_spi_type::Epoch;
use anydb_spi_type::Jurisdiction;
use anydb_spi_type::LocationHint;
use anydb_spi_type::ReadConsistency;
use anydb_spi_type::SqlType;
use anydb_spi_type::TenantId;
use anydb_spi_worker::BucketBindingSpec;
use anydb_spi_worker::DbBindingSpec;
use anydb_spi_worker::FetchHost;
use anydb_spi_worker::FnPath;
use anydb_spi_worker::ObjBody;
use anydb_spi_worker::ObjGetOpt;
use anydb_spi_worker::ObjGetRes;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::ObjListOpt;
use anydb_spi_worker::ObjListRes;
use anydb_spi_worker::ObjPutOpt;
use anydb_spi_worker::SocketHost;
use anydb_spi_worker::SocketStream;
use anydb_spi_worker::SqlFlatSink;
use anydb_spi_worker::SqlHost;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlRes;
use anydb_spi_worker::SqlStmt;
use anydb_spi_worker::SqlStmtRef;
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
use hio::Either;
use hio::Runtime;
use hio::time::timeout;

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

struct ParkState {
    parked: bool,
    released: bool,
    park_waker: Option<Waker>,
    release_waker: Option<Waker>,
}

struct ZeroCopySql {
    park: Rc<RefCell<ParkState>>,
}

impl SqlHost for ZeroCopySql {
    type Tx = DisabledSqlTx;

    async fn query_all(&self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        Ok(SqlRes::default())
    }

    async fn exec(&self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        Ok(SqlMeta::default())
    }

    async fn batch(&self, _stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
        Ok(Vec::new())
    }

    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn query_flat_into<S: SqlFlatSink>(
        &self,
        stmt: &SqlStmtRef<'_>,
        _keep_row: bool,
        sink: &mut S,
    ) -> WorkerResult<()> {
        if stmt.sql == "PARK" {
            {
                let mut st = self.park.borrow_mut();
                st.parked = true;
                if let Some(w) = st.park_waker.take() {
                    w.wake();
                }
            }
            poll_fn(|cx| {
                let mut st = self.park.borrow_mut();
                if st.released {
                    Poll::Ready(())
                } else {
                    st.release_waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await;
        }
        let val = match stmt.sql {
            "LARGE_SQL" => "S".repeat(48 * 1024),
            "BOUNDARY_SQL" => "B".repeat(4096),
            "EMPTY_SQL" => String::new(),
            _ => String::from("ok"),
        };
        sink.begin_stmt(&[("payload", SqlType::Text)])?;
        if stmt.sql == "EMPTY_BYTEA" {
            sink.push_datum_row(&[Datum::Bytea(&[])])?;
        } else {
            sink.push_datum_row(&[Datum::Text(&val)])?;
        }
        sink.end_stmt(SqlMeta {
            changes: 0,
            last_row_id: None,
            duration_us: 100,
        })
    }
}

fn make_meta(key: &str, len: usize, crc_seed: &[u8]) -> WorkerResult<ObjMeta> {
    let parsed = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(Box::from(e.to_string())))?;
    Ok(ObjMeta::new(
        parsed,
        len as u64,
        1,
        Checksum::crc32c(crc_seed),
        Epoch::new(1),
        1,
    ))
}

struct ZeroCopyObj;

impl ObjHost for ZeroCopyObj {
    async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
        Ok(Some(make_meta(key, 4, b"head")?))
    }

    async fn get(&self, key: &str, _opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
        let data = if key == "large.bin" {
            vec![0x5a_u8; 32 * 1024]
        } else if key == "empty.bin" {
            Vec::new()
        } else {
            b"tiny".to_vec()
        };
        let meta = make_meta(key, data.len(), &data)?;
        Ok(ObjGetRes::Body(ObjBody {
            meta,
            range: None,
            data,
        }))
    }

    async fn put(&self, key: &str, data: &[u8], _opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
        Ok(Some(make_meta(key, data.len(), data)?))
    }

    async fn delete_batch(&self, _key_li: &[&str]) -> WorkerResult<usize> {
        Ok(0)
    }

    async fn list(&self, _opt: ObjListOpt) -> WorkerResult<ObjListRes> {
        let mut object_li = Vec::with_capacity(64);
        for i in 0..64 {
            let key = format!("dir/item-{i:03}-padding-to-exceed-four-kib-json-response.txt");
            object_li.push(make_meta(&key, 128, key.as_bytes())?);
        }
        Ok(ObjListRes {
            object_li,
            delimited_prefix_li: Vec::new(),
            cursor: None,
            truncated: false,
        })
    }
}

struct ZeroCopyHost {
    park: Rc<RefCell<ParkState>>,
    fetch_calls: Cell<usize>,
}

impl ZeroCopyHost {
    fn new() -> Self {
        Self {
            park: Rc::new(RefCell::new(ParkState {
                parked: false,
                released: false,
                park_waker: None,
                release_waker: None,
            })),
            fetch_calls: Cell::new(0),
        }
    }
}

impl FetchHost for ZeroCopyHost {
    async fn fetch(&self, req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        self.fetch_calls.set(self.fetch_calls.get() + 1);
        let body = if req.url.contains("large") {
            vec![b'F'; 40 * 1024]
        } else if req.url.contains("threshold-over") {
            vec![b'T'; 4097]
        } else if req.url.contains("threshold-exact") {
            vec![b'E'; 4096]
        } else if req.url.contains("empty") {
            Vec::new()
        } else {
            b"small-fetch".to_vec()
        };
        Ok(WorkerRes {
            status: 200,
            header_li: Vec::new(),
            body,
        })
    }
}

impl SocketHost for ZeroCopyHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for ZeroCopyHost {
    type Obj<'a> = ZeroCopyObj;
    type Sql<'a> = ZeroCopySql;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(ZeroCopyObj)
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(ZeroCopySql {
            park: Rc::clone(&self.park),
        })
    }
}

impl ValkeyHost for ZeroCopyHost {
    async fn valkey_exec(&self, _binding: &str, cmd: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
        let key = cmd
            .arg_li
            .get(1)
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .unwrap_or_default();
        if key == "big" {
            Ok(ValkeyValue::Bulk(vec![b'V'; 36 * 1024]))
        } else if key == "empty" {
            Ok(ValkeyValue::Bulk(Vec::new()))
        } else {
            Ok(ValkeyValue::Bulk(b"vk".to_vec()))
        }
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

fn build_bundle(tenant: TenantId, source: &[u8]) -> WorkerBundle {
    WorkerBundle {
        path: FnPath::parse_single(tenant, "ops/zerocopy", Some("v1")).expect("path"),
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
            prefix: Box::from(""),
            read_only: false,
            jurisdiction: Jurisdiction::default(),
            location_hint: LocationHint::default(),
            default_consistency: ReadConsistency::default(),
        }],
        email_binding_li: Vec::new(),
        valkey_binding_li: vec![ValkeyBindingSpec {
            binding: Box::from("CACHE"),
            tenant_id: tenant,
            db: 0,
            prefix: Box::from(""),
            read_only: false,
            allow_script: false,
        }],
        env_var_li: Vec::new(),
        quota: WorkerQuota::default(),
    }
}

#[test]
fn zerocopy_large_sql_valkey_obj_and_fetch_roundtrip() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = ZeroCopyHost::new();
        let mut engine =
            WorkerdEngine::new_with_valkey(&host, 32 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch(_req, env) {
          const bigSql = await env.DB.prepare('LARGE_SQL').first('payload');
          const boundarySql = await env.DB.prepare('BOUNDARY_SQL').first('payload');
          const smallSql = await env.DB.prepare('SMALL_SQL').first('payload');
          const bigVk = await env.CACHE.get('big');
          const smallVk = await env.CACHE.get('small');
          const bigObj = await env.BUCKET.get('large.bin');
          const bigObjBytes = new Uint8Array(await bigObj.arrayBuffer());
          const smallObj = await env.BUCKET.get('small.bin');
          const smallObjText = await smallObj.text();
          const listRes = await env.BUCKET.list({ limit: 64 });
          const bigFetch = await fetch('https://upstream.test/large');
          const bigFetchText = await bigFetch.text();
          const exactFetch = await fetch('https://upstream.test/threshold-exact');
          const exactFetchText = await exactFetch.text();
          const overFetch = await fetch('https://upstream.test/threshold-over');
          const overFetchText = await overFetch.text();
          const smallFetch = await fetch('https://upstream.test/small');
          const smallFetchText = await smallFetch.text();
          return Response.json({
            bigSqlLen: bigSql.length,
            bigSqlHead: bigSql.slice(0, 4),
            boundarySqlLen: boundarySql.length,
            smallSql,
            bigVkLen: bigVk.length,
            bigVkHead: bigVk.slice(0, 4),
            smallVk,
            bigObjLen: bigObjBytes.byteLength,
            bigObjByte0: bigObjBytes[0],
            smallObjText,
            listLen: listRes.objects.length,
            bigFetchLen: bigFetchText.length,
            exactFetchLen: exactFetchText.length,
            exactFetchByte0: exactFetchText.slice(0, 1),
            overFetchLen: overFetchText.length,
            overFetchByte0: overFetchText.slice(0, 1),
            smallFetchText,
          });
        }
      };
    "#;
        let tenant = TenantId::new(91).expect("tenant");
        let bundle = build_bundle(tenant, source);
        let req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let res = engine.call_fetch(&bundle, req, &host).await.expect("fetch");
        assert_eq!(res.status, 200);
        let body = from_utf8(&res.body).expect("utf8");
        assert!(body.contains("\"bigSqlLen\":49152"), "body={body}");
        assert!(body.contains("\"bigSqlHead\":\"SSSS\""), "body={body}");
        assert!(body.contains("\"boundarySqlLen\":4096"), "body={body}");
        assert!(body.contains("\"smallSql\":\"ok\""), "body={body}");
        assert!(body.contains("\"bigVkLen\":36864"), "body={body}");
        assert!(body.contains("\"bigVkHead\":\"VVVV\""), "body={body}");
        assert!(body.contains("\"smallVk\":\"vk\""), "body={body}");
        assert!(body.contains("\"bigObjLen\":32768"), "body={body}");
        assert!(body.contains("\"bigObjByte0\":90"), "body={body}");
        assert!(body.contains("\"smallObjText\":\"tiny\""), "body={body}");
        assert!(body.contains("\"listLen\":64"), "body={body}");
        assert!(body.contains("\"bigFetchLen\":40960"), "body={body}");
        assert!(body.contains("\"exactFetchLen\":4096"), "body={body}");
        assert!(body.contains("\"exactFetchByte0\":\"E\""), "body={body}");
        assert!(body.contains("\"overFetchLen\":4097"), "body={body}");
        assert!(body.contains("\"overFetchByte0\":\"T\""), "body={body}");
        assert!(
            body.contains("\"smallFetchText\":\"small-fetch\""),
            "body={body}"
        );
        assert_eq!(host.fetch_calls.get(), 4);
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}

#[test]
fn zerocopy_cancelled_and_timed_out_large_calls_stay_clean() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = ZeroCopyHost::new();
        let mut engine =
            WorkerdEngine::new_with_valkey(&host, 32 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch(req, env) {
          const url = new URL(req.url);
          if (url.pathname === '/park') {
            const payload = await env.DB.prepare('PARK').first('payload');
            return new Response(payload);
          }
          const bigSql = await env.DB.prepare('LARGE_SQL').first('payload');
          return new Response(String(bigSql.length));
        }
      };
    "#;
        let tenant = TenantId::new(92).expect("tenant");
        let bundle = build_bundle(tenant, source);
        engine.preload(&bundle).expect("preload");

        let park_req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/park"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let wait_parked = poll_fn(|cx| {
            let mut st = host.park.borrow_mut();
            if st.parked {
                Poll::Ready(())
            } else {
                st.park_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        });
        let raced = hio::select(engine.call_fetch(&bundle, park_req, &host), wait_parked).await;
        assert!(matches!(raced, Either::Right(())));
        assert_eq!(engine.active_host_op_cnt(), 0);

        {
            let mut st = host.park.borrow_mut();
            st.parked = false;
            st.released = false;
        }
        let timeout_req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/park"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let timed = timeout(
            Duration::from_millis(60),
            engine.call_fetch(&bundle, timeout_req, &host),
        )
        .await;
        assert!(timed.is_err());
        assert_eq!(engine.active_host_op_cnt(), 0);

        let follow_req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/ok"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let res = engine
            .call_fetch(&bundle, follow_req, &host)
            .await
            .expect("follow-up large query");
        assert_eq!(res.status, 200);
        assert_eq!(res.body, b"49152");
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}

#[test]
fn zerocopy_empty_payload_roundtrip() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = ZeroCopyHost::new();
        let mut engine =
            WorkerdEngine::new_with_valkey(&host, 32 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch(req, env) {
          const url = new URL(req.url);
          if (url.pathname === '/empty-res') {
            return new Response(new Uint8Array(0), { status: 204 });
          }
          const emptySqlText = await env.DB.prepare('EMPTY_SQL').first('payload');
          const emptySqlBytes = await env.DB.prepare('EMPTY_BYTEA').first('payload');
          const emptyVk = await env.CACHE.get('empty');
          const emptyObj = await env.BUCKET.get('empty.bin');
          const emptyObjBuf = await emptyObj.arrayBuffer();
          const emptyFetch = await fetch('https://upstream.test/empty');
          const emptyFetchBuf = await emptyFetch.arrayBuffer();
          return Response.json({
            sqlTextLen: emptySqlText.length,
            sqlByteaLen: emptySqlBytes.byteLength,
            vkLen: emptyVk.length,
            objLen: emptyObjBuf.byteLength,
            fetchLen: emptyFetchBuf.byteLength,
          });
        }
      };
    "#;
        let tenant = TenantId::new(93).expect("tenant");
        let bundle = build_bundle(tenant, source);
        let req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let res = engine.call_fetch(&bundle, req, &host).await.expect("fetch");
        assert_eq!(res.status, 200);
        let body = from_utf8(&res.body).expect("utf8");
        assert_eq!(
            body,
            "{\"sqlTextLen\":0,\"sqlByteaLen\":0,\"vkLen\":0,\"objLen\":0,\"fetchLen\":0}"
        );

        let empty_req = WorkerReq {
            method: WorkerMethod::Get,
            url: Box::from("https://worker.test/empty-res"),
            header_li: Vec::new(),
            body: Vec::new(),
        };
        let empty_res = engine
            .call_fetch(&bundle, empty_req, &host)
            .await
            .expect("empty response");
        assert_eq!(empty_res.status, 204);
        assert!(empty_res.body.is_empty());
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}
