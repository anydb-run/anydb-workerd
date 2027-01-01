use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_obj::Checksum;
use anydb_spi_obj::ObjKey;
use anydb_spi_obj::ObjMeta;
use anydb_spi_type::Epoch;
use anydb_spi_type::Jurisdiction;
use anydb_spi_type::LocationHint;
use anydb_spi_type::OwnedDatum;
use anydb_spi_type::ReadConsistency;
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

type Store = Rc<RefCell<Vec<(String, Vec<u8>)>>>;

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

struct BindingSqlHost;

impl SqlHost for BindingSqlHost {
    type Tx = DisabledSqlTx;

    async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        let value = stmt.param_li.first().cloned().unwrap_or(OwnedDatum::Null);
        Ok(SqlRes {
            col_li: vec![Box::from("v")],
            row_li: vec![vec![value]],
            meta: SqlMeta {
                changes: 1,
                last_row_id: Some(1),
                duration_us: 12,
            },
        })
    }

    async fn exec(&self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        Ok(SqlMeta {
            changes: 1,
            last_row_id: Some(1),
            duration_us: 12,
        })
    }

    async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
        let mut out = Vec::new();
        for stmt in stmt_li {
            out.push(self.query_all(stmt).await?);
        }
        Ok(out)
    }

    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }
}

fn make_meta(key: &str, data: &[u8]) -> WorkerResult<ObjMeta> {
    let parsed = ObjKey::parse(key).map_err(|err| WorkerErr::Obj(Box::from(err.to_string())))?;
    Ok(ObjMeta::new(
        parsed,
        data.len() as u64,
        9,
        Checksum::crc32c(data),
        Epoch::new(1),
        1,
    ))
}

struct BindingObjHost {
    store: Store,
}

impl ObjHost for BindingObjHost {
    async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
        let store = self.store.borrow();
        match store.iter().find(|(k, _)| k == key) {
            Some((_, data)) => Ok(Some(make_meta(key, data)?)),
            None => Ok(None),
        }
    }

    async fn get(&self, key: &str, _opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
        let store = self.store.borrow();
        if let Some((_, data)) = store.iter().find(|(k, _)| k == key) {
            Ok(ObjGetRes::Body(ObjBody {
                meta: make_meta(key, data)?,
                range: None,
                data: data.clone(),
            }))
        } else {
            Ok(ObjGetRes::NotFound)
        }
    }

    async fn put(&self, key: &str, data: &[u8], _opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
        let mut store = self.store.borrow_mut();
        if let Some(slot) = store.iter_mut().find(|(k, _)| k == key) {
            slot.1 = data.to_vec();
        } else {
            store.push((key.to_string(), data.to_vec()));
        }
        Ok(Some(make_meta(key, data)?))
    }

    async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
        let mut store = self.store.borrow_mut();
        let before = store.len();
        store.retain(|(k, _)| !key_li.contains(&k.as_str()));
        Ok(before - store.len())
    }

    async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
        let store = self.store.borrow();
        let prefix = opt.prefix.as_deref().unwrap_or("");
        let mut object_li = Vec::new();
        for (key, data) in store.iter() {
            if key.starts_with(prefix) && object_li.len() < opt.limit {
                object_li.push(make_meta(key, data)?);
            }
        }
        let truncated = store.len() > object_li.len();
        Ok(ObjListRes {
            object_li,
            delimited_prefix_li: Vec::new(),
            cursor: if truncated {
                Some(Box::from("next"))
            } else {
                None
            },
            truncated,
        })
    }
}

struct BindingHost {
    store: Store,
}

impl FetchHost for BindingHost {
    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl SocketHost for BindingHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for BindingHost {
    type Obj<'a> = BindingObjHost;
    type Sql<'a> = BindingSqlHost;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(BindingObjHost {
            store: Rc::clone(&self.store),
        })
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(BindingSqlHost)
    }
}

#[test]
fn engine_sql_and_r2_bindings_work_without_http() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = BindingHost {
            store: Rc::new(RefCell::new(Vec::new())),
        };
        let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch(request, env) {
          await env.BUCKET.put('k.txt', 'hello');
          const obj = await env.BUCKET.get('k.txt');
          const body = await obj.text();
          const value = await env.DB.prepare('select $1 as v').bind(7).first('v');
          return new Response(`${body}:${value}`, { status: 200 });
        }
      };
    "#;
        let tenant = TenantId::new(9).expect("tenant");
        let bundle = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/bind", Some("v1")).expect("path"),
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
        assert_eq!(res.body, b"hello:7");
    }));
}

#[test]
fn engine_r2_list_roundtrip() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = BindingHost {
            store: Rc::new(RefCell::new(Vec::new())),
        };
        let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch(_request, env) {
          await env.BUCKET.put('a.txt', 'aa');
          await env.BUCKET.put('b.txt', 'bb');
          const page = await env.BUCKET.list({ prefix: 'a', limit: 5 });
          return new Response(`${page.objects.length}:${page.objects[0].key}:${page.objects[0].size}:${page.truncated}`);
        }
      };
    "#;
        let tenant = TenantId::new(9).expect("tenant");
        let bundle = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/list", Some("v1")).expect("path"),
            compat_date: Box::from("2025-01-01"),
            compat_flag_li: Vec::new(),
            entry: Box::from("main.js"),
            chunk_li: vec![WorkerChunk {
                path: Box::from("main.js"),
                kind: WorkerChunkKind::Esm,
                data: source.to_vec(),
            }],
            db_binding_li: Vec::new(),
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
        assert_eq!(res.body, b"1:a.txt:2:true");
    }));
}
