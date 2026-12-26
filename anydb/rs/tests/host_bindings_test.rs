use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_type::OwnedDatum;
use anydb_spi_worker::BucketBindingSpec;
use anydb_spi_worker::DbBindingSpec;
use anydb_spi_worker::FnPath;
use anydb_spi_worker::NoopSocketStream;
use anydb_spi_worker::NoopSqlTx;
use anydb_spi_worker::ObjBody;
use anydb_spi_worker::ObjCall;
use anydb_spi_worker::ObjCallRes;
use anydb_spi_worker::ObjGetRes;
use anydb_spi_worker::ObjInfo;
use anydb_spi_worker::SqlCallKind;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlRes;
use anydb_spi_worker::SqlStmt;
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
use hio::Backend;
use hio::RuntimeBuilder;

type Store = Rc<RefCell<Vec<(String, Vec<u8>)>>>;

struct BindingHost {
    store: Store,
}

impl WorkerHost for BindingHost {
    type Stream = NoopSocketStream;
    type Tx = NoopSqlTx;

    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn sql(
        &self,
        _binding: &str,
        _kind: SqlCallKind,
        stmt_li: &[SqlStmt],
    ) -> WorkerResult<Vec<SqlRes>> {
        let mut out = Vec::new();
        for stmt in stmt_li {
            let value = stmt.param_li.first().cloned().unwrap_or(OwnedDatum::Null);
            out.push(SqlRes {
                col_li: vec![Box::from("v")],
                row_li: vec![vec![value]],
                meta: SqlMeta {
                    changes: 1,
                    last_row_id: Some(1),
                    duration_us: 12,
                },
            });
        }
        Ok(out)
    }

    async fn sql_begin(&self, _binding: &str) -> WorkerResult<Self::Tx> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn obj(&self, _binding: &str, call: ObjCall) -> WorkerResult<ObjCallRes> {
        let mut store = self.store.borrow_mut();
        match call {
            ObjCall::Put { key, data, opt: _ } => {
                if let Some(slot) = store.iter_mut().find(|(k, _)| *k == key.as_ref()) {
                    slot.1 = data.clone();
                } else {
                    store.push((key.to_string(), data.clone()));
                }
                Ok(ObjCallRes::Put(Some(ObjInfo {
                    key,
                    size_byte: data.len() as u64,
                    etag: 9,
                    crc32c: 0,
                    version: 1,
                    range: None,
                })))
            }
            ObjCall::Get { key, .. } => {
                if let Some((_, data)) = store.iter().find(|(k, _)| k == key.as_ref()) {
                    Ok(ObjCallRes::Get(ObjGetRes::Body(ObjBody {
                        info: ObjInfo {
                            key,
                            size_byte: data.len() as u64,
                            etag: 9,
                            crc32c: 0,
                            version: 1,
                            range: None,
                        },
                        data: data.clone(),
                    })))
                } else {
                    Ok(ObjCallRes::Get(ObjGetRes::NotFound))
                }
            }
            ObjCall::Head { key } => {
                let found = store
                    .iter()
                    .find(|(k, _)| k == key.as_ref())
                    .map(|(_, data)| ObjInfo {
                        key,
                        size_byte: data.len() as u64,
                        etag: 9,
                        crc32c: 0,
                        version: 1,
                        range: None,
                    });
                Ok(ObjCallRes::Head(found))
            }
            ObjCall::Delete { key_li } => {
                let before = store.len();
                store.retain(|(k, _)| !key_li.iter().any(|d| d.as_ref() == k.as_str()));
                Ok(ObjCallRes::Deleted(before - store.len()))
            }
            ObjCall::List { opt } => {
                let prefix = opt.prefix.as_deref().unwrap_or("");
                let mut object_li = Vec::new();
                for (key, data) in store.iter() {
                    if key.starts_with(prefix) && object_li.len() < opt.limit {
                        object_li.push(ObjInfo {
                            key: Box::from(key.as_str()),
                            size_byte: data.len() as u64,
                            etag: 9,
                            crc32c: 0,
                            version: 1,
                            range: None,
                        });
                    }
                }
                let truncated = store.len() > object_li.len();
                Ok(ObjCallRes::List(anydb_spi_worker::ObjListRes {
                    object_li,
                    delimited_prefix_li: Vec::new(),
                    cursor: if truncated {
                        Some(Box::from("next"))
                    } else {
                        None
                    },
                    truncated,
                }))
            }
        }
    }
}

#[test]
fn engine_sql_and_r2_bindings_work_without_http() {
    let runtime = RuntimeBuilder::new()
        .backend(Backend::Epoll)
        .build()
        .expect("runtime");
    runtime.block_on(async {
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
        let bundle = WorkerBundle {
            path: FnPath::parse_single(9, "ops/bind", Some("v1")).expect("path"),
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
                tenant_id: 9,
                db_name: Box::from("main"),
                read_only: false,
            }],
            bucket_binding_li: vec![BucketBindingSpec {
                binding: Box::from("BUCKET"),
                tenant_id: 9,
                prefix: Box::from(""),
                read_only: false,
            }],
            email_binding_li: Vec::new(),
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
    });
}

#[test]
fn engine_r2_list_roundtrip() {
    let runtime = RuntimeBuilder::new()
        .backend(Backend::Epoll)
        .build()
        .expect("runtime");
    runtime.block_on(async {
    let host = BindingHost { store: Rc::new(RefCell::new(Vec::new())) };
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
    let bundle = WorkerBundle {
      path: FnPath::parse_single(9, "ops/list", Some("v1")).expect("path"),
      compat_date: Box::from("2025-01-01"),
      compat_flag_li: Vec::new(),
      entry: Box::from("main.js"),
      chunk_li: vec![WorkerChunk { path: Box::from("main.js"), kind: WorkerChunkKind::Esm, data: source.to_vec() }],
      db_binding_li: Vec::new(),
      bucket_binding_li: vec![BucketBindingSpec { binding: Box::from("BUCKET"), tenant_id: 9, prefix: Box::from(""), read_only: false }],
      email_binding_li: Vec::new(),
      env_var_li: Vec::new(),
      quota: WorkerQuota::default(),
    };
    engine.preload(&bundle).expect("preload");
    let req = WorkerReq { method: WorkerMethod::Get, url: Box::from("https://worker.test/"), header_li: Vec::new(), body: Vec::new() };
    let res = engine.call_fetch(&bundle, req, &host).await.expect("fetch");
    assert_eq!(res.status, 200);
    assert_eq!(res.body, b"1:a.txt:2:true");
  });
}
