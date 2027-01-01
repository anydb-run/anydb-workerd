use std::cell::RefCell;
use std::rc::Rc;
use std::str::from_utf8;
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
use anydb_spi_worker::SqlFlatSink;
use anydb_spi_worker::SqlHost;
use anydb_spi_worker::SqlMeta;
use anydb_spi_worker::SqlRes;
use anydb_spi_worker::SqlStmt;
use anydb_spi_worker::SqlStmtRef;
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

struct TypedFlatSqlHost;

impl SqlHost for TypedFlatSqlHost {
    type Tx = DisabledSqlTx;

    async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        let value = stmt.param_li.first().cloned().unwrap_or(OwnedDatum::Null);
        Ok(SqlRes {
            col_li: vec![Box::from("v")],
            row_li: vec![vec![value]],
            meta: SqlMeta {
                changes: 1,
                last_row_id: Some(7),
                duration_us: 2500,
            },
        })
    }

    async fn exec(&self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        if stmt.sql.contains("FAIL") {
            return Err(WorkerErr::Db(Box::from("forced exec failure")));
        }
        Ok(SqlMeta {
            changes: 2,
            last_row_id: Some(11),
            duration_us: 1500,
        })
    }

    async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
        let mut out = Vec::with_capacity(stmt_li.len());
        for stmt in stmt_li {
            out.push(self.query_all(stmt).await?);
        }
        Ok(out)
    }

    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
        Err(WorkerErr::Db(Box::from("disabled")))
    }

    async fn query_flat_into<S: SqlFlatSink>(
        &self,
        stmt: &SqlStmtRef<'_>,
        keep_row: bool,
        sink: &mut S,
    ) -> WorkerResult<()> {
        use anydb_spi_type::Datum;
        use anydb_spi_type::SqlType;

        if stmt.sql.contains("FAIL") {
            return Err(WorkerErr::Db(Box::from("forced query failure")));
        }
        if !keep_row {
            sink.begin_stmt(&[])?;
            return sink.end_stmt(SqlMeta {
                changes: 2,
                last_row_id: Some(11),
                duration_us: 1500,
            });
        }
        if stmt.sql == "FLAT_TYPES" {
            let cols = [
                ("b_hex", SqlType::Bytea),
                ("b_esc", SqlType::Bytea),
                ("nil", SqlType::Text),
                ("ok_t", SqlType::Bool),
                ("ok_f", SqlType::Bool),
                ("big_i", SqlType::Int8),
                ("f_ok", SqlType::Float8),
                ("f_nan", SqlType::Float8),
                ("f_inf", SqlType::Float8),
                ("f_ninf", SqlType::Float8),
            ];
            sink.begin_stmt(&cols)?;
            let cells: &[Option<&[u8]>] = &[
                Some(b"\\x007fff10"),
                Some(b"\\\\\\001\\377x"),
                None,
                Some(b"t"),
                Some(b"f"),
                Some(b"-9007199254740991"),
                Some(b"3.25"),
                Some(b"NaN"),
                Some(b"Infinity"),
                Some(b"-Infinity"),
            ];
            let mut flat_buf = Vec::new();
            let mut spans = Vec::with_capacity(cells.len());
            for cell in cells {
                if let Some(raw) = cell {
                    let off = flat_buf.len() as u32;
                    flat_buf.extend_from_slice(raw);
                    spans.push((off, raw.len() as u32));
                } else {
                    spans.push((u32::MAX, 0));
                }
            }
            let tys: Vec<SqlType> = cols.iter().map(|c| c.1).collect();
            sink.push_flat_row(&flat_buf, &spans, &tys)?;
            return sink.end_stmt(SqlMeta {
                changes: 0,
                last_row_id: None,
                duration_us: 1200,
            });
        }
        if stmt.sql == "ECHO_PARAMS" {
            let cols = [
                ("p_null", SqlType::Text),
                ("p_bool", SqlType::Bool),
                ("p_int", SqlType::Int8),
                ("p_float", SqlType::Float8),
                ("p_nan", SqlType::Float8),
                ("p_inf", SqlType::Float8),
                ("p_text", SqlType::Text),
                ("p_bytea", SqlType::Bytea),
            ];
            sink.begin_stmt(&cols)?;
            let row = [
                stmt.param_li.first().copied().unwrap_or(Datum::Null),
                stmt.param_li.get(1).copied().unwrap_or(Datum::Null),
                stmt.param_li.get(2).copied().unwrap_or(Datum::Null),
                stmt.param_li.get(3).copied().unwrap_or(Datum::Null),
                Datum::Float8(f64::NAN),
                Datum::Float8(f64::INFINITY),
                stmt.param_li.get(4).copied().unwrap_or(Datum::Null),
                stmt.param_li.get(5).copied().unwrap_or(Datum::Null),
            ];
            sink.push_datum_row(&row)?;
            return sink.end_stmt(SqlMeta {
                changes: 0,
                last_row_id: None,
                duration_us: 500,
            });
        }
        sink.begin_stmt(&[("v", SqlType::Int8)])?;
        sink.push_datum_row(&[stmt.param_li.first().copied().unwrap_or(Datum::Null)])?;
        sink.end_stmt(SqlMeta {
            changes: 1,
            last_row_id: Some(7),
            duration_us: 800,
        })
    }

    async fn batch_flat_into<S: SqlFlatSink>(
        &self,
        stmt_li: &[SqlStmtRef<'_>],
        sink: &mut S,
    ) -> WorkerResult<()> {
        for stmt in stmt_li {
            self.query_flat_into(stmt, true, sink).await?;
        }
        Ok(())
    }
}

struct FlatBindingHost;

impl FetchHost for FlatBindingHost {
    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl SocketHost for FlatBindingHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for FlatBindingHost {
    type Obj<'a> = BindingObjHost;
    type Sql<'a> = TypedFlatSqlHost;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(BindingObjHost {
            store: Rc::new(RefCell::new(Vec::new())),
        })
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(TypedFlatSqlHost)
    }
}

#[test]
fn engine_sql_typed_flat_bytea_batch_formats_and_errors() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = FlatBindingHost;
        let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch(_request, env) {
          const flat = await env.DB.prepare('FLAT_TYPES').first();
          const echoed = await env.DB.prepare('ECHO_PARAMS')
            .bind(null, true, -9007199254740991, 1.25, 'hi', new Uint8Array([0x00, 0x7f, 0xff, 0x10]))
            .all();
          const rawRows = await env.DB.prepare('FLAT_TYPES').raw({ columnNames: true });
          const firstCol = await env.DB.prepare('SELECT_ONE').bind(42).first('v');
          const runRes = await env.DB.prepare('UPDATE t').run();
          const execRes = await env.DB.exec('INSERT 1\nINSERT 2');
          const batchRes = await env.DB.batch([
            env.DB.prepare('B1').bind(10),
            env.DB.prepare('B2').bind(20),
          ]);
          let bindErr = null;
          try {
            env.DB.prepare('X').bind(Symbol('bad'));
          } catch (e) {
            bindErr = e.message;
          }
          let sqlErr = null;
          try {
            await env.DB.prepare('FAIL').all();
          } catch (e) {
            sqlErr = e.message;
          }
          let colErr = null;
          try {
            await env.DB.prepare('SELECT_ONE').bind(42).first('missing');
          } catch (e) {
            colErr = e.message;
          }
          return Response.json({
            bHexIsUint8: flat.b_hex instanceof Uint8Array,
            bHex: Array.from(flat.b_hex),
            bEsc: Array.from(flat.b_esc),
            nil: flat.nil,
            okT: flat.ok_t,
            okF: flat.ok_f,
            bigI: flat.big_i,
            fOk: flat.f_ok,
            fNan: flat.f_nan,
            fInf: flat.f_inf,
            fNinf: flat.f_ninf,
            echoedByteaIsUint8: echoed.results[0].p_bytea instanceof Uint8Array,
            echoedBytea: Array.from(echoed.results[0].p_bytea),
            echoedNull: echoed.results[0].p_null,
            echoedBool: echoed.results[0].p_bool,
            echoedInt: echoed.results[0].p_int,
            echoedFloat: echoed.results[0].p_float,
            echoedNan: echoed.results[0].p_nan,
            echoedInf: echoed.results[0].p_inf,
            echoedText: echoed.results[0].p_text,
            rawHeader0: rawRows[0][0],
            rawRowLen: rawRows.length,
            firstCol,
            runOk: runRes.success,
            runChanges: runRes.meta.changes,
            execCnt: execRes.count,
            batchVals: batchRes.map((r) => r.results[0].v),
            bindErr,
            sqlErr,
            colErr,
          });
        }
      };
    "#;
        let tenant = TenantId::new(19).expect("tenant");
        let bundle = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/sql_flat", Some("v1")).expect("path"),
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
        let body = from_utf8(&res.body).expect("utf8");
        assert!(body.contains("\"bHexIsUint8\":true"), "body={body}");
        assert!(body.contains("\"bHex\":[0,127,255,16]"), "body={body}");
        assert!(body.contains("\"bEsc\":[92,1,255,120]"), "body={body}");
        assert!(body.contains("\"nil\":null"), "body={body}");
        assert!(body.contains("\"okT\":true"), "body={body}");
        assert!(body.contains("\"okF\":false"), "body={body}");
        assert!(body.contains("\"bigI\":-9007199254740991"), "body={body}");
        assert!(body.contains("\"fOk\":3.25"), "body={body}");
        assert!(body.contains("\"fNan\":null"), "body={body}");
        assert!(body.contains("\"fInf\":null"), "body={body}");
        assert!(body.contains("\"fNinf\":null"), "body={body}");
        assert!(
            body.contains("\"echoedByteaIsUint8\":true"),
            "body={body}"
        );
        assert!(
            body.contains("\"echoedBytea\":[0,127,255,16]"),
            "body={body}"
        );
        assert!(body.contains("\"echoedNull\":null"), "body={body}");
        assert!(body.contains("\"echoedBool\":true"), "body={body}");
        assert!(body.contains("\"echoedInt\":-9007199254740991"), "body={body}");
        assert!(body.contains("\"echoedFloat\":1.25"), "body={body}");
        assert!(body.contains("\"echoedNan\":null"), "body={body}");
        assert!(body.contains("\"echoedInf\":null"), "body={body}");
        assert!(body.contains("\"echoedText\":\"hi\""), "body={body}");
        assert!(body.contains("\"rawHeader0\":\"b_hex\""), "body={body}");
        assert!(body.contains("\"rawRowLen\":2"), "body={body}");
        assert!(body.contains("\"firstCol\":42"), "body={body}");
        assert!(body.contains("\"runOk\":true"), "body={body}");
        assert!(body.contains("\"runChanges\":2"), "body={body}");
        assert!(body.contains("\"execCnt\":2"), "body={body}");
        assert!(body.contains("\"batchVals\":[10,20]"), "body={body}");
        assert!(body.contains("\"bindErr\":\"D1_TYPE_ERROR"), "body={body}");
        assert!(body.contains("\"sqlErr\":\"D1_ERROR"), "body={body}");
        assert!(
            body.contains("\"colErr\":\"D1_COLUMN_NOTFOUND"),
            "body={body}"
        );
    }));
}
