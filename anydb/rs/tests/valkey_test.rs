use std::cell::Cell;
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
use ihash::HashMap;
use ihash::HashMapExt;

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

struct MockValkeyHost {
    kv: Rc<RefCell<HashMap<String, Vec<u8>>>>,
    hashes: Rc<RefCell<HashMap<String, Vec<u8>>>>,
    exec_calls: Cell<usize>,
    pipeline_calls: Cell<usize>,
}

impl MockValkeyHost {
    fn new() -> Self {
        Self {
            kv: Rc::new(RefCell::new(HashMap::new())),
            hashes: Rc::new(RefCell::new(HashMap::new())),
            exec_calls: Cell::new(0),
            pipeline_calls: Cell::new(0),
        }
    }

    fn run_one(&self, binding: &str, cmd: &ValkeyCmd) -> ValkeyValue {
        let Some(verb_bytes) = cmd.arg_li.first() else {
            return ValkeyValue::Error(b"ERR empty cmd".to_vec());
        };
        let verb = String::from_utf8_lossy(verb_bytes).to_ascii_uppercase();
        let arg = |idx: usize| -> String {
            cmd.arg_li
                .get(idx)
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default()
        };
        match verb.as_str() {
            "SET" => {
                let k = format!("{binding}:{}", arg(1));
                if k.contains("err:") {
                    return ValkeyValue::Error(b"ERR forbidden key".to_vec());
                }
                let v = cmd.arg_li.get(2).cloned().unwrap_or_default();
                self.kv.borrow_mut().insert(k, v);
                ValkeyValue::Simple(b"OK".to_vec())
            }
            "GET" => {
                let k = format!("{binding}:{}", arg(1));
                match self.kv.borrow().get(&k) {
                    Some(v) => ValkeyValue::Bulk(v.clone()),
                    None => ValkeyValue::Null,
                }
            }
            "INCR" => {
                let k = format!("{binding}:{}", arg(1));
                let mut map = self.kv.borrow_mut();
                let cur = map
                    .get(&k)
                    .and_then(|raw| from_utf8(raw).ok()?.parse::<i64>().ok())
                    .unwrap_or(0);
                let next = cur + 1;
                map.insert(k, next.to_string().into_bytes());
                ValkeyValue::Integer(next)
            }
            "DEL" => {
                let mut map = self.kv.borrow_mut();
                let mut deleted = 0_i64;
                for raw_key in cmd.arg_li.iter().skip(1) {
                    let k = format!("{binding}:{}", String::from_utf8_lossy(raw_key));
                    if map.remove(&k).is_some() {
                        deleted += 1;
                    }
                }
                ValkeyValue::Integer(deleted)
            }
            "MGET" => {
                let map = self.kv.borrow();
                let items = cmd
                    .arg_li
                    .iter()
                    .skip(1)
                    .map(|raw_key| {
                        let k = format!("{binding}:{}", String::from_utf8_lossy(raw_key));
                        match map.get(&k) {
                            Some(v) => ValkeyValue::Bulk(v.clone()),
                            None => ValkeyValue::Null,
                        }
                    })
                    .collect();
                ValkeyValue::Array(items)
            }
            "HSET" => {
                let k = format!("{binding}:{}::{}", arg(1), arg(2));
                let v = cmd.arg_li.get(3).cloned().unwrap_or_default();
                let inserted = i64::from(self.hashes.borrow_mut().insert(k, v).is_none());
                ValkeyValue::Integer(inserted)
            }
            "HGET" => {
                let k = format!("{binding}:{}::{}", arg(1), arg(2));
                match self.hashes.borrow().get(&k) {
                    Some(v) => ValkeyValue::Bulk(v.clone()),
                    None => ValkeyValue::Null,
                }
            }
            "EVAL" => ValkeyValue::Array(vec![
                ValkeyValue::Bulk(arg(3).into_bytes()),
                ValkeyValue::Bulk(arg(4).into_bytes()),
            ]),
            "ECHO" => ValkeyValue::Bulk(cmd.arg_li.get(1).cloned().unwrap_or_default()),
            other => ValkeyValue::Error(format!("ERR unknown cmd {other}").into_bytes()),
        }
    }
}

struct MockObj;

impl ObjHost for MockObj {
    async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
        let obj_key = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
        Ok(Some(ObjMeta::new(
            obj_key,
            2,
            1,
            Checksum::crc32c(b"r2"),
            Epoch::new(1),
            1,
        )))
    }

    async fn get(&self, key: &str, _: ObjGetOpt) -> WorkerResult<ObjGetRes> {
        let obj_key = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
        Ok(ObjGetRes::Body(ObjBody {
            meta: ObjMeta::new(obj_key, 2, 1, Checksum::crc32c(b"r2"), Epoch::new(1), 1),
            range: None,
            data: b"r2".to_vec(),
        }))
    }

    async fn put(&self, _: &str, _: &[u8], _: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
        Ok(None)
    }

    async fn delete_batch(&self, _: &[&str]) -> WorkerResult<usize> {
        Ok(0)
    }

    async fn list(&self, _: ObjListOpt) -> WorkerResult<ObjListRes> {
        Ok(ObjListRes {
            object_li: Vec::new(),
            delimited_prefix_li: Vec::new(),
            truncated: false,
            cursor: None,
        })
    }
}

struct MockTx;

impl SqlTx for MockTx {
    async fn query_all(&mut self, _: &SqlStmt) -> WorkerResult<SqlRes> {
        Ok(SqlRes::default())
    }

    async fn exec(&mut self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
        Ok(SqlMeta::default())
    }

    async fn commit(self) -> WorkerResult<()> {
        Ok(())
    }

    async fn rollback(self) -> WorkerResult<()> {
        Ok(())
    }
}

struct MockSql;

impl SqlHost for MockSql {
    type Tx = MockTx;

    async fn query_all(&self, _: &SqlStmt) -> WorkerResult<SqlRes> {
        Ok(SqlRes {
            col_li: vec![Box::from("n")],
            row_li: vec![vec![OwnedDatum::Int8(7)]],
            meta: SqlMeta {
                changes: 0,
                last_row_id: None,
                duration_us: 1,
            },
        })
    }

    async fn exec(&self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
        Ok(SqlMeta::default())
    }

    async fn batch(&self, _: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
        Ok(Vec::new())
    }

    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
        Ok(MockTx)
    }
}

impl FetchHost for MockValkeyHost {
    async fn fetch(&self, _: WorkerReq, _: Duration, _: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("fetch blocked")))
    }
}

impl SocketHost for MockValkeyHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _: &str, _: u16, _: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("socket blocked")))
    }

    async fn connect_tls(&self, _: &str, _: u16, _: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("socket blocked")))
    }
}

impl WorkerHost for MockValkeyHost {
    type Obj<'a> = MockObj;
    type Sql<'a> = MockSql;

    fn obj_binding(&self, _: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(MockObj)
    }

    fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(MockSql)
    }
}

impl ValkeyHost for MockValkeyHost {
    async fn valkey_exec(&self, binding: &str, cmd: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
        self.exec_calls.set(self.exec_calls.get() + 1);
        Ok(self.run_one(binding, cmd))
    }

    async fn valkey_pipeline(
        &self,
        binding: &str,
        cmd_li: &[ValkeyCmd],
    ) -> WorkerResult<Vec<ValkeyValue>> {
        self.pipeline_calls.set(self.pipeline_calls.get() + 1);
        Ok(cmd_li.iter().map(|c| self.run_one(binding, c)).collect())
    }
}

#[test]
fn native_env_valkey_commands_pipeline_and_multibinding_channel_table() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = MockValkeyHost::new();
        let mut engine =
            WorkerdEngine::new_with_valkey(&host, 16 * 1024 * 1024, 8).expect("engine");
        let source = br#"
      export default {
        async fetch(_request, env) {
          await env.CACHE.set('k1', 'v1');
          const v1 = await env.CACHE.get('k1');
          const c1 = await env.CACHE.incr('cnt');
          await env.CACHE.hset('h', 'f', 'fv');
          const hf = await env.CACHE.hget('h', 'f');
          const mg = await env.CACHE.mget('k1', 'missing');
          const ev = await env.CACHE.eval('return {KEYS[1], ARGV[1]}', ['ek'], ['ea']);
          const ec = await env.CACHE.cmd('ECHO', 'hi');
          const delCnt = await env.CACHE.del('k1');
          const afterDel = await env.CACHE.get('k1');
          const pipeRes = await env.CACHE.pipeline()
            .set('p', 'pv')
            .incr('pc')
            .get('p')
            .set('err:boom', 'x')
            .exec();
          const sqlRow = await env.DB.prepare('select 7 as n').first();
          const r2Obj = await env.BUCKET.get('x.txt');
          const r2Text = await r2Obj.text();
          return Response.json({
            v1,
            c1,
            hf,
            mg,
            ev,
            ec,
            delCnt,
            afterDel,
            pipeOk: pipeRes[0],
            pipeIncr: pipeRes[1],
            pipeGet: pipeRes[2],
            pipeErr: pipeRes[3] ? pipeRes[3].message : null,
            sqlN: sqlRow.n,
            r2Text,
          });
        }
      };
    "#;
        let tenant = TenantId::new(17).expect("tenant");
        let bundle = WorkerBundle {
            path: FnPath::parse_single(tenant, "ops/valkey", Some("v1")).expect("path"),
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
                prefix: Box::from("b"),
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
                prefix: Box::from("app:"),
                read_only: false,
                allow_script: true,
            }],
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
        let body = from_utf8(&res.body).expect("utf8 json");
        assert!(body.contains("\"v1\":\"v1\""), "body={body}");
        assert!(body.contains("\"c1\":1"), "body={body}");
        assert!(body.contains("\"hf\":\"fv\""), "body={body}");
        assert!(body.contains("\"mg\":[\"v1\",null]"), "body={body}");
        assert!(body.contains("\"ev\":[\"ek\",\"ea\"]"), "body={body}");
        assert!(body.contains("\"ec\":\"hi\""), "body={body}");
        assert!(body.contains("\"delCnt\":1"), "body={body}");
        assert!(body.contains("\"afterDel\":null"), "body={body}");
        assert!(body.contains("\"pipeOk\":\"OK\""), "body={body}");
        assert!(body.contains("\"pipeIncr\":1"), "body={body}");
        assert!(body.contains("\"pipeGet\":\"pv\""), "body={body}");
        assert!(
            body.contains("\"pipeErr\":\"ERR forbidden key\""),
            "body={body}"
        );
        assert!(body.contains("\"sqlN\":7"), "body={body}");
        assert!(body.contains("\"r2Text\":\"r2\""), "body={body}");
        // Single pipeline() invocation must cross the C++/Rust FFI boundary exactly once.
        assert_eq!(host.pipeline_calls.get(), 1);
        assert!(host.exec_calls.get() >= 10);
    }));
}
