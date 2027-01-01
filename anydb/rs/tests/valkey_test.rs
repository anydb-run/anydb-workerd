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

type ZsetEntry = (f64, Vec<u8>);
type ZsetMap = HashMap<String, Vec<ZsetEntry>>;

#[derive(Default)]
struct MockValkeyHost {
    kv: Rc<RefCell<HashMap<String, Vec<u8>>>>,
    hashes: Rc<RefCell<HashMap<String, Vec<u8>>>>,
    lists: Rc<RefCell<HashMap<String, Vec<Vec<u8>>>>>,
    zsets: Rc<RefCell<ZsetMap>>,
    ttls: Rc<RefCell<HashMap<String, i64>>>,
    exec_calls: Cell<usize>,
    pipeline_calls: Cell<usize>,
}

fn range_slice<'a, T>(items: &'a [T], a: &str, b: &str) -> Result<&'a [T], ValkeyValue> {
    let err = |m: &[u8]| ValkeyValue::Error(m.to_vec());
    let start = a
        .parse::<isize>()
        .map_err(|_| err(b"ERR invalid start index"))?;
    let stop = b
        .parse::<isize>()
        .map_err(|_| err(b"ERR invalid stop index"))?;
    if items.is_empty() {
        return Ok(&[]);
    }
    let total = items.len() as isize;
    let s = if start < 0 {
        (total + start).max(0)
    } else {
        start
    };
    let e = if stop < 0 {
        total + stop
    } else {
        stop.min(total - 1)
    };
    Ok(if s > e || s >= total || e < 0 {
        &[]
    } else {
        &items[s as usize..=e as usize]
    })
}

impl MockValkeyHost {
    fn key_exists(&self, full_key: &str) -> bool {
        self.kv.borrow().contains_key(full_key)
            || self.lists.borrow().contains_key(full_key)
            || self.zsets.borrow().contains_key(full_key)
            || self
                .hashes
                .borrow()
                .keys()
                .any(|k| k.starts_with(&format!("{full_key}::")))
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
                self.kv
                    .borrow_mut()
                    .insert(k, cmd.arg_li.get(2).cloned().unwrap_or_default());
                ValkeyValue::Simple(b"OK".to_vec())
            }
            "GET" => match self.kv.borrow().get(&format!("{binding}:{}", arg(1))) {
                Some(v) => ValkeyValue::Bulk(v.clone()),
                None => ValkeyValue::Null,
            },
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
                let deleted = cmd
                    .arg_li
                    .iter()
                    .skip(1)
                    .filter(|raw_key| {
                        let k = format!("{binding}:{}", String::from_utf8_lossy(raw_key));
                        let mut hit = self.kv.borrow_mut().remove(&k).is_some()
                            | self.lists.borrow_mut().remove(&k).is_some()
                            | self.zsets.borrow_mut().remove(&k).is_some();
                        self.ttls.borrow_mut().remove(&k);
                        let prefix = format!("{k}::");
                        let mut hashes = self.hashes.borrow_mut();
                        let hkeys: Vec<String> = hashes
                            .keys()
                            .filter(|hk| hk.starts_with(&prefix))
                            .cloned()
                            .collect();
                        for hk in hkeys {
                            hashes.remove(&hk);
                            hit = true;
                        }
                        hit
                    })
                    .count();
                ValkeyValue::Integer(deleted as i64)
            }
            "MGET" => {
                let map = self.kv.borrow();
                let items = cmd
                    .arg_li
                    .iter()
                    .skip(1)
                    .map(|raw_key| {
                        let k = format!("{binding}:{}", String::from_utf8_lossy(raw_key));
                        map.get(&k)
                            .map_or(ValkeyValue::Null, |v| ValkeyValue::Bulk(v.clone()))
                    })
                    .collect();
                ValkeyValue::Array(items)
            }
            "HSET" => {
                let k = format!("{binding}:{}::{}", arg(1), arg(2));
                let v = cmd.arg_li.get(3).cloned().unwrap_or_default();
                ValkeyValue::Integer(i64::from(self.hashes.borrow_mut().insert(k, v).is_none()))
            }
            "HGET" => match self
                .hashes
                .borrow()
                .get(&format!("{binding}:{}::{}", arg(1), arg(2)))
            {
                Some(v) => ValkeyValue::Bulk(v.clone()),
                None => ValkeyValue::Null,
            },
            "LPUSH" | "RPUSH" => {
                let k = format!("{binding}:{}", arg(1));
                let mut map = self.lists.borrow_mut();
                let list = map.entry(k).or_default();
                for val in cmd.arg_li.iter().skip(2) {
                    if verb == "LPUSH" {
                        list.insert(0, val.clone());
                    } else {
                        list.push(val.clone());
                    }
                }
                ValkeyValue::Integer(list.len() as i64)
            }
            "LRANGE" => {
                let map = self.lists.borrow();
                let items = map
                    .get(&format!("{binding}:{}", arg(1)))
                    .map_or(&[][..], Vec::as_slice);
                match range_slice(items, &arg(2), &arg(3)) {
                    Ok(slice) => {
                        ValkeyValue::Array(slice.iter().cloned().map(ValkeyValue::Bulk).collect())
                    }
                    Err(err) => err,
                }
            }
            "ZADD" => {
                let mut map = self.zsets.borrow_mut();
                let zset = map.entry(format!("{binding}:{}", arg(1))).or_default();
                let mut added = 0_i64;
                for [raw_score, member] in cmd.arg_li.get(2..).unwrap_or(&[]).as_chunks::<2>().0 {
                    let Ok(score) = String::from_utf8_lossy(raw_score).parse::<f64>() else {
                        return ValkeyValue::Error(b"ERR value is not a valid float".to_vec());
                    };
                    if let Some(entry) = zset.iter_mut().find(|(_, m)| m == member) {
                        entry.0 = score;
                    } else {
                        zset.push((score, member.clone()));
                        added += 1;
                    }
                }
                zset.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                ValkeyValue::Integer(added)
            }
            "ZRANGE" => {
                let with_scores = cmd
                    .arg_li
                    .get(4)
                    .is_some_and(|b| b.eq_ignore_ascii_case(b"WITHSCORES"));
                let map = self.zsets.borrow();
                let items = map
                    .get(&format!("{binding}:{}", arg(1)))
                    .map_or(&[][..], Vec::as_slice);
                match range_slice(items, &arg(2), &arg(3)) {
                    Ok(slice) => {
                        let mut out = Vec::new();
                        for (score, member) in slice {
                            out.push(ValkeyValue::Bulk(member.clone()));
                            if with_scores {
                                out.push(ValkeyValue::Bulk(score.to_string().into_bytes()));
                            }
                        }
                        ValkeyValue::Array(out)
                    }
                    Err(err) => err,
                }
            }
            "EXPIRE" => {
                let Ok(secs) = arg(2).parse::<i64>() else {
                    return ValkeyValue::Error(b"ERR invalid expire time".to_vec());
                };
                let k = format!("{binding}:{}", arg(1));
                if self.key_exists(&k) {
                    self.ttls.borrow_mut().insert(k, secs);
                    ValkeyValue::Integer(1)
                } else {
                    ValkeyValue::Integer(0)
                }
            }
            "TTL" => {
                let k = format!("{binding}:{}", arg(1));
                if let Some(&secs) = self.ttls.borrow().get(&k) {
                    ValkeyValue::Integer(secs)
                } else {
                    ValkeyValue::Integer(if self.key_exists(&k) { -1 } else { -2 })
                }
            }
            "EXISTS" => ValkeyValue::Integer(
                cmd.arg_li
                    .iter()
                    .skip(1)
                    .filter(|raw| {
                        self.key_exists(&format!("{binding}:{}", String::from_utf8_lossy(raw)))
                    })
                    .count() as i64,
            ),
            "PING" => cmd.arg_li.get(1).map_or_else(
                || ValkeyValue::Simple(b"PONG".to_vec()),
                |m| ValkeyValue::Bulk(m.clone()),
            ),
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
        let k = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
        Ok(Some(ObjMeta::new(
            k,
            2,
            1,
            Checksum::crc32c(b"r2"),
            Epoch::new(1),
            1,
        )))
    }

    async fn get(&self, key: &str, _: ObjGetOpt) -> WorkerResult<ObjGetRes> {
        let k = ObjKey::parse(key).map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
        let meta = ObjMeta::new(k, 2, 1, Checksum::crc32c(b"r2"), Epoch::new(1), 1);
        Ok(ObjGetRes::Body(ObjBody {
            meta,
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

macro_rules! impl_base_host {
    ($ty:ty) => {
        impl FetchHost for $ty {
            async fn fetch(&self, _: WorkerReq, _: Duration, _: usize) -> WorkerResult<WorkerRes> {
                Err(WorkerErr::EgressDenied(Box::from("fetch blocked")))
            }
        }

        impl SocketHost for $ty {
            type Stream = DisabledStream;

            async fn connect_tcp(
                &self,
                _: &str,
                _: u16,
                _: Duration,
            ) -> WorkerResult<Self::Stream> {
                Err(WorkerErr::EgressDenied(Box::from("socket blocked")))
            }

            async fn connect_tls(
                &self,
                _: &str,
                _: u16,
                _: Duration,
            ) -> WorkerResult<Self::Stream> {
                Err(WorkerErr::EgressDenied(Box::from("socket blocked")))
            }
        }

        impl WorkerHost for $ty {
            type Obj<'a> = MockObj;
            type Sql<'a> = MockSql;

            fn obj_binding(&self, _: &str) -> WorkerResult<Self::Obj<'_>> {
                Ok(MockObj)
            }

            fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> {
                Ok(MockSql)
            }
        }
    };
}

impl_base_host!(MockValkeyHost);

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

fn make_valkey_bundle(tenant: TenantId, source: &[u8], with_db_bucket: bool) -> WorkerBundle {
    WorkerBundle {
        path: FnPath::parse_single(tenant, "ops/valkey", Some("v1")).expect("path"),
        compat_date: Box::from("2025-01-01"),
        compat_flag_li: Vec::new(),
        entry: Box::from("main.js"),
        chunk_li: vec![WorkerChunk {
            path: Box::from("main.js"),
            kind: WorkerChunkKind::Esm,
            data: source.to_vec(),
        }],
        db_binding_li: with_db_bucket
            .then(|| DbBindingSpec {
                binding: Box::from("DB"),
                tenant_id: tenant,
                db_name: Box::from("main"),
                read_only: false,
            })
            .into_iter()
            .collect(),
        bucket_binding_li: with_db_bucket
            .then(|| BucketBindingSpec {
                binding: Box::from("BUCKET"),
                tenant_id: tenant,
                prefix: Box::from("b"),
                read_only: false,
                jurisdiction: Jurisdiction::default(),
                location_hint: LocationHint::default(),
                default_consistency: ReadConsistency::default(),
            })
            .into_iter()
            .collect(),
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
    }
}

async fn run_fetch<H: WorkerHost + ValkeyHost + 'static>(host: &H, bundle: &WorkerBundle) -> String
where
    H::Stream: 'static,
{
    let mut engine = WorkerdEngine::new_with_valkey(host, 16 * 1024 * 1024, 8).expect("engine");
    engine.preload(bundle).expect("preload");
    let req = WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from("https://worker.test/"),
        header_li: Vec::new(),
        body: Vec::new(),
    };
    let res = engine.call_fetch(bundle, req, host).await.expect("fetch");
    assert_eq!(res.status, 200);
    String::from(from_utf8(&res.body).expect("utf8 json"))
}

#[test]
fn native_env_valkey_commands_pipeline_and_multibinding_channel_table() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = MockValkeyHost::default();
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
            v1, c1, hf, mg, ev, ec, delCnt, afterDel,
            pipeOk: pipeRes[0], pipeIncr: pipeRes[1], pipeGet: pipeRes[2],
            pipeErr: pipeRes[3] ? pipeRes[3].message : null,
            sqlN: sqlRow.n, r2Text,
          });
        }
      };
    "#;
        let tenant = TenantId::new(17).expect("tenant");
        let bundle = make_valkey_bundle(tenant, source, true);
        let body = run_fetch(&host, &bundle).await;
        for expected in [
            "\"v1\":\"v1\"",
            "\"c1\":1",
            "\"hf\":\"fv\"",
            "\"mg\":[\"v1\",null]",
            "\"ev\":[\"ek\",\"ea\"]",
            "\"ec\":\"hi\"",
            "\"delCnt\":1",
            "\"afterDel\":null",
            "\"pipeOk\":\"OK\"",
            "\"pipeIncr\":1",
            "\"pipeGet\":\"pv\"",
            "\"pipeErr\":\"ERR forbidden key\"",
            "\"sqlN\":7",
            "\"r2Text\":\"r2\"",
        ] {
            assert!(body.contains(expected), "missing {expected} in body={body}");
        }
        // Single pipeline() invocation must cross the C++/Rust FFI boundary exactly once.
        assert_eq!(host.pipeline_calls.get(), 1);
        assert!(host.exec_calls.get() >= 10);
    }));
}

fn encode_test_req(cmds: &[&[&[u8]]]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&(cmds.len() as u32).to_le_bytes());
    for cmd in cmds {
        buf.extend_from_slice(&(cmd.len() as u32).to_le_bytes());
        for arg in *cmd {
            buf.extend_from_slice(&(arg.len() as u32).to_le_bytes());
            buf.extend_from_slice(arg);
        }
    }
    buf
}

fn write_test_reply(out: &mut Vec<u8>, val: &ValkeyValue) {
    match val {
        ValkeyValue::Null => out.push(0),
        ValkeyValue::Integer(v) => {
            out.push(3);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ValkeyValue::Simple(b) | ValkeyValue::Bulk(b) | ValkeyValue::Error(b) => {
            let tag = match val {
                ValkeyValue::Simple(_) => 5,
                ValkeyValue::Bulk(_) => 6,
                _ => 7,
            };
            out.push(tag);
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
        ValkeyValue::Array(items) => {
            out.push(8);
            out.extend_from_slice(&(items.len() as u32).to_le_bytes());
            for item in items {
                write_test_reply(out, item);
            }
        }
        _ => out.push(0),
    }
}

#[derive(Default)]
struct CustomRawValkeyHost {
    inner: MockValkeyHost,
    raw_calls: Cell<usize>,
}

impl_base_host!(CustomRawValkeyHost);

impl ValkeyHost for CustomRawValkeyHost {
    async fn valkey_exec(&self, binding: &str, cmd: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
        self.inner.valkey_exec(binding, cmd).await
    }

    async fn valkey_pipeline(
        &self,
        binding: &str,
        cmd_li: &[ValkeyCmd],
    ) -> WorkerResult<Vec<ValkeyValue>> {
        self.inner.valkey_pipeline(binding, cmd_li).await
    }

    async fn valkey_exec_raw_into(
        &self,
        binding: &str,
        req_frame: &[u8],
        out: &mut Vec<u8>,
    ) -> WorkerResult<()> {
        self.raw_calls.set(self.raw_calls.get() + 1);
        let read_u32 = |pos: &mut usize| -> WorkerResult<usize> {
            let s = req_frame
                .get(*pos..*pos + 4)
                .ok_or_else(|| WorkerErr::Db(Box::from("truncated frame")))?;
            *pos += 4;
            Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]) as usize)
        };
        let mut pos = 0;
        let cmd_cnt = read_u32(&mut pos)?;
        out.clear();
        out.extend_from_slice(&(cmd_cnt as u32).to_le_bytes());
        for _ in 0..cmd_cnt {
            let argc = read_u32(&mut pos)?;
            let mut arg_li = Vec::with_capacity(argc);
            for _ in 0..argc {
                let len = read_u32(&mut pos)?;
                let end = pos.saturating_add(len);
                let arg = req_frame
                    .get(pos..end)
                    .ok_or_else(|| WorkerErr::Db(Box::from("truncated arg")))?;
                pos = end;
                arg_li.push(arg.to_vec());
            }
            let reply = self.inner.run_one(binding, &ValkeyCmd::new(arg_li));
            write_test_reply(out, &reply);
        }
        Ok(())
    }
}

const PIPELINE_SHORTCUTS_JS: &[u8] = br#"
  export default {
    async fetch(_request, env) {
      const emptyA = await env.CACHE.pipeline([]);
      const emptyB = await env.CACHE.pipeline().exec();
      const pipe = await env.CACHE.pipeline()
        .set('ek', 'ev').rpush('list', 'a', 'b').lrange('list', 0, -1)
        .zadd('zs', 2, 'b', 1, 'a').zrange('zs', 0, -1).zrange('zs', 0, -1, 'WITHSCORES')
        .expire('ek', 45).ttl('ek').exists('ek', 'missing').ping().ping('pong-msg').exec();
      return Response.json({ emptyA, emptyB, pipe });
    }
  };
"#;

fn assert_shortcuts_json(body: &str) {
    assert!(body.contains("\"emptyA\":[],\"emptyB\":[]"), "body={body}");
    assert!(
        body.contains(
            "\"pipe\":[\"OK\",2,[\"a\",\"b\"],2,[\"a\",\"b\"],[\"a\",\"1\",\"b\",\"2\"],1,45,1,\"PONG\",\"pong-msg\"]"
        ),
        "body={body}"
    );
}

#[test]
fn valkey_pipeline_shortcuts_default_and_custom_raw_host() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let tenant = TenantId::new(19).expect("tenant");
        let bundle = make_valkey_bundle(tenant, PIPELINE_SHORTCUTS_JS, false);

        let host = MockValkeyHost::default();
        assert_shortcuts_json(&run_fetch(&host, &bundle).await);
        assert_eq!(host.pipeline_calls.get(), 1);
        assert_eq!(host.exec_calls.get(), 0);

        let custom = CustomRawValkeyHost::default();
        assert_shortcuts_json(&run_fetch(&custom, &bundle).await);
        assert_eq!(custom.raw_calls.get(), 1);
        assert_eq!(custom.inner.exec_calls.get(), 0);
        assert_eq!(custom.inner.pipeline_calls.get(), 0);
    }));
}

#[test]
fn valkey_exec_raw_into_default_impl_roundtrip_and_bounds() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = MockValkeyHost::default();
        let mut out = Vec::new();
        let ping = encode_test_req(&[&[b"PING"]]);
        host.valkey_exec_raw_into("CACHE", &ping, &mut out)
            .await
            .expect("single ping");
        assert_eq!(out, [1, 0, 0, 0, 5, 4, 0, 0, 0, b'P', b'O', b'N', b'G']);
        assert_eq!(host.exec_calls.get(), 1);
        assert_eq!(host.pipeline_calls.get(), 0);

        let batch = encode_test_req(&[&[b"SET", b"k", b"v"], &[b"GET", b"k"]]);
        host.valkey_exec_raw_into("CACHE", &batch, &mut out)
            .await
            .expect("batch");
        assert_eq!(
            out,
            [2, 0, 0, 0, 5, 2, 0, 0, 0, b'O', b'K', 6, 1, 0, 0, 0, b'v']
        );
        assert_eq!(host.pipeline_calls.get(), 1);

        for bad in [
            &[][..],
            &[0, 0, 0, 0],
            &[1, 0, 0, 0, 0, 0, 0, 0],
            &[
                1, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, b'P', b'I', b'N', b'G', 99,
            ],
        ] {
            assert!(
                host.valkey_exec_raw_into("CACHE", bad, &mut out)
                    .await
                    .is_err(),
                "expected invalid frame {bad:?} to fail"
            );
        }
    }));
}
