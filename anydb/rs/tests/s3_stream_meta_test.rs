use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_obj::Checksum;
use anydb_spi_obj::ObjKey;
use anydb_spi_obj::ObjMeta;
use anydb_spi_obj::PutMatch;
use anydb_spi_type::Epoch;
use anydb_spi_type::Jurisdiction;
use anydb_spi_type::LocationHint;
use anydb_spi_type::ReadConsistency;
use anydb_spi_type::TenantId;
use anydb_spi_worker::BucketBindingSpec;
use anydb_spi_worker::FetchHost;
use anydb_spi_worker::FnPath;
use anydb_spi_worker::ObjBody;
use anydb_spi_worker::ObjChunkSource;
use anydb_spi_worker::ObjGetExRes;
use anydb_spi_worker::ObjGetOpt;
use anydb_spi_worker::ObjGetRes;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::ObjHttpMeta;
use anydb_spi_worker::ObjListExOpt;
use anydb_spi_worker::ObjListExRes;
use anydb_spi_worker::ObjListOpt;
use anydb_spi_worker::ObjListRes;
use anydb_spi_worker::ObjOnlyIf;
use anydb_spi_worker::ObjPutExOpt;
use anydb_spi_worker::ObjPutOpt;
use anydb_spi_worker::ObjRichMeta;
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

const INLINE_LIMIT: usize = 16 * 1024;

#[derive(Clone)]
struct StoredEntry {
    key: String,
    data: Vec<u8>,
    version: u64,
    uploaded_ms: u64,
    http_meta: ObjHttpMeta,
    custom_meta: Vec<(Box<str>, Box<str>)>,
}

type StoreVec = Rc<RefCell<Vec<StoredEntry>>>;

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

struct DisabledSqlHost;

impl SqlHost for DisabledSqlHost {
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

fn entry_meta(entry: &StoredEntry) -> WorkerResult<ObjMeta> {
    let parsed =
        ObjKey::parse(&entry.key).map_err(|err| WorkerErr::Obj(Box::from(err.to_string())))?;
    let mut etag = 14695981039346656037_u64;
    for &b in &entry.data {
        etag ^= u64::from(b);
        etag = etag.wrapping_mul(1099511628211);
    }
    etag ^= entry.version;
    Ok(ObjMeta::new(
        parsed,
        entry.data.len() as u64,
        etag,
        Checksum::crc32c(&entry.data),
        Epoch::new(1),
        entry.version,
    ))
}

fn entry_rich(entry: &StoredEntry) -> WorkerResult<ObjRichMeta> {
    Ok(ObjRichMeta {
        meta: entry_meta(entry)?,
        uploaded_ms: entry.uploaded_ms,
        http_meta: entry.http_meta.clone(),
        custom_meta: entry.custom_meta.clone(),
    })
}

fn matches_only_if(meta: &ObjMeta, uploaded_ms: u64, cond: ObjOnlyIf) -> bool {
    cond.etag_matches.is_none_or(|e| meta.etag == e)
        && cond.etag_does_not_match.is_none_or(|e| meta.etag != e)
        && cond.uploaded_before_ms.is_none_or(|t| uploaded_ms < t)
        && cond.uploaded_after_ms.is_none_or(|t| uploaded_ms > t)
}

#[derive(Clone, Default)]
struct HostCounters {
    put_ex_cnt: Rc<Cell<usize>>,
    stream_put_cnt: Rc<Cell<usize>>,
    head_ex_cnt: Rc<Cell<usize>>,
    get_ex_cnt: Rc<Cell<usize>>,
    inline_get_cnt: Rc<Cell<usize>>,
    stream_get_cnt: Rc<Cell<usize>>,
    read_chunk_cnt: Rc<Cell<usize>>,
    list_ex_cnt: Rc<Cell<usize>>,
    last_list_include: Rc<Cell<(bool, bool)>>,
}

struct RichTestObjHost {
    store: StoreVec,
    next_ver: Rc<Cell<u64>>,
    clock_ms: Rc<Cell<u64>>,
    cnt: HostCounters,
}

impl RichTestObjHost {
    fn write_entry(
        &self,
        key: &str,
        data: &[u8],
        opt: ObjPutExOpt,
    ) -> WorkerResult<Option<ObjRichMeta>> {
        let mut store = self.store.borrow_mut();
        if matches!(opt.cond.match_cond, PutMatch::IfAbsent) && store.iter().any(|e| e.key == key) {
            return Ok(None);
        }
        if let Some(oi) = opt.only_if {
            let ok = match store.iter().find(|e| e.key == key) {
                Some(existing) => {
                    let meta = entry_meta(existing)?;
                    matches_only_if(&meta, existing.uploaded_ms, oi)
                }
                None => {
                    oi.etag_matches.is_none()
                        && oi.uploaded_before_ms.is_none()
                        && oi.uploaded_after_ms.is_none()
                }
            };
            if !ok {
                return Ok(None);
            }
        }
        let ver = self.next_ver.get();
        self.next_ver.set(ver + 1);
        let entry = StoredEntry {
            key: key.to_string(),
            data: data.to_vec(),
            version: ver,
            uploaded_ms: self.clock_ms.get(),
            http_meta: opt.http_meta,
            custom_meta: opt.custom_meta,
        };
        let rich = entry_rich(&entry)?;
        if let Some(slot) = store.iter_mut().find(|e| e.key == key) {
            *slot = entry;
        } else {
            store.push(entry);
        }
        Ok(Some(rich))
    }
}

impl ObjHost for RichTestObjHost {
    async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
        let store = self.store.borrow();
        match store.iter().find(|e| e.key == key) {
            Some(entry) => Ok(Some(entry_meta(entry)?)),
            None => Ok(None),
        }
    }

    async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
        let store = self.store.borrow();
        let Some(entry) = store.iter().find(|e| e.key == key) else {
            return Ok(ObjGetRes::NotFound);
        };
        let meta = entry_meta(entry)?;
        if let Some(cond) = opt.only_if
            && !matches_only_if(&meta, entry.uploaded_ms, cond)
        {
            return Ok(ObjGetRes::PreconditionFailed(meta));
        }
        let data = match opt.range {
            Some(r) => {
                let (s, e) = r
                    .resolve(entry.data.len() as u64)
                    .map_err(|err| WorkerErr::Obj(Box::from(err.to_string())))?;
                entry.data[s as usize..e as usize].to_vec()
            }
            None => entry.data.clone(),
        };
        Ok(ObjGetRes::Body(ObjBody {
            meta,
            range: opt.range,
            data,
        }))
    }

    async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
        let ex = ObjPutExOpt {
            cond: opt.cond,
            http_meta: ObjHttpMeta {
                content_type: opt.content_type,
                ..ObjHttpMeta::default()
            },
            custom_meta: opt.custom_meta,
            only_if: None,
        };
        Ok(self.put_ex(key, data, ex).await?.map(|r| r.meta))
    }

    async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
        let mut store = self.store.borrow_mut();
        let before = store.len();
        store.retain(|e| !key_li.contains(&e.key.as_str()));
        Ok(before - store.len())
    }

    async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
        let res = self
            .list_ex(ObjListExOpt {
                base: opt,
                include_http_meta: false,
                include_custom_meta: false,
            })
            .await?;
        Ok(ObjListRes {
            object_li: res.object_li.into_iter().map(|r| r.meta).collect(),
            delimited_prefix_li: res.delimited_prefix_li,
            truncated: res.truncated,
            cursor: res.cursor,
        })
    }

    async fn head_ex(&self, key: &str) -> WorkerResult<Option<ObjRichMeta>> {
        self.cnt.head_ex_cnt.set(self.cnt.head_ex_cnt.get() + 1);
        let store = self.store.borrow();
        match store.iter().find(|e| e.key == key) {
            Some(entry) => Ok(Some(entry_rich(entry)?)),
            None => Ok(None),
        }
    }

    async fn get_ex(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetExRes> {
        self.cnt.get_ex_cnt.set(self.cnt.get_ex_cnt.get() + 1);
        let store = self.store.borrow();
        let Some(entry) = store.iter().find(|e| e.key == key) else {
            return Ok(ObjGetExRes::NotFound);
        };
        let rich = entry_rich(entry)?;
        if let Some(cond) = opt.only_if
            && !matches_only_if(&rich.meta, entry.uploaded_ms, cond)
        {
            return Ok(ObjGetExRes::PreconditionFailed(rich));
        }
        let total_len = rich.meta.size_byte;
        let (off, slice_len) = match opt.range {
            Some(r) => {
                let (s, e) = r
                    .resolve(total_len)
                    .map_err(|err| WorkerErr::Obj(Box::from(err.to_string())))?;
                (s, e - s)
            }
            None => (0, total_len),
        };
        if slice_len <= INLINE_LIMIT as u64 {
            self.cnt
                .inline_get_cnt
                .set(self.cnt.inline_get_cnt.get() + 1);
            let data = entry.data[off as usize..(off + slice_len) as usize].to_vec();
            return Ok(ObjGetExRes::Inline {
                meta: rich,
                range: opt.range,
                data,
            });
        }
        self.cnt
            .stream_get_cnt
            .set(self.cnt.stream_get_cnt.get() + 1);
        Ok(ObjGetExRes::Stream {
            meta: rich,
            range: opt.range,
            total_len,
            offset: off,
            remaining: slice_len,
        })
    }

    async fn read_chunk(&self, key: &str, offset: u64, len: usize) -> WorkerResult<Vec<u8>> {
        self.cnt
            .read_chunk_cnt
            .set(self.cnt.read_chunk_cnt.get() + 1);
        let store = self.store.borrow();
        let Some(entry) = store.iter().find(|e| e.key == key) else {
            return Err(WorkerErr::Obj(Box::from("not found")));
        };
        let start = offset as usize;
        let end = start.saturating_add(len).min(entry.data.len());
        Ok(entry.data[start..end].to_vec())
    }

    async fn put_ex(
        &self,
        key: &str,
        data: &[u8],
        opt: ObjPutExOpt,
    ) -> WorkerResult<Option<ObjRichMeta>> {
        self.cnt.put_ex_cnt.set(self.cnt.put_ex_cnt.get() + 1);
        self.write_entry(key, data, opt)
    }

    async fn put_stream<S: ObjChunkSource>(
        &self,
        key: &str,
        opt: ObjPutExOpt,
        src: &mut S,
    ) -> WorkerResult<Option<ObjRichMeta>> {
        self.cnt
            .stream_put_cnt
            .set(self.cnt.stream_put_cnt.get() + 1);
        let mut buf = Vec::new();
        loop {
            let chunk = src.next_chunk().await?;
            if chunk.is_empty() {
                break;
            }
            buf.extend_from_slice(&chunk);
        }
        self.write_entry(key, &buf, opt)
    }

    async fn list_ex(&self, opt: ObjListExOpt) -> WorkerResult<ObjListExRes> {
        self.cnt.list_ex_cnt.set(self.cnt.list_ex_cnt.get() + 1);
        self.cnt
            .last_list_include
            .set((opt.include_http_meta, opt.include_custom_meta));
        let store = self.store.borrow();
        let prefix = opt.base.prefix.as_deref().unwrap_or("");
        let mut object_li = Vec::new();
        for entry in store.iter() {
            if entry.key.starts_with(prefix) && object_li.len() < opt.base.limit {
                let mut rich = entry_rich(entry)?;
                if !opt.include_http_meta {
                    rich.http_meta = ObjHttpMeta::default();
                }
                if !opt.include_custom_meta {
                    rich.custom_meta.clear();
                }
                object_li.push(rich);
            }
        }
        Ok(ObjListExRes {
            object_li,
            delimited_prefix_li: Vec::new(),
            truncated: false,
            cursor: None,
        })
    }
}

struct RichTestHost {
    store: StoreVec,
    next_ver: Rc<Cell<u64>>,
    clock_ms: Rc<Cell<u64>>,
    cnt: HostCounters,
}

impl RichTestHost {
    fn new(clock_ms: u64) -> Self {
        Self {
            store: Rc::new(RefCell::new(Vec::new())),
            next_ver: Rc::new(Cell::new(1)),
            clock_ms: Rc::new(Cell::new(clock_ms)),
            cnt: HostCounters::default(),
        }
    }
}

impl FetchHost for RichTestHost {
    async fn fetch(&self, _req: WorkerReq, _t: Duration, _m: usize) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl SocketHost for RichTestHost {
    type Stream = DisabledStream;

    async fn connect_tcp(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }

    async fn connect_tls(&self, _h: &str, _p: u16, _t: Duration) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("disabled")))
    }
}

impl WorkerHost for RichTestHost {
    type Obj<'a> = RichTestObjHost;
    type Sql<'a> = DisabledSqlHost;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(RichTestObjHost {
            store: Rc::clone(&self.store),
            next_ver: Rc::clone(&self.next_ver),
            clock_ms: Rc::clone(&self.clock_ms),
            cnt: self.cnt.clone(),
        })
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(DisabledSqlHost)
    }
}

fn make_bundle(tenant: TenantId, module: &str, source: &[u8]) -> WorkerBundle {
    WorkerBundle {
        path: FnPath::parse_single(tenant, module, Some("v1")).expect("path"),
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
    }
}

async fn run_bucket_script(host: &RichTestHost, module: &str, source: &[u8]) -> String {
    let mut engine = WorkerdEngine::new(host, 32 * 1024 * 1024, 8).expect("engine");
    let tenant = TenantId::new(9).expect("tenant");
    let bundle = make_bundle(tenant, module, source);
    engine.preload(&bundle).expect("preload");
    let req = WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from("https://worker.test/"),
        header_li: Vec::new(),
        body: Vec::new(),
    };
    let res = engine.call_fetch(&bundle, req, host).await.expect("fetch");
    assert_eq!(res.status, 200);
    String::from_utf8_lossy(&res.body).into_owned()
}

fn assert_contains_all(text: &str, expected: &[&str]) {
    for needle in expected {
        assert!(text.contains(needle), "missing `{needle}` in {text}");
    }
}

#[test]
fn s3_large_object_streaming_and_real_metadata_roundtrip() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = RichTestHost::new(1_700_000_123_456);
        let source = br#"
      export default {
        async fetch(_req, env) {
          await env.BUCKET.put('plain.txt', 'hello-plain');
          const plainHead = await env.BUCKET.head('plain.txt');
          const plainGet = await env.BUCKET.get('plain.txt');
          const plainText = await plainGet.text();

          await env.BUCKET.put('small.txt', 'tiny-payload', {
            httpMetadata: {
              contentType: 'text/plain; charset=utf-8',
              contentLanguage: 'en-US',
              contentDisposition: 'inline; filename="small.txt"',
              contentEncoding: 'identity',
              cacheControl: 'public, max-age=30',
              cacheExpiry: new Date(1700001000000),
            },
            customMetadata: { owner: 'alice', trace: 't-42' },
          });
          const smallHead = await env.BUCKET.head('small.txt');
          const listedNoInc = await env.BUCKET.list({ prefix: 'small' });
          const listed = await env.BUCKET.list({
            prefix: 'small',
            include: ['httpMetadata', 'customMetadata'],
          });

          const midSize = 20 * 1024;
          const mid = new Uint8Array(midSize);
          for (let i = 0; i < midSize; i++) mid[i] = (i * 3 + 1) & 0xff;
          await env.BUCKET.put('mid.bin', mid, {
            httpMetadata: { contentType: 'application/octet-stream', contentEncoding: 'br' },
            customMetadata: { tier: 'mid' },
          });
          const gotMid = await env.BUCKET.get('mid.bin');
          const midBytes = new Uint8Array(await gotMid.arrayBuffer());
          let midOk = midBytes.length === midSize;
          for (let i = 0; i < midSize && midOk; i++) {
            if (midBytes[i] !== ((i * 3 + 1) & 0xff)) midOk = false;
          }

          const bigSize = 1536 * 1024;
          const big = new Uint8Array(bigSize);
          for (let i = 0; i < bigSize; i++) big[i] = (i * 7) & 0xff;
          await env.BUCKET.put('big.bin', big, {
            httpMetadata: { contentType: 'application/x-bin' },
            customMetadata: { tier: 'big' },
          });
          const bigHead = await env.BUCKET.head('big.bin');
          const gotBig = await env.BUCKET.get('big.bin');
          const gotBytes = new Uint8Array(await gotBig.arrayBuffer());
          let bigOk = gotBytes.length === bigSize;
          for (let i = 0; i < bigSize && bigOk; i++) {
            if (gotBytes[i] !== ((i * 7) & 0xff)) bigOk = false;
          }

          const suf = await env.BUCKET.get('big.bin', { range: { suffix: 4 } });
          const sufBytes = new Uint8Array(await suf.arrayBuffer());
          let sufOk = sufBytes.length === 4;
          for (let i = 0; i < 4 && sufOk; i++) {
            if (sufBytes[i] !== (((bigSize - 4 + i) * 7) & 0xff)) sufOk = false;
          }

          const bigSlice = await env.BUCKET.get('big.bin', {
            range: { offset: 20480, length: 24576 },
          });
          const sliceBytes = new Uint8Array(await bigSlice.arrayBuffer());
          let sliceOk = sliceBytes.length === 24576;
          for (let i = 0; i < 24576 && sliceOk; i++) {
            if (sliceBytes[i] !== (((20480 + i) * 7) & 0xff)) sliceOk = false;
          }

          return Response.json({
            plainText,
            plainUploaded: plainHead.uploaded.getTime(),
            plainEmpty: Object.keys(plainHead.httpMetadata).length === 0
              && Object.keys(plainHead.customMetadata).length === 0,
            uploaded: smallHead.uploaded.getTime(),
            ct: smallHead.httpMetadata.contentType,
            cl: smallHead.httpMetadata.contentLanguage,
            cd: smallHead.httpMetadata.contentDisposition,
            ce: smallHead.httpMetadata.contentEncoding,
            cc: smallHead.httpMetadata.cacheControl,
            exp: smallHead.httpMetadata.cacheExpiry.getTime(),
            owner: smallHead.customMetadata.owner,
            trace: smallHead.customMetadata.trace,
            noIncUndef: listedNoInc.objects[0].httpMetadata === undefined
              && listedNoInc.objects[0].customMetadata === undefined,
            listCt: listed.objects[0].httpMetadata.contentType,
            listCd: listed.objects[0].httpMetadata.contentDisposition,
            listExp: listed.objects[0].httpMetadata.cacheExpiry.getTime(),
            listOwner: listed.objects[0].customMetadata.owner,
            midOk, midCt: gotMid.httpMetadata.contentType, midCe: gotMid.httpMetadata.contentEncoding,
            midTier: gotMid.customMetadata.tier,
            bigHeadSize: bigHead.size, bigUploaded: bigHead.uploaded.getTime(),
            bigOk, bigCt: gotBig.httpMetadata.contentType, bigTier: gotBig.customMetadata.tier,
            sufOk, sufOffset: suf.range.offset, sufLen: suf.range.length,
            sliceOk, sliceOffset: bigSlice.range.offset, sliceLen: bigSlice.range.length,
          });
        }
      };
    "#;
        let text = run_bucket_script(&host, "ops/s3_stream", source).await;
        assert_contains_all(
            &text,
            &[
                "\"plainText\":\"hello-plain\"",
                "\"plainUploaded\":1700000123456",
                "\"plainEmpty\":true",
                "\"uploaded\":1700000123456",
                "\"ct\":\"text/plain; charset=utf-8\"",
                "\"cl\":\"en-US\"",
                "\"cd\":\"inline; filename=\\\"small.txt\\\"\"",
                "\"ce\":\"identity\"",
                "\"cc\":\"public, max-age=30\"",
                "\"exp\":1700001000000",
                "\"owner\":\"alice\"",
                "\"trace\":\"t-42\"",
                "\"noIncUndef\":true",
                "\"listCt\":\"text/plain; charset=utf-8\"",
                "\"listCd\":\"inline; filename=\\\"small.txt\\\"\"",
                "\"listExp\":1700001000000",
                "\"listOwner\":\"alice\"",
                "\"midOk\":true",
                "\"midCt\":\"application/octet-stream\"",
                "\"midCe\":\"br\"",
                "\"midTier\":\"mid\"",
                "\"bigHeadSize\":1572864",
                "\"bigUploaded\":1700000123456",
                "\"bigOk\":true",
                "\"bigCt\":\"application/x-bin\"",
                "\"bigTier\":\"big\"",
                "\"sufOk\":true",
                "\"sufOffset\":1572860",
                "\"sufLen\":4",
                "\"sliceOk\":true",
                "\"sliceOffset\":20480",
                "\"sliceLen\":24576",
            ],
        );
        assert_eq!(host.cnt.put_ex_cnt.get(), 2);
        assert_eq!(host.cnt.stream_put_cnt.get(), 2);
        assert_eq!(host.cnt.inline_get_cnt.get(), 2);
        assert_eq!(host.cnt.stream_get_cnt.get(), 3);
        assert!(host.cnt.read_chunk_cnt.get() > 6);
        assert_eq!(host.cnt.list_ex_cnt.get(), 2);
        assert_eq!(host.cnt.last_list_include.get(), (true, true));
    }));
}

#[test]
fn s3_only_if_seconds_granularity_and_range_roundtrip() {
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let host = RichTestHost::new(1_700_000_123_456);
        let source = br#"
      export default {
        async fetch(_req, env) {
          await env.BUCKET.put('cond.txt', 'tiny-payload', {
            httpMetadata: {
              contentType: 'text/plain',
              contentDisposition: 'inline',
              cacheExpiry: new Date(1700002000000),
            },
            customMetadata: { owner: 'bob' },
          });
          const head = await env.BUCKET.head('cond.txt');
          const etag = head.etag;
          const putBlocked = await env.BUCKET.put('cond.txt', 'blocked', {
            onlyIf: { etagDoesNotMatch: '*' },
          });
          const ranged = await env.BUCKET.get('cond.txt', { range: { offset: 5, length: 7 } });
          const rangedOpen = await env.BUCKET.get('cond.txt', { range: { offset: 5 } });
          const rangedHdr = await env.BUCKET.get('cond.txt', {
            range: new Headers({ range: 'bytes=1-4' }),
          });
          const getCond = (onlyIf) => env.BUCKET.get('cond.txt', { onlyIf });
          const etagOk = await getCond({ etagMatches: etag, uploadedAfter: new Date(1700000000000) });
          const etagFail = await getCond({ etagDoesNotMatch: etag });
          const msBeforeFail = await getCond({ uploadedBefore: new Date(1700000123000) });
          const msAfterFail = await getCond({ uploadedAfter: new Date(1700000123456) });
          const msBeforeOk = await getCond({ uploadedBefore: new Date(1700000123457) });
          const secBeforeOk = await getCond({
            uploadedBefore: new Date(1700000123000), secondsGranularity: true,
          });
          const secBeforeFail = await getCond({
            uploadedBefore: new Date(1700000122999), secondsGranularity: true,
          });
          const secAfterOk = await getCond({
            uploadedAfter: new Date(1700000123000), secondsGranularity: true,
          });
          const secAfterFail = await getCond({
            uploadedAfter: new Date(1700000124000), secondsGranularity: true,
          });
          const hdrUnmodOk = await getCond(new Headers({
            'if-unmodified-since': new Date(1700000123000).toUTCString(),
          }));
          const hdrModFail = await getCond(new Headers({
            'if-modified-since': new Date(1700000124000).toUTCString(),
          }));
          const rangedFail = await env.BUCKET.get('cond.txt', {
            range: { offset: 0, length: 4 },
            onlyIf: { etagDoesNotMatch: etag },
          });
          const streamBuf = new Uint8Array(20 * 1024);
          streamBuf.fill(0x5a);
          await env.BUCKET.put('streamed.bin', streamBuf);
          const streamedHead = await env.BUCKET.head('streamed.bin');
          const streamedFail = await env.BUCKET.get('streamed.bin', {
            onlyIf: { etagDoesNotMatch: streamedHead.etag },
          });
          const msOk = !('body' in msBeforeFail) && !('body' in msAfterFail)
            && (await msBeforeOk.text()) === 'tiny-payload';
          const secOk = (await secBeforeOk.text()) === 'tiny-payload' && !('body' in secBeforeFail)
            && (await secAfterOk.text()) === 'tiny-payload' && !('body' in secAfterFail);
          const hdrOk = (await hdrUnmodOk.text()) === 'tiny-payload' && !('body' in hdrModFail);
          return Response.json({
            putBlockedNull: putBlocked === null,
            rangedText: await ranged.text(), rangedOff: ranged.range.offset, rangedLen: ranged.range.length,
            rangedOpenText: await rangedOpen.text(),
            rangedHdrText: await rangedHdr.text(), rangedHdrOff: rangedHdr.range.offset, rangedHdrLen: rangedHdr.range.length,
            etagOkText: await etagOk.text(),
            etagFailBody: 'body' in etagFail, etagFailOwner: etagFail.customMetadata.owner,
            etagFailUploaded: etagFail.uploaded.getTime(),
            msOk, secOk, hdrOk,
            rangedFailBody: 'body' in rangedFail, rangedFailSize: rangedFail.size,
            rangedFailCd: rangedFail.httpMetadata.contentDisposition,
            rangedFailExp: rangedFail.httpMetadata.cacheExpiry.getTime(),
            rangedFailOwner: rangedFail.customMetadata.owner,
            streamedFailBody: 'body' in streamedFail, streamedFailSize: streamedFail.size,
            streamedFailUploaded: streamedFail.uploaded.getTime(),
          });
        }
      };
    "#;
        let text = run_bucket_script(&host, "ops/s3_cond", source).await;
        assert_contains_all(&text, &[
            "\"putBlockedNull\":true",
            "\"rangedText\":\"payload\"", "\"rangedOff\":5", "\"rangedLen\":7",
            "\"rangedOpenText\":\"payload\"",
            "\"rangedHdrText\":\"iny-\"", "\"rangedHdrOff\":1", "\"rangedHdrLen\":4",
            "\"etagOkText\":\"tiny-payload\"",
            "\"etagFailBody\":false", "\"etagFailOwner\":\"bob\"", "\"etagFailUploaded\":1700000123456",
            "\"msOk\":true", "\"secOk\":true", "\"hdrOk\":true",
            "\"rangedFailBody\":false", "\"rangedFailSize\":12", "\"rangedFailCd\":\"inline\"",
            "\"rangedFailExp\":1700002000000", "\"rangedFailOwner\":\"bob\"",
            "\"streamedFailBody\":false", "\"streamedFailSize\":20480",
            "\"streamedFailUploaded\":1700000123456"
        ]);
        assert_eq!(host.cnt.put_ex_cnt.get(), 2);
        assert_eq!(host.cnt.stream_put_cnt.get(), 1);
        assert_eq!(host.cnt.read_chunk_cnt.get(), 0);
    }));
}
