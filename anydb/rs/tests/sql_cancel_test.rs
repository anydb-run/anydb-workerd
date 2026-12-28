//! IF257: dual-session D1 batch lock blocking, request cancellation, timeout, and unknown commit.
//!
//! Session 1 holds a write lock on row 2 while session 2 (real JS `env.DB.batch`) stages write 1 on
//! row 1 and then parks on row 2. Dropping the blocked request, letting it time out, and entering an
//! unknown commit must each leave zero residual rows, events, locks, and in-flight host operations.

use std::cell::RefCell;
use std::future::pending;
use std::future::poll_fn;
use std::mem;
use std::rc::Rc;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use anydb_spi_obj::ObjMeta;
use anydb_spi_type::EngineId;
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
use anydb_spi_worker::TriggerEvent;
use anydb_spi_worker::TriggerOutcome;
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
use ihash::HashMap;
use ihash::HashMapExt;

const TENANT_RAW: u64 = 257;
const FIRST_ROW: u64 = 1;
const LOCKED_ROW: u64 = 2;
const BATCH_URL: &str = "https://worker.test/batch";
const QUERY_URL: &str = "https://worker.test/query";
const UNKNOWN_COMMIT_MSG: &str = "transaction commit outcome is unknown (08007)";
const ROLLBACK_MSG: &str = "transaction rollback: row constraint failed";
const REQUEST_TIMEOUT: Duration = Duration::from_millis(80);

/// How the host commit phase behaves for the next session 2 batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitMode {
    /// Stage then commit both rows and both events atomically.
    Normal,
    /// Fail before commit with a definite rollback error.
    PreCommitFail,
    /// Enter commit and lose the outcome with SQLSTATE 08007.
    UnknownCommitErr,
}

/// Dual-session database state shared by the host bindings and the assertions.
struct TestDbState {
    /// Row locks keyed by row id, valued by the owning session number.
    lock_owner: HashMap<u64, u8>,
    /// Rows committed by session 2 in commit order.
    committed_rows: Vec<u64>,
    /// Change events committed by session 2 in commit order.
    committed_events: Vec<u64>,
    /// Rows staged by the in-flight session 2 batch.
    staged_rows: Vec<u64>,
    /// Events staged by the in-flight session 2 batch.
    staged_events: Vec<u64>,
    /// Completed rollbacks, including cancellation rollbacks.
    rollback_cnt: u64,
    /// Completed commits.
    commit_cnt: u64,
    /// Batches whose commit entered and lost its SQLSTATE 08007 outcome.
    unknown_commit_cnt: u64,
    /// Times the host entered the session 2 batch entry point.
    batch_attempt_cnt: u64,
    /// Host-tracked in-flight operations.
    active_op_cnt: usize,
    /// Commit behaviour of the next session 2 batch.
    commit_mode: CommitMode,
    /// Set once the session 2 batch parks on a row held by session 1.
    session2_blocked: bool,
    /// Waker of the future waiting for the blocked batch.
    observer_waker: Option<Waker>,
    /// Wakers of futures waiting for the session 1 row lock.
    lock_wakers: Vec<Waker>,
}

impl Default for TestDbState {
    fn default() -> Self {
        Self {
            lock_owner: HashMap::new(),
            committed_rows: Vec::new(),
            committed_events: Vec::new(),
            staged_rows: Vec::new(),
            staged_events: Vec::new(),
            rollback_cnt: 0,
            commit_cnt: 0,
            unknown_commit_cnt: 0,
            batch_attempt_cnt: 0,
            active_op_cnt: 0,
            commit_mode: CommitMode::Normal,
            session2_blocked: false,
            observer_waker: None,
            lock_wakers: Vec::new(),
        }
    }
}

impl TestDbState {
    /// Acquires and holds the session 1 write lock on `row`.
    fn begin_session1_lock(&mut self, row: u64) {
        self.lock_owner.insert(row, 1);
    }

    /// Reports whether session 1 still holds the write lock on `row`.
    fn session1_holds(&self, row: u64) -> bool {
        self.lock_owner.get(&row).copied() == Some(1)
    }

    /// Drops every session 1 write lock.
    fn release_session1_lock(&mut self) {
        self.lock_owner.retain(|_, owner| *owner != 1);
    }

    /// Drops every session 2 lock and discards all staged writes and events.
    fn rollback_session2(&mut self) {
        self.lock_owner.retain(|_, owner| *owner != 2);
        self.staged_rows.clear();
        self.staged_events.clear();
        self.rollback_cnt += 1;
    }

    /// Drops every session 2 lock and staged write after a lost commit outcome.
    fn unknown_commit_session2(&mut self) {
        self.lock_owner.retain(|_, owner| *owner != 2);
        self.staged_rows.clear();
        self.staged_events.clear();
        self.unknown_commit_cnt += 1;
    }

    /// Counts the write locks still owned by session 2.
    fn session2_lock_cnt(&self) -> usize {
        self.lock_owner
            .values()
            .filter(|owner| **owner == 2)
            .count()
    }
}

/// Releases the session 1 lock on `LOCKED_ROW` and wakes every parked session 2 batch.
fn release_session1_lock(state: &Rc<RefCell<TestDbState>>) {
    let wakers: Vec<Waker> = {
        let mut st = state.borrow_mut();
        st.release_session1_lock();
        mem::take(&mut st.lock_wakers)
    };
    for waker in wakers {
        waker.wake();
    }
}

/// Zeroes the counters and committed writes so the next phase asserts from a clean slate.
fn reset_counters(state: &Rc<RefCell<TestDbState>>) {
    let mut st = state.borrow_mut();
    st.committed_rows.clear();
    st.committed_events.clear();
    st.rollback_cnt = 0;
    st.commit_cnt = 0;
    st.unknown_commit_cnt = 0;
    st.batch_attempt_cnt = 0;
}

/// Parks the session 2 batch while session 1 holds the write lock on `row`.
async fn wait_row_lock(state: &Rc<RefCell<TestDbState>>, row: u64) {
    poll_fn(|cx| {
        let observer = {
            let mut st = state.borrow_mut();
            if !st.session1_holds(row) {
                return Poll::Ready(());
            }
            st.lock_wakers.push(cx.waker().clone());
            st.session2_blocked = true;
            st.observer_waker.take()
        };
        if let Some(waker) = observer {
            waker.wake();
        }
        Poll::Pending
    })
    .await;
}

/// Resolves as soon as the session 2 batch is parked on the session 1 lock.
async fn wait_session2_blocked(state: &Rc<RefCell<TestDbState>>) {
    poll_fn(|cx| {
        let mut st = state.borrow_mut();
        if st.session2_blocked {
            return Poll::Ready(());
        }
        st.observer_waker = Some(cx.waker().clone());
        Poll::Pending
    })
    .await;
}

/// Rolls session 2 back when the batch future is dropped before commit.
struct BatchGuard {
    state: Rc<RefCell<TestDbState>>,
    armed: bool,
}

impl BatchGuard {
    /// Marks one session 2 operation as in flight.
    fn new(state: Rc<RefCell<TestDbState>>) -> Self {
        state.borrow_mut().active_op_cnt += 1;
        Self { state, armed: true }
    }

    /// Keeps the committed writes and skips the rollback on drop.
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BatchGuard {
    fn drop(&mut self) {
        let mut st = self.state.borrow_mut();
        if self.armed {
            st.rollback_session2();
        }
        st.active_op_cnt = st.active_op_cnt.saturating_sub(1);
    }
}

/// Row identifier carried by one bound D1 statement.
fn row_of(stmt: &SqlStmt) -> u64 {
    match stmt.param_li.first() {
        Some(OwnedDatum::Int8(value)) if *value > 0 => u64::try_from(*value).unwrap_or(0),
        _ => 0,
    }
}

/// Outbound socket stream stub, the test never dials a peer.
struct TestSocketStream;

impl SocketStream for TestSocketStream {
    async fn read(&mut self, _max_len: usize, _timeout: Duration) -> WorkerResult<Vec<u8>> {
        Err(WorkerErr::Io(Box::from("socket disabled")))
    }

    async fn write_all(&mut self, _buf: &[u8], _timeout: Duration) -> WorkerResult<()> {
        Err(WorkerErr::Io(Box::from("socket disabled")))
    }

    async fn shutdown_write(&mut self) -> WorkerResult<()> {
        Err(WorkerErr::Io(Box::from("socket disabled")))
    }

    async fn upgrade_tls(self, _name: &str, _timeout: Duration) -> WorkerResult<Self> {
        Err(WorkerErr::InvalidState(Box::from("socket disabled")))
    }
}

/// Object binding stub, the test only exercises the D1 binding.
struct TestObjHost;

impl ObjHost for TestObjHost {
    async fn head(&self, _key: &str) -> WorkerResult<Option<ObjMeta>> {
        Err(WorkerErr::Obj(Box::from("object binding disabled")))
    }

    async fn get(&self, _key: &str, _opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
        Err(WorkerErr::Obj(Box::from("object binding disabled")))
    }

    async fn put(
        &self,
        _key: &str,
        _data: &[u8],
        _opt: ObjPutOpt,
    ) -> WorkerResult<Option<ObjMeta>> {
        Err(WorkerErr::Obj(Box::from("object binding disabled")))
    }

    async fn delete_batch(&self, _key_li: &[&str]) -> WorkerResult<usize> {
        Err(WorkerErr::Obj(Box::from("object binding disabled")))
    }

    async fn list(&self, _opt: ObjListOpt) -> WorkerResult<ObjListRes> {
        Err(WorkerErr::Obj(Box::from("object binding disabled")))
    }
}

/// Interactive transaction stub, the session 2 batch owns its own transaction.
struct TestSqlTx;

impl SqlTx for TestSqlTx {
    async fn query_all(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        Err(WorkerErr::Db(Box::from("transaction handle unused")))
    }

    async fn exec(&mut self, _stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        Err(WorkerErr::Db(Box::from("transaction handle unused")))
    }

    async fn commit(self) -> WorkerResult<()> {
        Err(WorkerErr::Db(Box::from("transaction handle unused")))
    }

    async fn rollback(self) -> WorkerResult<()> {
        Err(WorkerErr::Db(Box::from("transaction handle unused")))
    }
}

/// Session 2 SQL binding: one batch stages writes in order and blocks on session 1 locks.
struct TestSqlBinding {
    state: Rc<RefCell<TestDbState>>,
}

impl SqlHost for TestSqlBinding {
    type Tx = TestSqlTx;

    async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
        let value = stmt.param_li.first().cloned().unwrap_or(OwnedDatum::Null);
        Ok(SqlRes {
            col_li: vec![Box::from("v")],
            row_li: vec![vec![value]],
            meta: SqlMeta {
                changes: 0,
                last_row_id: None,
                duration_us: 1,
            },
        })
    }

    async fn exec(&self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
        let row = row_of(stmt);
        Ok(SqlMeta {
            changes: 1,
            last_row_id: Some(i64::try_from(row).unwrap_or(0)),
            duration_us: 1,
        })
    }

    async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
        self.state.borrow_mut().batch_attempt_cnt += 1;
        let mut guard = BatchGuard::new(Rc::clone(&self.state));
        let mut out = Vec::with_capacity(stmt_li.len());
        for stmt in stmt_li {
            let row = row_of(stmt);
            wait_row_lock(&self.state, row).await;
            {
                let mut st = self.state.borrow_mut();
                st.lock_owner.insert(row, 2);
                st.staged_rows.push(row);
                st.staged_events.push(row);
            }
            out.push(SqlRes {
                col_li: Vec::new(),
                row_li: Vec::new(),
                meta: SqlMeta {
                    changes: 1,
                    last_row_id: Some(i64::try_from(row).unwrap_or(0)),
                    duration_us: 1,
                },
            });
        }
        let mode = self.state.borrow().commit_mode;
        match mode {
            CommitMode::Normal => {
                {
                    let mut st = self.state.borrow_mut();
                    let rows = mem::take(&mut st.staged_rows);
                    let events = mem::take(&mut st.staged_events);
                    st.committed_rows.extend(rows);
                    st.committed_events.extend(events);
                    st.commit_cnt += 1;
                    st.lock_owner.retain(|_, owner| *owner != 2);
                }
                guard.disarm();
                Ok(out)
            }
            CommitMode::PreCommitFail => Err(WorkerErr::Db(Box::from(ROLLBACK_MSG))),
            CommitMode::UnknownCommitErr => {
                guard.disarm();
                self.state.borrow_mut().unknown_commit_session2();
                Err(WorkerErr::Db(Box::from(UNKNOWN_COMMIT_MSG)))
            }
        }
    }

    async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
        Err(WorkerErr::Db(Box::from("transaction handle unused")))
    }
}

/// Dual-session host wiring every worker capability onto one shared database state.
struct TestDbHost {
    state: Rc<RefCell<TestDbState>>,
}

impl FetchHost for TestDbHost {
    async fn fetch(
        &self,
        _req: WorkerReq,
        _timeout: Duration,
        _max_res_byte: usize,
    ) -> WorkerResult<WorkerRes> {
        Err(WorkerErr::EgressDenied(Box::from("egress disabled")))
    }
}

impl SocketHost for TestDbHost {
    type Stream = TestSocketStream;

    async fn connect_tcp(
        &self,
        _host: &str,
        _port: u16,
        _timeout: Duration,
    ) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("socket disabled")))
    }

    async fn connect_tls(
        &self,
        _host: &str,
        _port: u16,
        _timeout: Duration,
    ) -> WorkerResult<Self::Stream> {
        Err(WorkerErr::EgressDenied(Box::from("socket disabled")))
    }
}

impl WorkerHost for TestDbHost {
    type Obj<'a> = TestObjHost;
    type Sql<'a> = TestSqlBinding;

    fn obj_binding(&self, _binding: &str) -> WorkerResult<Self::Obj<'_>> {
        Ok(TestObjHost)
    }

    fn sql_binding(&self, _binding: &str) -> WorkerResult<Self::Sql<'_>> {
        Ok(TestSqlBinding {
            state: Rc::clone(&self.state),
        })
    }
}

/// Worker source exercising the batch, query, and trigger paths over the `DB` binding.
const WORKER_JS: &str = r#"
const BATCH = (env) => env.DB.batch([
  env.DB.prepare('insert into t (id) values ($1)').bind(1),
  env.DB.prepare('insert into t (id) values ($1)').bind(2),
]);

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === '/query') {
      const value = await env.DB.prepare('select $1 as v').bind(42).first('v');
      return new Response(`v=${value}`);
    }
    try {
      const res = await BATCH(env);
      return new Response(`batch=${res.length}:${res[0].meta.changes}:${res[1].meta.changes}`);
    } catch (err) {
      return new Response(`batch-error=${err.message}`);
    }
  },
  async trigger(_event, env) {
    try {
      await BATCH(env);
    } catch (err) {
      return { status: 'retry', code: 'DB_ERR', msg: String(err.message) };
    }
    return { status: 'ack' };
  }
};
"#;

/// Tenant identifier shared by the bundle path and the D1 binding.
fn tenant_id() -> TenantId {
    TenantId::new(TENANT_RAW).unwrap_or(TenantId::ROOT)
}

/// Worker bundle carrying the `DB` D1 binding.
fn test_bundle() -> WorkerBundle {
    WorkerBundle {
        path: FnPath::parse_single(tenant_id(), "ops/if257", Some("v1")).expect("path"),
        compat_date: Box::from("2025-01-01"),
        compat_flag_li: Vec::new(),
        entry: Box::from("main.js"),
        chunk_li: vec![WorkerChunk {
            path: Box::from("main.js"),
            kind: WorkerChunkKind::Esm,
            data: WORKER_JS.as_bytes().to_vec(),
        }],
        db_binding_li: vec![DbBindingSpec {
            binding: Box::from("DB"),
            tenant_id: tenant_id(),
            db_name: Box::from("main"),
            read_only: false,
        }],
        bucket_binding_li: Vec::new(),
        email_binding_li: Vec::new(),
        env_var_li: Vec::new(),
        quota: WorkerQuota::default(),
    }
}

/// GET request for the given worker URL.
fn request(url: &str) -> WorkerReq {
    WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(url),
        header_li: Vec::new(),
        body: Vec::new(),
    }
}

/// One trigger event delivered to the worker's trigger path.
fn trigger_event() -> TriggerEvent {
    TriggerEvent {
        event_id: 257,
        source: EngineId::PG,
        source_path: Box::from("if257.t"),
        event_kind: Box::from("INSERT"),
        ts: Default::default(),
        attempt: 1,
        payload: b"{}".to_vec(),
        origin_tenant_id: tenant_id(),
        runner_tenant_id: tenant_id(),
        trace_id: 257,
        hop_depth: 0,
        truncated: false,
        locator: None,
    }
}

/// Dual-session fixture: shared state, host, preloaded engine, and bundle.
type Fixture = (
    Rc<RefCell<TestDbState>>,
    TestDbHost,
    WorkerdEngine<TestDbHost>,
    WorkerBundle,
);

/// Builds one preloaded engine over fresh dual-session state.
fn setup_db() -> Fixture {
    let db = Rc::new(RefCell::new(TestDbState::default()));
    let host = TestDbHost {
        state: Rc::clone(&db),
    };
    let mut engine = WorkerdEngine::new(&host, 16 * 1024 * 1024, 8).expect("engine");
    let bundle = test_bundle();
    engine.preload(&bundle).expect("preload");
    (db, host, engine, bundle)
}

/// Control: an uncancelled batch commits both rows and both events after the lock is released.
#[test]
fn if257_uncancelled_batch_commits_after_lock_release() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(async {
        let (db, host, mut engine, bundle) = setup_db();
        db.borrow_mut().begin_session1_lock(LOCKED_ROW);

        let release = async {
            wait_session2_blocked(&db).await;
            release_session1_lock(&db);
            pending::<()>().await
        };
        let raced = hio::select(
            engine.call_fetch(&bundle, request(BATCH_URL), &host),
            release,
        )
        .await;
        let res = match raced {
            Either::Left(res) => res.expect("control fetch"),
            Either::Right(()) => panic!("release future must never finish"),
        };
        assert_eq!(res.status, 200);
        assert_eq!(res.body, b"batch=2:1:1");
        let st = db.borrow();
        assert_eq!(st.committed_rows, vec![FIRST_ROW, LOCKED_ROW]);
        assert_eq!(st.committed_events, vec![FIRST_ROW, LOCKED_ROW]);
        assert_eq!(st.rollback_cnt, 0);
        assert_eq!(st.commit_cnt, 1);
        assert_eq!(st.session2_lock_cnt(), 0);
        assert_eq!(st.lock_owner.len(), 0);
        assert_eq!(st.active_op_cnt, 0);
        assert_eq!(engine.active_host_op_cnt(), 0);
    });
}

/// Cancelling the blocked request must roll back the staged batch and leave nothing behind.
#[test]
fn if257_cancelled_request_drops_blocked_batch_zero_residual() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(async {
        let (db, host, mut engine, bundle) = setup_db();
        db.borrow_mut().begin_session1_lock(LOCKED_ROW);

        // Dropping the call_fetch future once session 2 parks cancels the in-flight host op.
        let raced = hio::select(
            engine.call_fetch(&bundle, request(BATCH_URL), &host),
            wait_session2_blocked(&db),
        )
        .await;
        assert!(matches!(raced, Either::Right(())), "batch stays blocked");
        {
            let st = db.borrow();
            assert_eq!(st.batch_attempt_cnt, 1);
            assert_eq!(st.rollback_cnt, 1);
            assert_eq!(st.staged_rows, Vec::<u64>::new());
            assert_eq!(st.staged_events, Vec::<u64>::new());
            assert_eq!(st.session2_lock_cnt(), 0);
            assert_eq!(st.active_op_cnt, 0);
        }
        assert_eq!(engine.active_host_op_cnt(), 0);

        release_session1_lock(&db);
        {
            let st = db.borrow();
            assert_eq!(st.committed_rows, Vec::<u64>::new());
            assert_eq!(st.committed_events, Vec::<u64>::new());
            assert_eq!(st.lock_owner.len(), 0);
            assert_eq!(st.active_op_cnt, 0);
        }

        // The same engine keeps serving a plain query after the cancellation.
        let res = engine
            .call_fetch(&bundle, request(QUERY_URL), &host)
            .await
            .expect("post-cancel query");
        assert_eq!(res.status, 200);
        assert_eq!(res.body, b"v=42");
        assert_eq!(engine.active_host_op_cnt(), 0);
    });
}

/// A request timeout must roll back the parked batch exactly like an explicit cancellation.
#[test]
fn if257_timed_out_request_drops_blocked_batch_zero_residual() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(async {
        let (db, host, mut engine, bundle) = setup_db();
        let warm = engine
            .call_fetch(&bundle, request(QUERY_URL), &host)
            .await
            .expect("warm query");
        assert_eq!(warm.body, b"v=42");

        db.borrow_mut().begin_session1_lock(LOCKED_ROW);
        let timed = timeout(
            REQUEST_TIMEOUT,
            engine.call_fetch(&bundle, request(BATCH_URL), &host),
        )
        .await;
        assert!(timed.is_err(), "blocked batch must hit the request timeout");
        assert_eq!(engine.active_host_op_cnt(), 0);

        release_session1_lock(&db);
        let st = db.borrow();
        assert_eq!(st.batch_attempt_cnt, 1);
        assert_eq!(st.committed_rows, Vec::<u64>::new());
        assert_eq!(st.committed_events, Vec::<u64>::new());
        assert_eq!(st.rollback_cnt, 1);
        assert_eq!(st.commit_cnt, 0);
        assert_eq!(st.lock_owner.len(), 0);
        assert_eq!(st.active_op_cnt, 0);
    });
}

/// Unknown commit outcomes must be rejected without retry and never collapse into a rollback.
#[test]
fn if257_unknown_commit_distinguished_from_rollback_and_never_retried() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(async {
        let (db, host, mut engine, bundle) = setup_db();

        // A definite rollback must not carry the unknown commit marker.
        db.borrow_mut().commit_mode = CommitMode::PreCommitFail;
        let res = engine
            .call_fetch(&bundle, request(BATCH_URL), &host)
            .await
            .expect("rollback fetch");
        assert_eq!(res.status, 200);
        let rollback_body = String::from_utf8_lossy(&res.body).into_owned();
        assert!(
            rollback_body.contains("rollback"),
            "rollback body: {rollback_body}"
        );
        assert!(
            !rollback_body.contains("08007"),
            "rollback body must not look like an unknown commit: {rollback_body}"
        );
        {
            let st = db.borrow();
            assert_eq!(st.unknown_commit_cnt, 0);
            assert_eq!(st.rollback_cnt, 1);
            assert_eq!(st.commit_cnt, 0);
            assert_eq!(st.batch_attempt_cnt, 1);
            assert_eq!(st.committed_rows, Vec::<u64>::new());
        }

        // An unknown commit keeps SQLSTATE 08007 in the D1 JSON error.
        reset_counters(&db);
        db.borrow_mut().commit_mode = CommitMode::UnknownCommitErr;
        let res = engine
            .call_fetch(&bundle, request(BATCH_URL), &host)
            .await
            .expect("unknown commit fetch");
        assert_eq!(res.status, 200);
        let unknown_body = String::from_utf8_lossy(&res.body).into_owned();
        assert!(
            unknown_body.contains("08007"),
            "unknown commit body: {unknown_body}"
        );
        {
            let st = db.borrow();
            assert_eq!(st.unknown_commit_cnt, 1);
            assert_eq!(st.rollback_cnt, 0);
            assert_eq!(st.commit_cnt, 0);
            assert_eq!(st.batch_attempt_cnt, 1);
            assert_eq!(st.committed_rows, Vec::<u64>::new());
        }

        // A trigger batch on an unknown commit rejects and never retries the batch.
        reset_counters(&db);
        let events = vec![trigger_event()];
        let outcomes = engine
            .call_trigger_batch(&bundle, &events, &host)
            .await
            .expect("trigger batch");
        assert_eq!(outcomes.len(), 1);
        match &outcomes[0] {
            TriggerOutcome::Reject { code, msg } => {
                assert_eq!(code.as_ref(), "COMMIT_OUTCOME_UNKNOWN");
                assert!(msg.contains("08007"), "reject msg: {msg}");
            }
            other => panic!("unknown commit must reject, got {other:?}"),
        }
        assert!(
            !matches!(outcomes[0], TriggerOutcome::Retry { .. }),
            "must never retry"
        );
        assert_eq!(db.borrow().batch_attempt_cnt, 1);
        assert_eq!(db.borrow().commit_cnt, 0);
        assert_eq!(db.borrow().rollback_cnt, 0);
        assert_eq!(db.borrow().unknown_commit_cnt, 1);

        // A definite rollback through the trigger path stays a retry, not an unknown commit.
        reset_counters(&db);
        db.borrow_mut().commit_mode = CommitMode::PreCommitFail;
        let outcomes = engine
            .call_trigger_batch(&bundle, &events, &host)
            .await
            .expect("trigger batch");
        match &outcomes[0] {
            TriggerOutcome::Retry { code, .. } => assert_eq!(code.as_ref(), "DB_ERR"),
            other => panic!("definite rollback must retry, got {other:?}"),
        }
        assert_eq!(db.borrow().batch_attempt_cnt, 1);
    });
}
