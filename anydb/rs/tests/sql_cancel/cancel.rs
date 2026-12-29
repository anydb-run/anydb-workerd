use anydb_spi_worker::TriggerOutcome;
use anydb_spi_worker::WorkerEngine;
use hio::Either;
use hio::Runtime;
use hio::time::timeout;

use super::fixture::*;

/// Cancelling the blocked request must roll back the staged batch and leave nothing behind.
#[test]
fn if257_cancelled_request_drops_blocked_batch_zero_residual() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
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
    }));
}

/// A request timeout must roll back the parked batch exactly like an explicit cancellation.
#[test]
fn if257_timed_out_request_drops_blocked_batch_zero_residual() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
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
    }));
}
/// Cancelling a blocked request must prevent JS catch/finally blocks from launching fallback writes.
#[test]
fn if257_cancelled_request_blocks_js_catch_fallback_batch() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let (db, host, mut engine, bundle) = setup_db();
        db.borrow_mut().begin_session1_lock(LOCKED_ROW);

        let raced = hio::select(
            engine.call_fetch(&bundle, request(CATCH_FALLBACK_URL), &host),
            wait_session2_blocked(&db),
        )
        .await;
        assert!(matches!(raced, Either::Right(())), "batch stays blocked");
        release_session1_lock(&db);
        {
            let st = db.borrow();
            assert_eq!(st.batch_attempt_cnt, 1);
            assert_eq!(st.rollback_cnt, 1);
            assert_eq!(st.commit_cnt, 0);
            assert_eq!(st.committed_rows, Vec::<u64>::new());
            assert_eq!(st.committed_events, Vec::<u64>::new());
            assert_eq!(st.lock_owner.len(), 0);
            assert_eq!(st.active_op_cnt, 0);
        }
        assert_eq!(engine.active_host_op_cnt(), 0);

        let res = engine
            .call_fetch(&bundle, request(QUERY_URL), &host)
            .await
            .expect("post-cancel query");
        assert_eq!(res.status, 200);
        assert_eq!(res.body, b"v=42");
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}
/// Cancelling an in-flight trigger batch must roll back its parked SQL batch with zero residual.
#[test]
fn if257_cancelled_trigger_batch_drops_blocked_batch_zero_residual() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let (db, host, mut engine, bundle) = setup_db();
        db.borrow_mut().begin_session1_lock(LOCKED_ROW);
        let events = vec![trigger_event()];

        let raced = hio::select(
            engine.call_trigger_batch(&bundle, &events, &host),
            wait_session2_blocked(&db),
        )
        .await;
        assert!(matches!(raced, Either::Right(())), "trigger stays blocked");
        release_session1_lock(&db);
        {
            let st = db.borrow();
            assert_eq!(st.batch_attempt_cnt, 1);
            assert_eq!(st.rollback_cnt, 1);
            assert_eq!(st.commit_cnt, 0);
            assert_eq!(st.committed_rows, Vec::<u64>::new());
            assert_eq!(st.committed_events, Vec::<u64>::new());
            assert_eq!(st.lock_owner.len(), 0);
            assert_eq!(st.active_op_cnt, 0);
        }
        assert_eq!(engine.active_host_op_cnt(), 0);

        reset_counters(&db);
        let outcomes = engine
            .call_trigger_batch(&bundle, &events, &host)
            .await
            .expect("follow-up trigger batch");
        assert_eq!(outcomes, vec![TriggerOutcome::Ack]);
        assert_eq!(db.borrow().committed_rows, vec![FIRST_ROW, LOCKED_ROW]);
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}
/// Two cancelled batches must leave zero residual state before a later batch commits cleanly.
#[test]
fn if257_repeated_cancelled_batches_recover_and_commit_cleanly() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let (db, host, mut engine, bundle) = setup_db();
        db.borrow_mut().begin_session1_lock(LOCKED_ROW);

        // First attempt cancels while the batch is parked on the session 1 row lock.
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
            assert_eq!(st.commit_cnt, 0);
            assert_eq!(st.committed_rows, Vec::<u64>::new());
            assert_eq!(st.committed_events, Vec::<u64>::new());
            assert_eq!(st.staged_rows, Vec::<u64>::new());
            assert_eq!(st.staged_events, Vec::<u64>::new());
            assert_eq!(st.session2_lock_cnt(), 0);
            assert_eq!(st.active_op_cnt, 0);
        }
        assert_eq!(engine.active_host_op_cnt(), 0);

        // Second attempt hits the request timeout while still parked on the same lock.
        let timed = timeout(
            REQUEST_TIMEOUT,
            engine.call_fetch(&bundle, request(BATCH_URL), &host),
        )
        .await;
        assert!(timed.is_err(), "second blocked batch must hit the timeout");
        {
            let st = db.borrow();
            assert_eq!(st.batch_attempt_cnt, 2);
            assert_eq!(st.rollback_cnt, 2);
            assert_eq!(st.commit_cnt, 0);
            assert_eq!(st.committed_rows, Vec::<u64>::new());
            assert_eq!(st.committed_events, Vec::<u64>::new());
            assert_eq!(st.staged_rows, Vec::<u64>::new());
            assert_eq!(st.staged_events, Vec::<u64>::new());
            assert_eq!(st.session2_lock_cnt(), 0);
            assert_eq!(st.lock_owner.len(), 1);
            assert_eq!(st.active_op_cnt, 0);
        }
        assert_eq!(engine.active_host_op_cnt(), 0);

        // Releasing the session 1 lock lets an uncancelled batch commit both rows and events.
        release_session1_lock(&db);
        reset_counters(&db);
        let res = engine
            .call_fetch(&bundle, request(BATCH_URL), &host)
            .await
            .expect("clean commit fetch");
        assert_eq!(res.status, 200);
        assert_eq!(res.body, b"batch=2:1:1");
        let st = db.borrow();
        assert_eq!(st.batch_attempt_cnt, 1);
        assert_eq!(st.committed_rows, vec![FIRST_ROW, LOCKED_ROW]);
        assert_eq!(st.committed_events, vec![FIRST_ROW, LOCKED_ROW]);
        assert_eq!(st.staged_rows, Vec::<u64>::new());
        assert_eq!(st.staged_events, Vec::<u64>::new());
        assert_eq!(st.rollback_cnt, 0);
        assert_eq!(st.commit_cnt, 1);
        assert_eq!(st.session2_lock_cnt(), 0);
        assert_eq!(st.lock_owner.len(), 0);
        assert_eq!(st.active_op_cnt, 0);
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}
