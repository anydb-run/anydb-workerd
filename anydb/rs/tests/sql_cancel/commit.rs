use std::future::pending;

use anydb_spi_worker::TriggerOutcome;
use anydb_spi_worker::WorkerEngine;
use hio::Either;
use hio::Runtime;

use super::fixture::*;

/// Control: an uncancelled batch commits both rows and both events after the lock is released.
#[test]
fn if257_uncancelled_batch_commits_after_lock_release() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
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
    }));
}
/// Unknown commit outcomes must be rejected without retry and never collapse into a rollback.
#[test]
fn if257_unknown_commit_distinguished_from_rollback_and_never_retried() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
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
    }));
}
/// A JS catch that swallows SQLSTATE 08007 and acks must still reject the trigger batch.
#[test]
fn if257_unknown_commit_swallowed_by_js_catch_still_rejects_trigger() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let runtime = Runtime::new().expect("runtime");
    runtime.block_on(Box::pin(async {
        let (db, host, mut engine, bundle) = setup_db();
        db.borrow_mut().commit_mode = CommitMode::UnknownCommitErr;
        let events = vec![trigger_event_kind("SWALLOW_UNKNOWN")];
        let outcomes = engine
            .call_trigger_batch(&bundle, &events, &host)
            .await
            .expect("trigger batch");
        assert_eq!(outcomes.len(), 1);
        match &outcomes[0] {
            TriggerOutcome::Reject { code, .. } => {
                assert_eq!(code.as_ref(), "COMMIT_OUTCOME_UNKNOWN");
            }
            other => panic!("swallowed unknown commit must reject, got {other:?}"),
        }
        {
            let st = db.borrow();
            assert_eq!(st.unknown_commit_cnt, 1);
            assert_eq!(st.rollback_cnt, 0);
            assert_eq!(st.commit_cnt, 0);
            assert_eq!(st.batch_attempt_cnt, 1);
            assert_eq!(st.committed_rows, Vec::<u64>::new());
            assert_eq!(st.committed_events, Vec::<u64>::new());
        }
        assert_eq!(engine.active_host_op_cnt(), 0);
    }));
}
