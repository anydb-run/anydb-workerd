//! IF257 dual-session D1 batch lock blocking, request cancellation, timeout, and unknown commit.
//!
//! Session 1 holds a write lock on row 2 while session 2 (real JS `env.DB.batch`) stages write 1 on
//! row 1 and then parks on row 2. Dropping the blocked request, letting it time out, and entering an
//! unknown commit must each leave zero residual rows, events, locks, and in-flight host operations.

mod cancel;
mod commit;
mod fixture;
