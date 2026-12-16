//! Resetting what a logical restore carries over from another cluster
//! (funkode-io/replay#355).
//!
//! Transaction ids are cluster-local. A `pg_dump`/`pg_restore` into another cluster
//! carries every event's commit stamp, every inline projection's catch-up horizon and
//! every applied mark as the old cluster numbered them, and the new cluster's counter can
//! fall below those numbers or hand them out again (ADR-0032, *Consequences*). Each step
//! here is one set-based statement over the whole table, run in the caller's transaction;
//! what comes back is a count, never the rows.

use sqlx::PgConnection;

/// What [`PostgresEventStoreBuilder::reset_after_logical_restore`](crate::PostgresEventStoreBuilder::reset_after_logical_restore)
/// reset.
///
/// All three are zero when the call found nothing of the old cluster left: a second call,
/// or a log that was never stamped. No field is about Policies: no Policy row names a
/// transaction of the old cluster, so beyond the restamp they need nothing reset.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RestoreReport {
    /// Events whose commit stamp was set to the pre-stamp sentinel `0`: every event that
    /// carried a real transaction id.
    pub events_restamped: u64,
    /// Inline projection registry rows whose catch-up horizon (`caught_up_below`) and its
    /// version (`caught_up_version`) were cleared: every row that had either.
    pub projections_cleared: u64,
    /// Applied marks deleted: every row of `projection_applied_transactions`, for every
    /// projection at every version.
    pub applied_marks_dropped: u64,
}

/// Whether the schema has migration 0038: the two horizon columns on `projections` and the
/// `projection_applied_transactions` table.
///
/// A catalog read, before any table is touched: a dump taken before 0038 has none of them,
/// and the restamp of `events` is the one expensive statement of the call, not to be paid
/// before finding out the rest cannot run.
pub(crate) async fn schema_has_catch_up(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT to_regclass('projection_applied_transactions') IS NOT NULL \
            AND (SELECT count(*) FROM pg_attribute \
                  WHERE attrelid = to_regclass('projections') \
                    AND attname IN ('caught_up_below', 'caught_up_version') \
                    AND NOT attisdropped) = 2",
    )
    .fetch_one(conn)
    .await
}

/// Give every event the pre-stamp sentinel and return how many carried a real id.
///
/// `0` is what events written before migration 0018 carry: InvalidTransactionId, which
/// Postgres never assigns and which orders before every real id, so a catch-up's horizon
/// and the Policy runner's late-write lookup both read the restored log as history.
pub(crate) async fn restamp_events(conn: &mut PgConnection) -> Result<u64, sqlx::Error> {
    let restamped =
        sqlx::query("UPDATE events SET commit_txid = '0'::xid8 WHERE commit_txid <> '0'::xid8")
            .execute(conn)
            .await?;
    Ok(restamped.rows_affected())
}

/// Clear every registry row's catch-up horizon and the version it was sealed at, and
/// return how many rows had one. A row without a horizon is adopted by the next catch-up:
/// the log is taken as it stands rather than replayed (ADR-0032).
pub(crate) async fn clear_horizons(conn: &mut PgConnection) -> Result<u64, sqlx::Error> {
    let cleared = sqlx::query(
        "UPDATE projections SET caught_up_below = NULL, caught_up_version = NULL \
          WHERE caught_up_below IS NOT NULL OR caught_up_version IS NOT NULL",
    )
    .execute(conn)
    .await?;
    Ok(cleared.rows_affected())
}

/// Delete every applied mark and return how many there were. The table holds only the
/// marks above each horizon, so this is small; a `DELETE` rather than a `TRUNCATE` because
/// it reports its count and takes no table lock a reader would wait behind.
pub(crate) async fn drop_marks(conn: &mut PgConnection) -> Result<u64, sqlx::Error> {
    let dropped = sqlx::query("DELETE FROM projection_applied_transactions")
        .execute(conn)
        .await?;
    Ok(dropped.rows_affected())
}
