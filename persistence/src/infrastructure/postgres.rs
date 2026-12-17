use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{StreamExt, TryStream, TryStreamExt};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::{
    postgres::PgRow,
    types::chrono::{self, Utc},
    Pool, Postgres, QueryBuilder, Row,
};
use tokio::sync::Mutex;

use urn::Urn;
use uuid::Uuid;

use super::advisory_keys::COMMIT_GATE_LOCK_CLASS;
use super::build_plan::{BuildPlan, OwedEvents, PlannedAction, PlannedProjection};
use super::logical_restore::{self as restore, RestoreReport};
use super::projection_catch_up::{self as catch_up, Cut, ErasedPostgresProjection, Scope};
use super::projection_retirement::{self as retirement, RetiredProjection};
use super::stream_deletion::{self as deletion, DeletedStreams};
use crate::inline_projection::InlineProjection;
use crate::{CommitGate, CompactionOutcome, EventSink, EventStore, PersistedEvent, StreamFilter};
use replay::{Compactable, Event, Metadata, ObservedEvent};

/// Convenience marker trait for inline projections that run on Postgres.
///
/// Implement this by implementing [`InlineProjection`] with
/// `type Exec = sqlx::PgConnection`; the blanket impl below wires it up.
pub trait PostgresInlineProjection: InlineProjection<Exec = sqlx::PgConnection> {}

impl<T> PostgresInlineProjection for T where T: InlineProjection<Exec = sqlx::PgConnection> {}

/// Built-in default for how many appended events are held before being flushed to the
/// registered inline projections.
const DEFAULT_PROJECTION_FLUSH_SIZE: usize = 500;
/// Environment variable that overrides the projection-flush default.
const PROJECTION_FLUSH_SIZE_ENV_VAR: &str = "REPLAY_PROJECTION_FLUSH_SIZE";

/// Resolve the effective projection flush size (events held before a flush).
///
/// Precedence: per-store override → `REPLAY_PROJECTION_FLUSH_SIZE` env var → default 500.
fn resolve_projection_flush_size(store_override: Option<usize>) -> usize {
    resolve_flush_size(
        store_override,
        std::env::var(PROJECTION_FLUSH_SIZE_ENV_VAR).ok(),
    )
}

/// The precedence itself, over values rather than the process environment, so it is
/// testable without mutating global state.
fn resolve_flush_size(store_override: Option<usize>, env: Option<String>) -> usize {
    resolve_event_count(store_override, env, DEFAULT_PROJECTION_FLUSH_SIZE)
}

/// Per-store override → env var → `default`, for a count of events; below 1 is clamped
/// to 1, so whatever it bounds always makes progress.
fn resolve_event_count(
    store_override: Option<usize>,
    env: Option<String>,
    default: usize,
) -> usize {
    if let Some(n) = store_override {
        return n.max(1);
    }
    if let Some(n) = env.and_then(|s| s.parse::<usize>().ok()) {
        return n.max(1);
    }
    default
}

/// Built-in default for how many events a bulk append commits per segment.
const DEFAULT_BULK_SEGMENT_SIZE: usize = 1_000;
/// Environment variable that overrides the bulk segment size.
const BULK_SEGMENT_SIZE_ENV_VAR: &str = "REPLAY_BULK_SEGMENT_SIZE";

/// Resolve how many events a bulk append commits per segment.
///
/// Precedence: per-store override → `REPLAY_BULK_SEGMENT_SIZE` env var → default 1000.
fn resolve_bulk_segment_size(store_override: Option<usize>) -> usize {
    bulk_segment_size_or_default(
        store_override,
        std::env::var(BULK_SEGMENT_SIZE_ENV_VAR).ok(),
    )
}

/// The precedence itself, over values rather than the process environment.
fn bulk_segment_size_or_default(store_override: Option<usize>, env: Option<String>) -> usize {
    resolve_event_count(store_override, env, DEFAULT_BULK_SEGMENT_SIZE)
}

/// Built-in default for how long a transaction of this library waits for a stream's
/// row lock before the server abandons it.
///
/// Matched to `REPLAY_DISPATCH_TIMEOUT_MS`'s default so the server releases the row at
/// roughly the moment the runner walks away from the dispatch: the strand is then
/// bounded by one timeout rather than by whoever holds the row.
const DEFAULT_STREAM_LOCK_WAIT: Duration = Duration::from_secs(30);

/// Environment variable overriding the stream-lock wait, in milliseconds.
const STREAM_LOCK_WAIT_ENV_VAR: &str = "REPLAY_STREAM_LOCK_WAIT_MS";

/// Begin a transaction that reads each statement as of its own start: READ COMMITTED,
/// whatever the connection's default.
///
/// For a transaction that takes a lock and then reads and rewrites what it guards — a
/// maintenance operation (a deletion, a retirement, a restore), a catch-up. Each statement
/// must see what committed while the one before it waited: the build or catch-up a lock
/// wait queued behind, a place or a dead letter written during it. Under a snapshot
/// isolation level the whole transaction would read as of its first statement, from
/// before the lock was taken, and leave those rows behind it.
async fn begin_read_committed(
    pool: &Pool<Postgres>,
) -> Result<sqlx::Transaction<'static, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// Begin a maintenance transaction: READ COMMITTED, every lock wait bounded by `wait`.
async fn begin_maintenance(
    pool: &Pool<Postgres>,
    wait: Duration,
) -> Result<sqlx::Transaction<'static, Postgres>, sqlx::Error> {
    let mut tx = begin_read_committed(pool).await?;
    crate::lock_wait::bound(&mut tx, wait).await?;
    Ok(tx)
}

/// Resolve how long this library's transactions wait for a stream row.
///
/// Precedence: per-store override → `REPLAY_STREAM_LOCK_WAIT_MS` → 30s.
fn resolve_stream_lock_wait(store_override: Option<Duration>) -> Duration {
    stream_lock_wait_or_default(store_override, std::env::var(STREAM_LOCK_WAIT_ENV_VAR).ok())
}

/// The precedence itself, over values rather than the process environment.
///
/// Zero is **disabled**, not unset: it is passed verbatim to `lock_timeout`, where zero
/// already means "wait forever", and it is how a consumer asks for the behaviour this
/// bound replaced. `REPLAY_DISPATCH_TIMEOUT_MS` reads its zero the other way, as unset,
/// because that value goes to a tokio timer rather than to Postgres.
///
/// A negative or unparseable env var is a typo, and a typo must not silently disable a
/// bound: it falls back to the default.
fn stream_lock_wait_or_default(declared: Option<Duration>, env: Option<String>) -> Duration {
    if let Some(wait) = declared {
        return wait;
    }
    env.and_then(|raw| raw.trim().parse::<u64>().ok())
        .map_or(DEFAULT_STREAM_LOCK_WAIT, Duration::from_millis)
}

/// Map a failure from a statement that takes the stream row.
///
/// A `55P03` is [`replay::ErrorKind::Unavailable`] rather than a conflict: this
/// codebase's conflict is optimistic concurrency and arrives carrying an expected and an
/// actual version, and a lock wait that ran out says nothing about versions. Both are
/// temporary and take the same retry path, so the runner is unaffected; what changes is
/// what a consumer matching on `kind()` concludes.
fn stream_lock_error(
    error: sqlx::Error,
    stream_id: &str,
    wait: Duration,
    operation: &'static str,
) -> replay::Error {
    if !crate::lock_wait::is_lock_not_available(&error) {
        return crate::db_error(error);
    }
    // The limit as the server received it, not as the caller wrote it: a wait of
    // 100µs is sent as 1ms, and reporting the caller's `0ms` would name the one
    // value this setting reads as "no limit".
    let limit = crate::lock_wait::limit_ms(wait);
    replay::Error::unavailable(format!(
        "waited {limit}ms for the stream row lock without getting it"
    ))
    .with_operation(operation)
    .with_context("stream_id", stream_id)
    .with_context("stream_lock_wait_ms", limit)
}

/// Map a failure from a statement that takes an inline projection's advisory lock, or the
/// registry's, on behalf of `operation`: the wait is for a build or a catch-up of the
/// projection in some process, never for a stream row, and the error says so.
fn projection_lock_error(
    error: sqlx::Error,
    projection: &str,
    wait: Duration,
    operation: &'static str,
) -> replay::Error {
    if !crate::lock_wait::is_lock_not_available(&error) {
        return crate::db_error(error)
            .with_operation(operation)
            .with_context("projection", projection);
    }
    let limit = crate::lock_wait::limit_ms(wait);
    replay::Error::unavailable(format!(
        "waited {limit}ms for a build or a catch-up of inline projection `{projection}` to \
         finish without it doing so"
    ))
    .with_operation(operation)
    .with_context("projection", projection)
    .with_context("stream_lock_wait_ms", limit)
}

/// How long one attempt of `await_in_flight_commits` waits for the commit gate's lock.
///
/// Always finite: a stream lock wait of zero means "wait forever" for an append, but an
/// attempt is retried anyway, and an unbounded one abandoned by a dropped call would hold
/// a connection and queue every gated append behind it for as long as the appends in
/// flight last.
fn await_attempt_wait(stream_lock_wait: Duration) -> Duration {
    if stream_lock_wait.is_zero() {
        DEFAULT_STREAM_LOCK_WAIT
    } else {
        stream_lock_wait
    }
}

/// What an append returns when the commit gate's lock was not free within the stream lock
/// wait: an [`await_in_flight_commits`](PostgresEventStore::await_in_flight_commits) was
/// waiting for, or holding, it the whole time.
fn commit_gate_lock_error(error: sqlx::Error, stream_id: &str, wait: Duration) -> replay::Error {
    if !crate::lock_wait::is_lock_not_available(&error) {
        return crate::db_error(error);
    }
    let limit = crate::lock_wait::limit_ms(wait);
    replay::Error::unavailable(format!(
        "waited {limit}ms for the commit gate's lock without getting it"
    ))
    .with_operation("store_events")
    .with_context("stream_id", stream_id)
    .with_context("stream_lock_wait_ms", limit)
}

type BoxedPostgresEventHandler<E> = Box<
    dyn for<'a> FnMut(
            &'a mut sqlx::PgConnection,
            &'a [PersistedEvent<E>],
        ) -> BoxFuture<'a, Result<(), replay::Error>>
        + Send
        + Sync,
>;

struct PostgresEventHandlerProjection<E>
where
    E: Event + DeserializeOwned + Send + Sync + 'static,
{
    name: String,
    version: i32,
    handler: BoxedPostgresEventHandler<E>,
}

impl<E> InlineProjection for PostgresEventHandlerProjection<E>
where
    E: Event + DeserializeOwned + Send + Sync + 'static,
{
    type Exec = sqlx::PgConnection;
    type Event = E;

    fn name(&self) -> &str {
        &self.name
    }

    fn version(&self) -> i32 {
        self.version
    }

    async fn init(&mut self, _conn: &mut Self::Exec) -> Result<(), replay::Error> {
        Ok(())
    }

    async fn handle(
        &mut self,
        conn: &mut Self::Exec,
        events: &[PersistedEvent<Self::Event>],
    ) -> Result<(), replay::Error> {
        (self.handler)(conn, events).await
    }
}

/// A registered inline projection, guarded by a mutex so its `&mut self`
/// `handle`/`init` methods can be driven through the shared (`&self`) store.
///
/// Its name and version are copied out at `build()`: they are fixed for the projection's
/// life, and the append path and the catch-up read them without taking the lock.
struct RegisteredProjection {
    name: String,
    version: i32,
    projection: Mutex<Box<ErasedPostgresProjection>>,
}

pub struct PostgresEventStore {
    pool: Pool<Postgres>,
    /// Builder-fixed, immutable set of inline projections. The `Vec` itself never
    /// changes after `build()`; each projection is individually locked while applied.
    projections: Arc<Vec<RegisteredProjection>>,
    /// How many appended events may be retained before they are flushed to the
    /// projections. Bounds the memory a streamed append holds; see
    /// [`resolve_projection_flush_size`].
    projection_flush_size: usize,
    /// How long a transaction of this store waits for a stream's row lock before the
    /// server abandons it. [`Duration::ZERO`] waits forever; see
    /// [`resolve_stream_lock_wait`].
    stream_lock_wait: Duration,
    /// How many events a bulk append commits per transaction; see
    /// [`resolve_bulk_segment_size`].
    bulk_segment_size: usize,
}

impl PostgresEventStore {
    pub fn new(pool: Pool<Postgres>) -> PostgresEventStore {
        PostgresEventStore {
            pool,
            projections: Arc::new(Vec::new()),
            projection_flush_size: resolve_projection_flush_size(None),
            stream_lock_wait: resolve_stream_lock_wait(None),
            bulk_segment_size: resolve_bulk_segment_size(None),
        }
    }

    /// Begin configuring a store with inline projections.
    ///
    /// Projections are registered on the builder and frozen by the builder's `build`,
    /// which runs their first-time `init` and records their version in the `projections` table.
    pub fn builder(pool: Pool<Postgres>) -> PostgresEventStoreBuilder {
        PostgresEventStoreBuilder {
            pool,
            projections: Vec::new(),
            projection_flush_size: None,
            stream_lock_wait: None,
            projection_catch_up_interval: None,
            bulk_segment_size: None,
        }
    }

    /// Accessor for the underlying connection pool (used by the policy runner to
    /// read the event feed and policy cursors).
    pub(crate) fn pool(&self) -> &Pool<Postgres> {
        &self.pool
    }

    /// Deprecated: a contiguous high-water-mark of the event log that stops at the
    /// first burned position.
    ///
    /// Returns the largest position `H` such that every `global_position` in
    /// `1..=H` is present in the `events` table. Returns `0` when the log is empty
    /// or its very first position has not yet committed.
    ///
    /// # Deprecated
    ///
    /// Do not use this as a stable cut of the log. It assumes every missing
    /// position is an append still in flight that will commit, and that is false:
    /// `global_position` comes from a sequence, `nextval` is not transactional, and
    /// an append that rolls back leaves a burned position no event will ever hold.
    /// The mark then **freezes at the first burned position** and never moves
    /// again, however many events commit after it (#259). It also scans the whole
    /// `events` table on every call.
    ///
    /// Nothing else in the library reads a burned position as anything but a
    /// number nobody holds (#195). For the supported ways to learn what changed,
    /// see the README's
    /// [stable-cut note](https://github.com/funkode-io/replay#monitoring-policy-status).
    ///
    /// This function will be removed in the release after 0.12.0.
    #[deprecated(
        since = "0.12.0",
        note = "freezes at the first burned global_position (#259); use an inline \
                projection or stream places (ADR-0026) instead, see the README. \
                Will be removed in the release after 0.12.0."
    )]
    pub async fn contiguous_high_water_mark(&self) -> Result<i64, replay::Error> {
        // Number the rows in global order: the first position whose row number
        // diverges from the value marks the first gap, so the contiguous prefix
        // ends at that row number minus one. A single scan over the numbered
        // rows yields both the first gap (a FILTERed MIN, NULL when there is
        // none) and the total row count; with no gaps every position lines up
        // and the prefix spans the whole table (COUNT(*)).
        let hwm: i64 = sqlx::query_scalar(
            "SELECT COALESCE( \
                 MIN(rn) FILTER (WHERE global_position <> rn) - 1, \
                 COUNT(*) \
             ) \
               FROM (SELECT global_position, \
                            ROW_NUMBER() OVER (ORDER BY global_position) AS rn \
                       FROM events) numbered",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(crate::db_error)?;

        Ok(hwm)
    }

    pub(crate) fn add_filters(query_builder: &mut QueryBuilder<Postgres>, filter: StreamFilter) {
        match filter {
            StreamFilter::All => {
                query_builder.push(" 1 = 1");
            }
            StreamFilter::WithStreamId(stream_id) => {
                query_builder
                    .push(" stream_id = ")
                    .push_bind(stream_id.to_string());
            }
            StreamFilter::ForStreamTypes(stream_types) => {
                query_builder.push(" stream_id IN (select id from streams where type IN (");

                let mut separated = query_builder.separated(", ");

                for stream_type in stream_types.clone().into_iter() {
                    separated.push_bind(stream_type);
                }

                separated.push_unseparated("))");
            }
            StreamFilter::WithMetadata(metadata) => {
                query_builder
                    .push(" metadata @> ")
                    .push_bind(metadata.to_json());
            }
            StreamFilter::AfterVersion(version) => {
                query_builder.push(" version > ").push_bind(version);
            }
            StreamFilter::UpToVersion(version) => {
                query_builder.push(" version <= ").push_bind(version);
            }
            StreamFilter::CreatedAfter(timestamp) => {
                query_builder.push(" created > ").push_bind(timestamp);
            }
            StreamFilter::CreatedBefore(timestamp) => {
                query_builder.push(" created <= ").push_bind(timestamp);
            }
            StreamFilter::WithAggregateVersion(v) => match v {
                None => {
                    query_builder.push(" aggregate_version IS NULL");
                }
                Some(version) => {
                    query_builder
                        .push(" aggregate_version = ")
                        .push_bind(version);
                }
            },
            StreamFilter::CompactedSnapshot(compacted_snapshot) => {
                query_builder
                    .push(" compacted_snapshot = ")
                    .push_bind(compacted_snapshot);
            }
            StreamFilter::And(left, right) => {
                query_builder.push(" (");
                Self::add_filters(query_builder, *left);
                query_builder.push(")");

                query_builder.push(" AND ");

                query_builder.push(" (");
                Self::add_filters(query_builder, *right);
                query_builder.push(")");
            }
            StreamFilter::Or(left, right) => {
                query_builder.push(" (");
                Self::add_filters(query_builder, *left);
                query_builder.push(")");

                query_builder.push(" OR ");

                query_builder.push(" (");
                Self::add_filters(query_builder, *right);
                query_builder.push(")");
            }
            StreamFilter::Not(filter) => {
                query_builder.push(" NOT (");
                Self::add_filters(query_builder, *filter);
                query_builder.push(")");
            }
        }
    }
}

/// Builder for a [`PostgresEventStore`] with inline projections.
///
/// Register projections with [`register`](Self::register), then call
/// [`build`](Self::build) to run first-time `init` and freeze the registry, or
/// [`plan`](Self::plan) to learn what `build` would do without doing it.
pub struct PostgresEventStoreBuilder {
    pool: Pool<Postgres>,
    projections: Vec<Box<ErasedPostgresProjection>>,
    projection_flush_size: Option<usize>,
    stream_lock_wait: Option<Duration>,
    projection_catch_up_interval: Option<Duration>,
    bulk_segment_size: Option<usize>,
}

impl PostgresEventStoreBuilder {
    /// Cap how many appended events are held before being flushed to the registered
    /// inline projections, inside the append transaction.
    ///
    /// Overrides the `REPLAY_PROJECTION_FLUSH_SIZE` env var and the built-in default of
    /// 500. Values below 1 are clamped to 1, so a flush always makes progress.
    ///
    /// The same size bounds the history replayed by [`build`](Self::build) on first
    /// registration or version drift: it is paged through in chunks of this many events.
    pub fn projection_flush_size(mut self, events: usize) -> Self {
        self.projection_flush_size = Some(events);
        self
    }

    /// Cap how many events a bulk append commits per transaction
    /// ([ADR-0034](https://github.com/funkode-io/replay/blob/main/docs/adr/0034-a-bulk-append-reaches-policies-through-a-work-queue.md)).
    ///
    /// [`Cqrs::execute_bulk`](crate::Cqrs::execute_bulk) commits its events in segments of
    /// this many, each one transaction holding the segment's events, their inline-projection
    /// rows and their bulk work. A segment is what a bulk holds at once: what it retains in
    /// memory, how long it holds the stream row and the commit stamp every online consumer
    /// and projection catch-up waits behind, and what a failure rolls back.
    ///
    /// Overrides the `REPLAY_BULK_SEGMENT_SIZE` env var and the built-in default of 1000.
    /// Values below 1 are clamped to 1. An online append is one transaction whatever this
    /// is set to.
    pub fn bulk_segment_size(mut self, events: usize) -> Self {
        self.bulk_segment_size = Some(events);
        self
    }

    /// Bound how long this store's transactions wait for a stream's row lock.
    ///
    /// The append transaction and `compact` take the same row, and a wait that exceeds
    /// this fails on the server — which is what ends the transaction and returns its
    /// connection to the pool, rather than stranding it until whoever holds the row is
    /// done ([ADR-0022](https://github.com/funkode-io/replay/blob/main/docs/adr/0022-a-stream-lock-wait-is-bounded-on-the-server.md)).
    ///
    /// Overrides `REPLAY_STREAM_LOCK_WAIT_MS` and the built-in default of 30s.
    /// [`Duration::ZERO`] disables the bound and waits forever, which is the behaviour
    /// this replaced, and a wait beyond what PostgreSQL's `lock_timeout` can express
    /// (about 24.8 days) is clamped to that ceiling. The lower bound on a useful value
    /// is the longest *honest* hold, and in this library that is `compact`: it holds the
    /// row for a fold over the whole stream, so a value below that parks work that was
    /// only slow.
    pub fn stream_lock_wait(mut self, wait: Duration) -> Self {
        self.stream_lock_wait = Some(wait);
        self
    }

    /// How often a background task catches every registered projection up on the events
    /// of transactions that did not apply it — appends from a process that has not
    /// registered it, or runs an older version of it, as in a rolling deploy
    /// ([ADR-0032](https://github.com/funkode-io/replay/blob/main/docs/adr/0032-an-inline-projection-catches-up-on-transactions-that-did-not-apply-it.md)).
    ///
    /// Overrides `REPLAY_PROJECTION_CATCH_UP_SECS` and the built-in default of 60s.
    /// [`Duration::ZERO`] disables the task; [`build`](Self::build) still catches up at
    /// startup, and [`PostgresEventStore::catch_up_projections`] still runs on demand. The
    /// first round runs one interval after `build`, and the task stops once every clone of
    /// the store is dropped.
    pub fn projection_catch_up_interval(mut self, interval: Duration) -> Self {
        self.projection_catch_up_interval = Some(interval);
        self
    }
    /// Register a new Postgres inline projection.
    ///
    /// This helper makes the Postgres-specific intent explicit at call sites.
    pub fn register_new_postgres_inline_projection<P>(self, projection: P) -> Self
    where
        P: PostgresInlineProjection + 'static,
    {
        self.register(projection)
    }

    /// Register a Postgres inline projection by providing only the event handler.
    ///
    /// This is the low-ceremony path for the common case where the projection's
    /// table/indexes are created by normal SQL migrations and the runtime work is
    /// simply "execute some SQL for each batch of events". `init` is a no-op.
    pub fn register_postgres_event_handler<E, H>(
        self,
        name: impl Into<String>,
        version: i32,
        handler: H,
    ) -> Self
    where
        E: Event + DeserializeOwned + Send + Sync + 'static,
        H: for<'a> FnMut(
                &'a mut sqlx::PgConnection,
                &'a [PersistedEvent<E>],
            ) -> BoxFuture<'a, Result<(), replay::Error>>
            + Send
            + Sync
            + 'static,
    {
        self.register(PostgresEventHandlerProjection {
            name: name.into(),
            version,
            handler: Box::new(handler),
        })
    }

    /// Register an inline projection.
    pub fn register<P>(mut self, projection: P) -> Self
    where
        P: InlineProjection<Exec = sqlx::PgConnection> + 'static,
    {
        self.projections.push(Box::new(projection));
        self
    }

    /// Report what [`build`](Self::build) would do to each registered projection, without
    /// doing it: a dry run of `build`.
    ///
    /// For each projection, in registration order, the plan gives its name, the version
    /// the registry stores for it (if any), its code
    /// [`version`](InlineProjection::version) and the [`PlannedAction`] `build` would
    /// take — exactly `build`'s four branches, decided by the same comparison:
    /// [`Init`](PlannedAction::Init) (first registration),
    /// [`Rebuild`](PlannedAction::Rebuild) (`stored < code`),
    /// [`Current`](PlannedAction::Current) (`stored == code`, catch-up only) and
    /// [`Refuse`](PlannedAction::Refuse) (`stored > code`, `build` would return an error).
    /// [`BuildPlan::needs_build`] is `true` when any projection would be initialised or
    /// rebuilt.
    ///
    /// It is one `SELECT` in a `READ ONLY` transaction: it writes nothing, takes no
    /// advisory lock and runs no `init`, `reset` or `handle`, so it is safe to run from a
    /// separate process — a deploy job deciding whether a release needs a maintenance
    /// window — while the old release is serving. The builder is left as it was, so the
    /// same builder can go on to `build`.
    ///
    /// Registrations are planned in order, as `build` runs them: a name registered twice
    /// is planned against the version its first registration would record.
    ///
    /// The plan is what the registry says when it is read. A `build` that runs after
    /// another process has built the same projections finds them current.
    pub async fn plan(&self) -> Result<BuildPlan, replay::Error> {
        self.planned(false).await
    }

    /// [`plan`](Self::plan), plus, for every [`Current`](PlannedAction::Current)
    /// projection, the events a catch-up would apply now
    /// ([`owed_events`](PlannedProjection::owed_events), funkode-io/replay#345).
    ///
    /// The count is the predicate a catch-up pages through — committed at or above the
    /// projection's catch-up horizon, visible in the plan's snapshot, of a declared event
    /// type, from a transaction that did not apply this version itself — so it is what
    /// [`PostgresEventStore::catch_up_projections`] then applies. A row without a horizon
    /// for its version reports [`NoHorizon`](crate::OwedEvents::NoHorizon): the next
    /// catch-up adopts the log and applies nothing. `Init`, `Rebuild` and `Refuse` entries
    /// are not counted.
    ///
    /// Like `plan`, it writes nothing and takes no advisory lock: a nightly check can ask
    /// it from a separate process while the release serves. Everything is read under one
    /// `REPEATABLE READ`, `READ ONLY` snapshot, and what comes back is one scalar per
    /// registered projection. The read cost is the catch-up's: it grows with the gap since
    /// each projection's last seal — with the background task disabled, since the last
    /// `build()` or on-demand catch-up — rather than with the log.
    pub async fn plan_with_owed_events(&self) -> Result<BuildPlan, replay::Error> {
        self.planned(true).await
    }

    /// The plan, counting what each `Current` projection owes when `count_owed`.
    async fn planned(&self, count_owed: bool) -> Result<BuildPlan, replay::Error> {
        if self.projections.is_empty() {
            return Ok(BuildPlan::new(Vec::new()));
        }

        let operation = if count_owed {
            "plan_with_owed_events"
        } else {
            "plan"
        };
        let names: Vec<&str> = self.projections.iter().map(|p| p.name()).collect();

        // One snapshot for the registry, the cut and every count, so a count is of the
        // gap the registry row's horizon describes; and a single statement for `plan`.
        let mut tx = self.pool.begin().await.map_err(crate::db_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(crate::db_error)?;
        // Bounded by the registered names: at most one row per projection the caller
        // registered. The horizon is read as a catch-up reads it: only for the version it
        // was sealed at (migration 0038).
        let stored: Vec<(String, i32, Option<String>)> = sqlx::query_as(
            "SELECT name, version, \
                    CASE WHEN caught_up_version = version THEN caught_up_below::text END \
               FROM projections WHERE name = ANY($1)",
        )
        .bind(&names)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| crate::db_error(e).with_operation(operation))?;
        let cut = if count_owed {
            Some(Cut::current(&mut tx).await?)
        } else {
            None
        };

        // Walk the registrations in order, as `build` does. `build` reads the registry
        // after its own earlier writes, so a name registered twice sees the version the
        // first registration recorded: carry each Init or Rebuild forward the same way.
        let mut versions: Vec<(&str, i32)> = stored
            .iter()
            .map(|(name, version, _)| (name.as_str(), *version))
            .collect();
        let mut planned = Vec::with_capacity(self.projections.len());
        for projection in &self.projections {
            let name = projection.name();
            let code = projection.version();
            let entry = versions.iter().position(|(stored, _)| *stored == name);
            let mut step = PlannedProjection::new(
                name.to_string(),
                entry.map(|index| versions[index].1),
                code,
            );
            if step.action().is_build() {
                match entry {
                    Some(index) => versions[index].1 = code,
                    None => versions.push((name, code)),
                }
            }
            if let (Some(cut), PlannedAction::Current) = (&cut, step.action()) {
                // The horizon of the row as the registry holds it, for the code version: a
                // row another registration of the same name would first build has none.
                let horizon = stored
                    .iter()
                    .find(|(stored, version, _)| stored == name && *version == code)
                    .and_then(|(_, _, horizon)| horizon.as_deref());
                let owed = match horizon {
                    Some(horizon) => OwedEvents::Count(
                        catch_up::count_owed(
                            &mut tx,
                            name,
                            code,
                            projection.event_types().as_deref(),
                            cut,
                            horizon,
                        )
                        .await
                        .map_err(|e| {
                            e.with_operation(operation)
                                .with_context("projection", name.to_string())
                        })?,
                    ),
                    None => OwedEvents::NoHorizon,
                };
                step = step.with_owed_events(owed);
            }
            planned.push(step);
        }
        tx.commit().await.map_err(crate::db_error)?;

        Ok(BuildPlan::new(planned))
    }

    /// Reset what a logical restore carried over from another cluster: once, after
    /// `pg_restore`, after the migrations have run and before the first append or
    /// [`build`](Self::build).
    ///
    /// Transaction ids are cluster-local, and a `pg_dump`/`pg_restore` carries three things
    /// that name the old cluster's: every event's commit stamp, every inline projection's
    /// catch-up horizon and the applied marks above it. The new cluster's counter may not
    /// have reached them yet, or may hand them out again; a restored stamp ahead of the
    /// counter is invisible to the adoption snapshot and would be caught up — applied again
    /// — once the counter reaches it
    /// ([ADR-0032](https://github.com/funkode-io/replay/blob/main/docs/adr/0032-an-inline-projection-catches-up-on-transactions-that-did-not-apply-it.md)).
    /// So, in one transaction, this gives every event the pre-stamp sentinel (`0`, what
    /// events written before migration 0018 carry, ordering before every real id), clears
    /// `caught_up_below` and `caught_up_version` on every registry row, and deletes every
    /// applied mark. The next `build()` or catch-up adopts the restored log as it stands.
    /// The [`RestoreReport`] says how many of each it changed. A second call before the
    /// first `build()` or append finds nothing and reports zeros, never an error. Never
    /// call it on a store that has been live since the restore: the statements cannot tell
    /// the old cluster's ids from the new one's, so the live stamps and horizons would be
    /// reset too, and an event a catch-up still owed would be adopted without being
    /// applied.
    ///
    /// Policies need nothing beyond this call: no Policy row names a transaction of the old
    /// cluster (why is in the README, under
    /// [Rolling deploys](https://github.com/funkode-io/replay/blob/main/README.md#rolling-deploys-catching-up-on-appends-that-did-not-apply-it)).
    /// The restamp itself is required for the bulk lane: a bulk append finds its own events
    /// by commit stamp, so a restored stamp the new counter hands out again would queue the
    /// old cluster's events for every bulk Policy.
    ///
    /// Adoption applies nothing, so a gap the backup still held is not caught up: take the
    /// backup with writers quiesced after a [`catch_up_projections`](PostgresEventStore::catch_up_projections)
    /// has returned, or bump each projection's version after the restore so `build()`
    /// rebuilds it. A physical restore or a replica promotion keeps the counter and needs
    /// nothing.
    ///
    /// Needs no registered projection: the registry is reset by its rows, whatever the
    /// code registers. It takes the registry lock and every registered projection's lock,
    /// so a `build()` or a catch-up that is running queues it rather than racing it; the
    /// wait is bounded by [`stream_lock_wait`](Self::stream_lock_wait) and a wait that runs
    /// out is [`Unavailable`](replay::ErrorKind::Unavailable), with nothing changed.
    ///
    /// Requires migration 0038. On a schema without it — a dump taken before that
    /// migration, restored and not yet migrated — the call fails with
    /// [`InvalidInput`](replay::ErrorKind::InvalidInput), telling the operator to run the
    /// migrations first and call again, and changes nothing: it does not reset what it can
    /// and skip the rest, since `build()` needs the migration anyway. A retry does not
    /// help, which is what sets it apart from the lock wait above.
    ///
    /// Three set-based statements, each reporting its row count; no row is read into the
    /// process. The restamp rewrites every event row once, which is the cost the operator
    /// pays for the restore.
    pub async fn reset_after_logical_restore(&self) -> Result<RestoreReport, replay::Error> {
        const OPERATION: &str = "reset_after_logical_restore";
        let failed = |error: sqlx::Error| crate::db_error(error).with_operation(OPERATION);

        let mut tx = begin_maintenance(&self.pool, resolve_stream_lock_wait(self.stream_lock_wait))
            .await
            .map_err(failed)?;

        if !restore::schema_has_catch_up(&mut tx)
            .await
            .map_err(failed)?
        {
            return Err(replay::Error::invalid_input(
                "the schema is behind migration 0038, which adds the catch-up horizon and \
                 the applied marks: run the migrations first, then call \
                 reset_after_logical_restore() again",
            )
            .with_operation(OPERATION)
            .with_context("migration", "0038"));
        }

        // The registry exclusively, then every projection in it: the order a build and a
        // deletion take them in, so the call queues behind either rather than deadlocking.
        catch_up::lock_every_registered(&mut tx).await?;

        let events_restamped = restore::restamp_events(&mut tx).await.map_err(failed)?;
        let projections_cleared = restore::clear_horizons(&mut tx).await.map_err(failed)?;
        let applied_marks_dropped = restore::drop_marks(&mut tx).await.map_err(failed)?;
        tx.commit().await.map_err(failed)?;

        Ok(RestoreReport {
            events_restamped,
            projections_cleared,
            applied_marks_dropped,
        })
    }

    /// Run setup for the registered projections and freeze the store.
    ///
    /// For each projection, compares the stored registry version against the code
    /// [`version`](InlineProjection::version):
    /// - **First registration** (no stored version): run `init`, replay matching history
    ///   through `handle` so the new projection catches up to the existing backlog, then
    ///   record the version **last**, all in the same transaction.
    /// - **Drift** (`stored < code`): `reset` the view, replay matching history through
    ///   `handle`, then update the stored version **last**, all in the same transaction so
    ///   a crash mid-rebuild never marks a half-built view as current.
    /// - **Catch-up** (`stored == code`): no reset and no replay; apply only the events of
    ///   transactions that did not apply this projection themselves — appends from a
    ///   process that had not registered it, or ran another version of it.
    /// - **Guard** (`stored > code`): return a hard error and refuse to start, so a
    ///   rolled-back/older deploy can't corrupt a view built by newer code.
    ///
    /// Emits startup logs across the lifecycle (init, drift detection, reset, replay) so
    /// operators can see what happens at startup.
    ///
    /// Replay is chunked: the history is paged through
    /// [`projection_flush_size`](Self::projection_flush_size) events at a time, all inside
    /// the one transaction, so what a rebuild holds scales with the chunk rather than with
    /// the log. That transaction runs at `REPEATABLE READ`, so every page reads the one
    /// snapshot the build started from.
    ///
    /// **An append committed after that snapshot is caught up later, not lost.** Every
    /// path records what it applied against a transaction-safe horizon, and the next
    /// catch-up — the background task's first round, one
    /// [`projection_catch_up_interval`](Self::projection_catch_up_interval) after `build`,
    /// or [`PostgresEventStore::catch_up_projections`] — applies whatever the snapshot
    /// could not see
    /// ([ADR-0032](https://github.com/funkode-io/replay/blob/main/docs/adr/0032-an-inline-projection-catches-up-on-transactions-that-did-not-apply-it.md)).
    ///
    /// `build` takes each registered projection's advisory lock before its snapshot, so
    /// two processes building the same projection queue rather than racing, and a catch-up
    /// never runs under a rebuild.
    ///
    /// Requires migration 0038.
    pub async fn build(self) -> Result<PostgresEventStore, replay::Error> {
        // The same tunable that bounds an append's flush bounds a rebuild's replay: both
        // are "events held before they are handed to `handle`", and a deployment that has
        // sized one has sized the other.
        let chunk_size = resolve_projection_flush_size(self.projection_flush_size);
        let stream_lock_wait = resolve_stream_lock_wait(self.stream_lock_wait);
        let catch_up_interval =
            catch_up::resolve_catch_up_interval(self.projection_catch_up_interval);

        let (registered, current) = if self.projections.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            Self::set_up(&self.pool, self.projections, chunk_size).await?
        };

        let store = PostgresEventStore {
            pool: self.pool,
            projections: Arc::new(registered),
            projection_flush_size: chunk_size,
            stream_lock_wait,
            bulk_segment_size: resolve_bulk_segment_size(self.bulk_segment_size),
        };

        // Catch up the projections that were already current, each in a READ COMMITTED
        // transaction of its own. Not in the build transaction: there a view row a live
        // append of another process also writes would end the build on a serialization
        // failure — a startup that fails for as long as the rolling deploy keeps writing.
        for index in current {
            store.catch_up_one(&store.projections[index], true).await?;
        }

        if !store.projections.is_empty() && !catch_up_interval.is_zero() {
            store.spawn_catch_up_task(catch_up_interval);
        }

        Ok(store)
    }

    /// Lock, then init or rebuild every projection that needs it in one `REPEATABLE READ`
    /// transaction, on a connection of its own. Returns the registry, and the indexes of
    /// the projections that were already current, which owe a catch-up instead.
    async fn set_up(
        pool: &Pool<Postgres>,
        projections: Vec<Box<ErasedPostgresProjection>>,
        chunk_size: usize,
    ) -> Result<(Vec<RegisteredProjection>, Vec<usize>), replay::Error> {
        let names: Vec<String> = projections.iter().map(|p| p.name().to_string()).collect();

        // The locks are taken for the session, before the transaction exists: a
        // transaction-scoped lock is taken by a statement, and under REPEATABLE READ the
        // first statement fixes the snapshot — one that would predate a catch-up that
        // committed while this build waited. This connection is closed rather than
        // returned to the pool, so the locks go with it on every path, cancellation
        // included; on success they are released first so nobody waits on the close.
        let mut conn = pool.acquire().await.map_err(crate::db_error)?;
        conn.close_on_drop();
        catch_up::lock_for_build(&mut conn, &names).await?;

        let registered = Self::set_up_locked(&mut conn, projections, chunk_size).await?;

        catch_up::unlock_after_build(&mut conn).await?;
        Ok(registered)
    }

    async fn set_up_locked(
        conn: &mut sqlx::PgConnection,
        projections: Vec<Box<ErasedPostgresProjection>>,
        chunk_size: usize,
    ) -> Result<(Vec<RegisteredProjection>, Vec<usize>), replay::Error> {
        let mut tx = sqlx::Connection::begin(conn)
            .await
            .map_err(crate::db_error)?;

        // Pin one snapshot for the whole build. A chunked replay reads the history over
        // many statements, and the default READ COMMITTED gives each statement a fresh
        // snapshot — so an append committed mid-rebuild would be folded into the replay of
        // a history it was never part of, or skipped if its key sorts behind the cursor.
        // REPEATABLE READ makes every page read the snapshot the replay started from.
        // Postgres requires this before the transaction's first query.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx)
            .await
            .map_err(crate::db_error)?;

        // The transaction's snapshot: what every projection below is built to, and whose
        // `xmin` becomes its horizon.
        let cut = Cut::current(&mut tx).await?;

        let mut registered: Vec<RegisteredProjection> = Vec::with_capacity(projections.len());
        let mut current: Vec<usize> = Vec::new();

        for mut projection in projections {
            let name = projection.name().to_string();
            let stored: Option<i32> =
                sqlx::query_scalar("SELECT version FROM projections WHERE name = $1")
                    .bind(&name)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(crate::db_error)?;

            let code = projection.version();

            // The one comparison `plan` reports too, so the dry run cannot disagree. Only
            // `Init` has no stored version, so the others read it as a plain number.
            let action = PlannedAction::decide(stored, code);
            let stored = stored.unwrap_or_default();
            match action {
                // First-time registration: create the view, replay existing history so the
                // new projection catches up to the backlog, then record the version LAST so a
                // crash mid-replay never marks a half-built view as current.
                PlannedAction::Init => {
                    tracing::info!(
                        projection = %name,
                        version = code,
                        "inline projection first-time registration: running init"
                    );

                    projection.init(&mut tx).await?;

                    // Replay matching history through the projection so a projection added to
                    // a store that already contains events catches up to the full backlog
                    // (not just events appended after registration). The projection's
                    // stream_filter and event_types narrow which events are scanned;
                    // compaction snapshots are never replayed (funkode-io/replay#274).
                    let replayed = catch_up::apply_pages(
                        &mut tx,
                        &mut *projection,
                        chunk_size,
                        &cut,
                        Scope::History,
                    )
                    .await?;
                    tracing::info!(
                        projection = %name,
                        events = replayed,
                        "inline projection replay: applied history for new projection"
                    );

                    sqlx::query("INSERT INTO projections (name, version) VALUES ($1, $2)")
                        .bind(&name)
                        .bind(code)
                        .execute(&mut *tx)
                        .await
                        .map_err(crate::db_error)?;
                    catch_up::seal(&mut tx, &name, code, &cut).await?;
                }
                // Version drift: the code is newer than the stored view. Reset and rebuild
                // from history, then record the new version LAST so a crash mid-rebuild
                // never marks a half-built view as current.
                PlannedAction::Rebuild => {
                    tracing::info!(
                        projection = %name,
                        stored,
                        code,
                        "inline projection version drift detected: rebuilding"
                    );

                    tracing::info!(projection = %name, "inline projection reset: clearing view");
                    projection.reset(&mut tx).await?;

                    // Replay matching history through the projection. The projection's
                    // stream_filter and event_types narrow which events are scanned;
                    // compaction snapshots are never replayed (funkode-io/replay#274).
                    let replayed = catch_up::apply_pages(
                        &mut tx,
                        &mut *projection,
                        chunk_size,
                        &cut,
                        Scope::History,
                    )
                    .await?;
                    tracing::info!(
                        projection = %name,
                        events = replayed,
                        "inline projection replay: applied history"
                    );

                    sqlx::query("UPDATE projections SET version = $2 WHERE name = $1")
                        .bind(&name)
                        .bind(code)
                        .execute(&mut *tx)
                        .await
                        .map_err(crate::db_error)?;
                    catch_up::seal(&mut tx, &name, code, &cut).await?;
                }
                // Stored version is newer than the code: refuse to start. A rolled-back or
                // older deploy must not run against a view built by newer code.
                PlannedAction::Refuse => {
                    return Err(replay::Error::invalid_input(
                        "inline projection stored version is newer than code version",
                    )
                    .with_operation("build")
                    .with_context("projection", name)
                    .with_context("stored_version", stored)
                    .with_context("code_version", code));
                }
                // stored == code: no reset and no replay here. What transactions that did
                // not apply this projection appended is caught up once the build commits.
                PlannedAction::Current => {
                    current.push(registered.len());
                }
            }

            registered.push(RegisteredProjection {
                name,
                version: code,
                projection: Mutex::new(projection),
            });
        }

        tx.commit().await.map_err(crate::db_error)?;

        Ok((registered, current))
    }
}

impl PostgresEventStore {
    /// List existing stream ids of every type within `scope`, ordered by the
    /// `streams.id` collation, strictly after `after` (`None` starts at the beginning).
    ///
    /// Use [`crate::StreamScope::within`] to find all streams under a scoped URN,
    /// including nested scopes, without needing a read model for every stream type.
    /// Matching is literal and case-sensitive, including `%`, `_` and `\`.
    /// Unlike the compaction listing, this includes unchanged and compacted streams.
    ///
    /// Reads use short keyset queries of at most 256 ids, releasing the connection
    /// before yielding. Callers choose a page with `.take(n)` and resume with the last
    /// id they received, even if that id has since been deleted.
    /// No current index serves a suffix filter (nor a `LIKE` prefix under a non-C
    /// collation). Each query scans forward from the cursor until 256 matches or
    /// the end: the chunk bounds returned ids, not rows examined for a sparse scope.
    ///
    /// This is not a snapshot or an atomic scope deletion: concurrent inserts behind
    /// the cursor may be missed, and ids already read may be deleted. Coordinate
    /// writers when using this listing with [`Self::delete_streams`] for a hard delete.
    pub fn stream_ids(
        &self,
        scope: crate::StreamScope,
        after: Option<Urn>,
    ) -> impl futures::Stream<Item = Result<Urn, replay::Error>> + Send + 'static {
        let pool = self.pool.clone();
        async_stream::try_stream! {
            const CHUNK_SIZE: usize = 256;
            let mut cursor = after.map(|id| id.to_string());
            loop {
                let mut query: QueryBuilder<Postgres> =
                    QueryBuilder::new("SELECT id FROM streams WHERE TRUE");
                if let Some(after) = &cursor {
                    query.push(" AND id > ").push_bind(after);
                }
                if let Some(pattern) = scope.like_pattern() {
                    query.push(" AND id LIKE ").push_bind(pattern).push(" ESCAPE '\\'");
                }
                query.push(" ORDER BY id LIMIT ").push_bind(CHUNK_SIZE as i64);
                // Bounded by CHUNK_SIZE; no connection or snapshot lives across a yield.
                let ids: Vec<String> = query.build_query_scalar()
                    .fetch_all(&pool)
                    .await
                    .map_err(|error| crate::db_error(error)
                        .with_operation("stream_ids")
                        .with_context("scope", format!("{scope:?}")))?;
                let last_chunk = ids.len() < CHUNK_SIZE;
                let next_cursor = ids.last().cloned();
                for id in ids {
                    yield crate::error::stored_stream_id(&id, "stream_ids")?;
                }
                if last_chunk {
                    break;
                }
                cursor = next_cursor;
            }
        }
    }

    /// Apply the just-appended events to every registered inline projection, inside the
    /// store's open transaction.
    ///
    /// Each projection is locked individually and routes the batch by deserialize-or-skip;
    /// any projection error propagates and rolls back the whole append.
    async fn apply_projections(
        &self,
        conn: &mut sqlx::PgConnection,
        events: &[PersistedEvent<Value>],
    ) -> Result<(), replay::Error> {
        if events.is_empty() {
            return Ok(());
        }

        for registered in self.projections.iter() {
            let mut projection = registered.projection.lock().await;
            projection.handle(&mut *conn, events).await?;
        }

        Ok(())
    }

    /// Record, in the append transaction, that it applied every registered projection, so
    /// a catch-up does not read its events again (ADR-0032). Every one, not only those an
    /// event matched: each was offered the whole append, and an unmarked append would be
    /// read again by the next catch-up for nothing.
    async fn mark_applied(&self, conn: &mut sqlx::PgConnection) -> Result<(), replay::Error> {
        // Bounded by the registry, which `build` fixed: never by the append.
        let (names, versions): (Vec<&str>, Vec<i32>) = self
            .projections
            .iter()
            .map(|registered| (registered.name.as_str(), registered.version))
            .unzip();
        catch_up::mark_applied_by_append(conn, &names, &versions).await
    }

    /// Catch every registered inline projection up on the events of transactions that did
    /// not apply it, and return how many events were read.
    ///
    /// Those are appends from a process that had not registered the projection, or ran
    /// another version of it — a rolling deploy — and appends committed while `build`
    /// replayed. Each projection is caught up in a transaction of its own, under its
    /// advisory lock, which this call waits for; a projection whose stored version is not
    /// this process's code version is skipped, because its view belongs to another
    /// version. An event is applied once per projection version however many processes
    /// catch up
    /// ([ADR-0032](https://github.com/funkode-io/replay/blob/main/docs/adr/0032-an-inline-projection-catches-up-on-transactions-that-did-not-apply-it.md)).
    ///
    /// The background task started by `build` calls the same thing on a cadence
    /// (`PostgresEventStoreBuilder::projection_catch_up_interval`),
    /// skipping a projection another process is already catching up; call this when you
    /// need the views current now, or when that task is disabled.
    ///
    /// A failing `handle` rolls back that projection's catch-up and is returned.
    pub async fn catch_up_projections(&self) -> Result<u64, replay::Error> {
        let mut read = 0;
        for registered in self.projections.iter() {
            read += self.catch_up_one(registered, true).await?;
        }
        Ok(read)
    }

    /// Wait until every append that asked its commit gate before this call began has
    /// committed or rolled back.
    ///
    /// The second half of switching a rule on, such as maintenance mode
    /// ([ADR-0035](https://github.com/funkode-io/replay/blob/main/docs/adr/0035-a-command-passes-through-middleware-before-it-runs-and-before-it-commits.md)):
    /// commit the flag a [command middleware](crate::CommandMiddleware) reads in
    /// `before_commit`, then call this. When it returns, no append that checked the old
    /// flag can still commit, and every later append checks the new one — provided the
    /// middleware reads the flag as it is, not from a cache.
    ///
    /// It covers appends through a [`Cqrs`](crate::Cqrs) with middleware, in this process
    /// or any other on the same database. A direct append and a `Cqrs` without middleware
    /// ask no gate, take no lock and are not waited for.
    ///
    /// It waits for as long as the slowest of those appends takes, and while it waits, new
    /// ones queue behind it, each for at most the stream lock wait (`stream_lock_wait` on
    /// the [builder](PostgresEventStore::builder)) before it fails as
    /// [`replay::ErrorKind::Unavailable`]. It is meant for a switch, not a request path.
    ///
    /// Each attempt at the lock is bounded on the server by that same stream lock wait (the
    /// default 30s when it is zero) and retried until it succeeds: cancelling this future sends Postgres nothing, so an
    /// unbounded wait abandoned by a dropped call would hold a pool connection, and queue
    /// every gated append behind it, for as long as the appends in flight last (ADR-0022).
    /// Dropped, it leaves at most one bounded wait behind.
    pub async fn await_in_flight_commits(&self) -> Result<(), replay::Error> {
        // Retrying is safe: whenever the lock is taken, every append that held it shared
        // before then has ended, and every append that takes it later asks its gate after
        // the caller's flag was committed.
        while !self.try_await_in_flight_commits().await? {}
        Ok(())
    }

    /// One bounded attempt at [`await_in_flight_commits`](Self::await_in_flight_commits):
    /// `false` when the stream lock wait ran out first.
    async fn try_await_in_flight_commits(&self) -> Result<bool, replay::Error> {
        // Exclusive, and transaction-scoped so the lock is gone with the commit.
        let mut transaction = self.pool.begin().await.map_err(crate::db_error)?;
        crate::lock_wait::bound(&mut transaction, await_attempt_wait(self.stream_lock_wait))
            .await
            .map_err(crate::db_error)?;
        match sqlx::query("SELECT pg_advisory_xact_lock($1, 0)")
            .bind(COMMIT_GATE_LOCK_CLASS)
            .execute(&mut *transaction)
            .await
        {
            Ok(_) => {}
            Err(error) if crate::lock_wait::is_lock_not_available(&error) => return Ok(false),
            Err(error) => {
                return Err(crate::db_error(error).with_operation("await_in_flight_commits"))
            }
        }
        transaction.commit().await.map_err(crate::db_error)?;
        Ok(true)
    }

    /// Delete `stream_ids` for good, with everything this library keeps about them, and
    /// let the caller delete its own read-model rows in the same transaction.
    ///
    /// For a stream that is to be gone rather than merely closed — a catalog entry
    /// hard-deleted, whose id may be taken again by a stream created later under the same
    /// name. In one transaction, it deletes:
    ///
    /// - the streams and every one of their events, archived compaction versions included;
    /// - every Policy's place in them, so a stream recreated under one of these ids is
    ///   delivered from its first event rather than skipped up to where the Policy had got
    ///   in the old one;
    /// - every dead letter parked for one of their events, deleted rather than archived: a
    ///   deletion is a cleanup, and a dead letter whose event is gone can never be retried.
    ///   The archive of dead letters that already left the active set is not touched. A
    ///   dead letter *addressed to* one of these streams by an event of another
    ///   is left, since its trigger is still there.
    ///
    /// Only streams that exist when the deletion locks them are deleted: an id that names no
    /// stream locks nothing, so a stream created under it while the deletion runs is left
    /// whole. Before any of the deletes it runs `read_models` on the same connection, with
    /// the ids it locked, in the order they were asked for, while the streams and their
    /// events can still be read, so a read model keyed by something
    /// in them can find its rows. An inline projection cannot see a delete — it is handed
    /// events, and a deletion is not one — so its rows, and any other read model the caller
    /// keeps, are the caller's to delete there. An `Err` from it, or from any step, rolls
    /// the whole deletion back and is returned. A caller with no read model passes a closure
    /// that returns `Ok(())`.
    ///
    /// The deletion waits for an append to one of these streams that is in flight, and an
    /// append that starts after it waits and then creates the stream anew. A running Policy
    /// writes no place and parks no dead letter for an event the deletion has taken. It
    /// takes the lock of every inline projection in the registry, whichever process
    /// registered it, and waits for every `build` in progress, a first registration
    /// included, so a catch-up or a rebuild never writes rows for these events after
    /// `read_models` has deleted them. Every lock wait of the transaction — `read_models`'
    /// own statements included — is bounded by the stream lock wait (`stream_lock_wait`
    /// on the [builder](PostgresEventStore::builder)), and one that runs
    /// out is [`replay::ErrorKind::Unavailable`], to be retried.
    ///
    /// Nothing that refers to these streams by the transactions that wrote them is touched:
    /// a transaction id is never reused, so an inline projection's applied marks for them
    /// match nothing a recreated stream writes, and are cleared as its catch-up horizon
    /// moves past them
    /// ([ADR-0033](https://github.com/funkode-io/replay/blob/main/docs/adr/0033-a-deleted-stream-takes-what-replay-keeps-about-it.md)).
    ///
    /// An empty set returns at once without calling `read_models`; a set naming no stream
    /// calls it with an empty slice and deletes nothing.
    ///
    /// **Call it only once every process runs this release.** A Policy runner of an earlier
    /// release does not wait for a deletion, and can write a place or park a dead letter
    /// for a stream after it; an earlier release's first registration of an inline
    /// projection does not either, and can write view rows for it. Upgrade, or stop, every
    /// process that runs Policies or registers inline projections before the first call.
    pub async fn delete_streams<F>(
        &self,
        stream_ids: &[Urn],
        read_models: F,
    ) -> Result<DeletedStreams, replay::Error>
    where
        F: for<'c> FnOnce(
                &'c mut sqlx::PgConnection,
                &'c [Urn],
            ) -> BoxFuture<'c, Result<(), replay::Error>>
            + Send,
    {
        const OPERATION: &str = "delete_streams";

        if stream_ids.is_empty() {
            return Ok(DeletedStreams::default());
        }
        // Both sized by the caller's set, not by the data: what the statements below bind,
        // and how a failure names it.
        let ids: Vec<String> = stream_ids.iter().map(Urn::to_string).collect();
        let named = ids.join(",");
        let failed = |error: sqlx::Error| {
            crate::db_error(error)
                .with_operation(OPERATION)
                .with_context("stream_ids", named.clone())
        };
        let lock_failed =
            |error| stream_lock_error(error, &named, self.stream_lock_wait, OPERATION);

        let mut tx = begin_maintenance(&self.pool, self.stream_lock_wait)
            .await
            .map_err(failed)?;

        // The inline projections, then the streams, then their events, then the rows the
        // steps below write: no other writer of these rows takes two of them in the other
        // order, so a deletion queues rather than deadlocks (ADR-0033). The projections
        // come first because a build or a catch-up can take a stream row too, through a
        // read model's foreign key to `streams`.
        catch_up::lock_every_registered(&mut tx).await?;
        let mut locked = deletion::lock_streams(&mut tx, &ids)
            .await
            .map_err(lock_failed)?;
        // From here on only what was locked: sized by the caller's set, like `ids`.
        locked.sort_unstable();
        let ids = locked;
        let deleting: Vec<Urn> = stream_ids
            .iter()
            .filter(|id| ids.binary_search(&id.to_string()).is_ok())
            .cloned()
            .collect();
        deletion::lock_events(&mut tx, &ids)
            .await
            .map_err(lock_failed)?;

        read_models(&mut tx, &deleting).await?;

        let dead_letters = deletion::delete_dead_letters(&mut tx, &ids)
            .await
            .map_err(failed)?;
        let places = deletion::delete_places(&mut tx, &ids)
            .await
            .map_err(failed)?;
        let (events, streams) = deletion::delete_events_and_streams(&mut tx, &ids)
            .await
            .map_err(failed)?;

        tx.commit().await.map_err(failed)?;

        let deleted = DeletedStreams {
            streams,
            events,
            places,
            dead_letters,
        };
        tracing::info!(
            streams = deleted.streams,
            events = deleted.events,
            places = deleted.places,
            dead_letters = deleted.dead_letters,
            "deleted streams with their places and dead letters"
        );
        Ok(deleted)
    }

    /// Retire an inline projection this process no longer registers: delete its registry
    /// row and its applied marks, in one transaction, and return what was there.
    ///
    /// A registration the code dropped — a guard that moved into
    /// [command middleware](crate::CommandMiddleware), say — leaves its row in the
    /// `projections` registry for ever: no `build` removes a row, so it reads as a live
    /// component to whoever lists the registry, and its marks are never pruned. Retiring it
    /// takes the row, with the version it recorded, and every mark written for the name at
    /// any version. The projection's own view is yours to drop: a retirement is a cleanup of
    /// what the library keeps, like [`delete_streams`](Self::delete_streams).
    ///
    /// Idempotent: a name the registry holds no row for returns `version: None` and deletes
    /// whatever marks it finds, so it can run at every startup of the release that dropped
    /// the registration. A name this store registers is refused with
    /// [`replay::ErrorKind::InvalidInput`], and nothing is changed: retire it from a store
    /// that no longer registers it, or drop the registration first.
    ///
    /// It waits for a `build` or a catch-up of this projection in any process, so neither
    /// writes the row or a mark after it. The wait is bounded by the stream lock wait
    /// (`stream_lock_wait` on the [builder](PostgresEventStore::builder)), and one that runs
    /// out is [`replay::ErrorKind::Unavailable`], to be retried.
    ///
    /// **Call it once every process runs the release that dropped the registration.** A
    /// replica of the previous release that is *running* is unharmed: it keeps appending,
    /// since a mark needs no row, and its catch-up finds no row and does nothing. One that
    /// *restarts* after the retirement registers the projection again as a first
    /// registration: it runs `init` and replays the whole history into the view as it
    /// stands, with no `reset` — a view that adds up is doubled, one with a unique key fails
    /// to start. Retire after the rollout; and since the call is idempotent, run it again if
    /// a restart did slip in: that takes the row back, with the marks the previous release's
    /// appends left.
    pub async fn retire_projection(&self, name: &str) -> Result<RetiredProjection, replay::Error> {
        const OPERATION: &str = "retire_projection";

        if self.projections.iter().any(|p| p.name == name) {
            return Err(replay::Error::invalid_input(format!(
                "inline projection `{name}` is registered on this store: retire it from a \
                 store that does not register it"
            ))
            .with_operation(OPERATION)
            .with_context("projection", name.to_string()));
        }

        let failed = |error: sqlx::Error| {
            crate::db_error(error)
                .with_operation(OPERATION)
                .with_context("projection", name.to_string())
        };

        let mut tx = begin_maintenance(&self.pool, self.stream_lock_wait)
            .await
            .map_err(failed)?;
        retirement::lock(&mut tx, name).await.map_err(|error| {
            projection_lock_error(error, name, self.stream_lock_wait, OPERATION)
        })?;

        let applied_marks = retirement::delete_marks(&mut tx, name)
            .await
            .map_err(failed)?;
        let version = retirement::delete_row(&mut tx, name)
            .await
            .map_err(failed)?;

        tx.commit().await.map_err(failed)?;

        let retired = RetiredProjection {
            version,
            applied_marks,
        };
        tracing::info!(
            projection = %name,
            version = ?retired.version,
            applied_marks = retired.applied_marks,
            "retired an inline projection from the registry"
        );
        Ok(retired)
    }

    /// One catch-up of one projection, in a transaction of its own.
    async fn catch_up_one(
        &self,
        registered: &RegisteredProjection,
        wait: bool,
    ) -> Result<u64, replay::Error> {
        // READ COMMITTED, so the registry row and the cut below are read after whoever
        // held the lock committed. Not `begin_maintenance`: its lock bound would also
        // bound the wait for the advisory lock, which is set below for that reason.
        let mut tx = begin_read_committed(&self.pool)
            .await
            .map_err(crate::db_error)?;

        if !catch_up::lock_for_catch_up(&mut tx, &registered.name, wait).await? {
            tracing::debug!(
                projection = %registered.name,
                "inline projection catch-up: another process holds it, skipping this round"
            );
            return Ok(0);
        }

        // A catch-up writes view rows a live append may also be writing, and holds the
        // projection's in-process lock while it does: bounding its row-lock waits is what
        // keeps a wait on such a row from hanging both. Set after the advisory lock, which
        // `lock_timeout` would otherwise bound too: a wait for another process's catch-up
        // or rebuild is a wait for work in progress, not a stranded row.
        //
        // Always a finite bound: a stream lock wait of zero means "wait forever" for the
        // append, but here half of the wait is this process's own projection lock, which
        // Postgres cannot see, so nothing else would ever break it.
        let wait = if self.stream_lock_wait.is_zero() {
            DEFAULT_STREAM_LOCK_WAIT
        } else {
            self.stream_lock_wait
        };
        crate::lock_wait::bound(&mut tx, wait)
            .await
            .map_err(crate::db_error)?;

        // Read after the lock, so the snapshot sees whatever the previous holder committed.
        // The horizon counts only for the version it was sealed at (migration 0038): one
        // left behind by a release that changed `version` without knowing about it reads
        // as none, and is adopted.
        let stored: Option<(i32, Option<String>, String)> = sqlx::query_as(
            "SELECT version, \
                    CASE WHEN caught_up_version = version THEN caught_up_below::text END, \
                    pg_current_snapshot()::text \
               FROM projections WHERE name = $1",
        )
        .bind(&registered.name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::db_error)?;

        let Some((stored, horizon, snapshot)) = stored else {
            return Ok(0);
        };
        if stored != registered.version {
            // Another version owns the view: this process must not apply its logic to it.
            tracing::debug!(
                projection = %registered.name,
                stored,
                code = registered.version,
                "inline projection catch-up: stored version differs, skipping"
            );
            return Ok(0);
        }

        let cut = Cut::from_text(snapshot);
        let mut projection = registered.projection.lock().await;
        let read = catch_up::catch_up(
            &mut tx,
            &mut **projection,
            self.projection_flush_size,
            &cut,
            horizon.as_deref(),
        )
        .await?;

        tx.commit().await.map_err(crate::db_error)?;

        if read > 0 {
            tracing::info!(
                projection = %registered.name,
                version = registered.version,
                events = read,
                "inline projection catch-up: applied events appended without it"
            );
        }
        Ok(read)
    }

    /// Start the background task that catches every projection up each `interval`.
    ///
    /// It holds the registry weakly and stops at the first round after every clone of
    /// the store is dropped, or once the pool is closed. A round skips a projection
    /// another process is catching up, and a failure is logged and retried next round:
    /// this is a safety net, and it must not take the process down.
    fn spawn_catch_up_task(&self, interval: Duration) {
        let projections = Arc::downgrade(&self.projections);
        let pool = self.pool.clone();
        let projection_flush_size = self.projection_flush_size;
        let stream_lock_wait = self.stream_lock_wait;
        let bulk_segment_size = self.bulk_segment_size;

        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let Some(projections) = projections.upgrade() else {
                    break;
                };
                if pool.is_closed() {
                    break;
                }
                let store = PostgresEventStore {
                    pool: pool.clone(),
                    projections,
                    projection_flush_size,
                    stream_lock_wait,
                    bulk_segment_size,
                };
                for registered in store.projections.iter() {
                    if let Err(error) = store.catch_up_one(registered, false).await {
                        tracing::warn!(
                            projection = %registered.name,
                            %error,
                            "inline projection catch-up failed; retrying next round"
                        );
                    }
                }
            }
        });
    }
}

/// Which lane an append stamps its events with
/// ([ADR-0034](https://github.com/funkode-io/replay/blob/main/docs/adr/0034-a-bulk-append-reaches-policies-through-a-work-queue.md)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AppendLane {
    /// Read by the online Policy feed: every append but a bulk one.
    Online,
    /// Reaches Policies only through the bulk work queue the same transaction fills.
    Bulk,
}

/// What one append carries from event to event and from transaction to transaction: an
/// online append's one transaction, or each of a bulk append's segments in turn.
///
/// It holds no event beyond the inline-projection buffer, which is flushed every
/// `projection_flush_size` events and at every commit, so what it retains is bounded by
/// the smaller of that size and the segment, never by the append.
struct Appender<'s, E, Sink> {
    store: &'s PostgresEventStore,
    stream_id: Urn,
    stream_type: String,
    metadata: Metadata,
    /// Metadata is constant for the whole append, so its JSON is built once rather than
    /// once per event; each event then shares the document behind the cheap `Metadata`
    /// handle.
    metadata_json: Value,
    expected_version: Option<i64>,
    lane: AppendLane,
    sink: Sink,
    /// The events of the open transaction not yet handed to the inline projections.
    /// Populated only when projections are registered, and bounded by
    /// `projection_flush_size`.
    pending: Vec<PersistedEvent<Value>>,
    /// How many events the open transaction has written.
    written: usize,
    _event: std::marker::PhantomData<fn(E)>,
}

impl<'s, E, Sink> Appender<'s, E, Sink>
where
    E: Event,
    Sink: EventSink<E> + Send,
{
    fn new(
        store: &'s PostgresEventStore,
        stream_id: Urn,
        stream_type: String,
        metadata: Metadata,
        expected_version: Option<i64>,
        sink: Sink,
        lane: AppendLane,
    ) -> Self {
        let metadata_json = metadata.to_json();
        Self {
            store,
            stream_id,
            stream_type,
            metadata,
            metadata_json,
            expected_version,
            lane,
            sink,
            pending: Vec::new(),
            written: 0,
            _event: std::marker::PhantomData,
        }
    }

    /// Write one event in `conn`'s transaction, hand it to the sink, and flush the
    /// projection buffer once it holds `projection_flush_size` events.
    async fn write(
        &mut self,
        conn: &mut sqlx::PgConnection,
        event: E,
    ) -> Result<(), replay::Error> {
        let event_type = event.event_type().clone();
        let event_data = serde_json::to_value(&event).map_err(crate::ser_error)?;
        let id = Uuid::new_v4();

        // Each segment releases the stream row lock at commit (ADR-0037).
        let expected = if self.written == 0 {
            self.expected_version
        } else {
            None
        };

        // The online lane keeps the statement every release before lanes used; the bulk
        // lane names its lane to the writer that `append_event` delegates to.
        let statement = match self.lane {
            AppendLane::Online => {
                "SELECT id, version, created FROM append_event($1, $2, $3, $4, $5, $6, $7)"
            }
            AppendLane::Bulk => {
                "SELECT id, version, created \
                   FROM write_event($1, $2, $3, $4, $5, $6, $7, FALSE, 'bulk')"
            }
        };
        let row = sqlx::query(statement)
            .bind(id)
            .bind(&event_data)
            .bind(&self.metadata_json)
            .bind(&event_type)
            .bind(self.stream_id.to_string())
            .bind(&self.stream_type)
            .bind(expected)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|error| {
                stream_lock_error(
                    error,
                    self.stream_id.as_ref(),
                    self.store.stream_lock_wait,
                    "store_events",
                )
            })?;

        let Some(row) = row else {
            return Err(version_mismatch(
                conn,
                &self.stream_id,
                expected.expect("a version was checked"),
            )
            .await);
        };

        // write_event now holds the stream row lock. A separate statement sees a
        // replacement committed while that lock was being acquired.
        if let (Some(version), Some(head_id)) = (expected, self.sink.expected_head_id()) {
            let still_live: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM events WHERE id = $1 AND stream_id = $2 \
                 AND version = $3 AND aggregate_version IS NULL)",
            )
            .bind(head_id)
            .bind(self.stream_id.as_str())
            .bind(version)
            .fetch_one(&mut *conn)
            .await
            .map_err(crate::db_error)?;
            if !still_live {
                return Err(
                    crate::concurrency_error(self.stream_id.clone(), version, version)
                        .with_context("expected_event_id", head_id),
                );
            }
        }
        self.written += 1;

        let persisted_id: Uuid = row.get("id");
        let version: i64 = row.get("version");
        self.expected_version = Some(version);
        let created: chrono::DateTime<Utc> = row.get("created");

        // Notify the sink as each event is appended (inside the transaction) so a
        // consumer can fold events as they stream, without the store retaining the
        // whole batch. The sink is an infallible observer and cannot abort the txn.
        self.sink.on_event(&PersistedEvent {
            id: persisted_id,
            r#type: event_type.clone(),
            version,
            aggregate_version: None,
            compacted_snapshot: false,
            observed: ObservedEvent {
                data: event,
                stream_id: self.stream_id.clone(),
                metadata: self.metadata.clone(),
                created,
            },
        });

        if !self.store.projections.is_empty() {
            self.pending.push(PersistedEvent {
                id: persisted_id,
                r#type: event_type,
                version,
                aggregate_version: None,
                compacted_snapshot: false,
                observed: ObservedEvent {
                    data: event_data,
                    stream_id: self.stream_id.clone(),
                    metadata: self.metadata.clone(),
                    created,
                },
            });

            // Flush on the same transaction, then drop the events. A failure here
            // aborts the transaction exactly as a failure at its end would, rolling
            // back the chunks already applied along with the event rows.
            if self.pending.len() >= self.store.projection_flush_size {
                self.store.apply_projections(conn, &self.pending).await?;
                self.pending.clear();
            }
        }

        Ok(())
    }

    /// Finish the open transaction: the projections' last chunk and their applied
    /// mark, the bulk work its events owe, the commit gate, the commit, and a NOTIFY.
    async fn commit<Gate: CommitGate>(
        &mut self,
        mut transaction: sqlx::Transaction<'static, Postgres>,
        gate: Gate,
    ) -> Result<(), replay::Error> {
        let written = std::mem::take(&mut self.written);
        if !self.pending.is_empty() {
            self.store
                .apply_projections(&mut transaction, &self.pending)
                .await?;
            self.pending.clear();
        }
        if written > 0 && !self.store.projections.is_empty() {
            self.store.mark_applied(&mut transaction).await?;
        }
        if written > 0 && self.lane == AppendLane::Bulk {
            PostgresEventStore::queue_bulk_work(&mut transaction, &self.stream_type).await?;
        }

        // No gap between the check and the commit (ADR-0035): a gate that asks anything is
        // asked under the commit gate's lock, held shared until this transaction ends, so
        // `await_in_flight_commits` waits for it to commit or roll back. An open gate's
        // answer cannot change, so a direct append takes nothing.
        if !gate.always_continues() {
            sqlx::query("SELECT pg_advisory_xact_lock_shared($1, 0)")
                .bind(COMMIT_GATE_LOCK_CLASS)
                .execute(&mut *transaction)
                .await
                .map_err(|error| {
                    commit_gate_lock_error(
                        error,
                        self.stream_id.as_ref(),
                        self.store.stream_lock_wait,
                    )
                })?;
        }

        // The commit gate (ADR-0035): last, after every insert and inline projection
        // write, so it has the final word. Returning early drops the transaction, which
        // rolls it back, projection writes included.
        // A middleware's error is returned as it is, so it is not decorated here.
        gate.check().await.into_result()?;

        transaction.commit().await.map_err(crate::db_error)?;

        // Best-effort NOTIFY: wake any waiting policy tasks immediately so they react
        // without waiting for the next poll interval. Errors are silently swallowed —
        // polling remains the correctness baseline and a missed notification is caught
        // on the next interval.
        if written > 0 {
            let _ = sqlx::query("SELECT pg_notify($1, $2)")
                .bind(crate::REPLAY_NOTIFY_CHANNEL)
                .bind(&self.stream_type)
                .execute(&self.store.pool)
                .await;
        }

        Ok(())
    }
}

async fn version_mismatch(
    conn: &mut sqlx::PgConnection,
    stream_id: &Urn,
    expected: i64,
) -> replay::Error {
    match sqlx::query_scalar("SELECT version FROM streams WHERE id = $1")
        .bind(stream_id.to_string())
        .fetch_optional(conn)
        .await
    {
        Ok(actual) => crate::concurrency_error(stream_id.clone(), expected, actual.unwrap_or(0)),
        Err(error) => crate::db_error(error),
    }
}

impl PostgresEventStore {
    /// Open a transaction for the append, its wait for the stream row bounded.
    ///
    /// The first write takes the stream row with `SELECT ... FOR UPDATE` and holds it for
    /// the rest of the transaction. Bounding the wait here is what lets an abandoned
    /// append end on the server and hand its connection back, instead of holding one for
    /// as long as the blocker lasts (funkode-io/replay#205).
    async fn begin_append(&self) -> Result<sqlx::Transaction<'static, Postgres>, replay::Error> {
        let mut transaction = self.pool.begin().await.map_err(crate::db_error)?;
        crate::lock_wait::bound(&mut transaction, self.stream_lock_wait)
            .await
            .map_err(crate::db_error)?;
        Ok(transaction)
    }

    /// [`EventStore::store_events_stream`] on the **bulk lane**, committed in **segments**
    /// (ADR-0034).
    ///
    /// Every event is stamped `lane = 'bulk'`. The append commits every
    /// [`bulk_segment_size`](PostgresEventStoreBuilder::bulk_segment_size) events, each
    /// segment one transaction holding its events, their inline-projection rows, its
    /// applied mark and — before it commits — one row of `policy_bulk_work` per event for
    /// each Policy registered on the bulk lane that tracks this stream's type. `gate` is
    /// asked once per segment, before that segment commits.
    ///
    /// A segment's transaction opens when its first event arrives, so a producer that
    /// waits between segments holds no transaction, no stream row and no commit stamp
    /// while it waits. A failure — the producer's, a write's, a projection's, the gate's
    /// — rolls back the segment it is in and is returned; earlier segments stand, as if
    /// the domain had issued them as separate commands. Optimistic concurrency is
    /// checked on the first event of each segment.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn store_bulk_events_stream<S, ES, Sink, Gate>(
        &self,
        stream_id: &S::StreamId,
        stream_type: String,
        metadata: replay::Metadata,
        domain_events: ES,
        expected_version: Option<i64>,
        sink: Sink,
        gate: Gate,
    ) -> Result<(), replay::Error>
    where
        S: replay::EventStream,
        ES: TryStream<Ok = S::Event, Error = replay::Error> + Send,
        Sink: EventSink<S::Event> + Send,
        Gate: CommitGate + Clone,
    {
        let mut appender = Appender::new(
            self,
            stream_id.clone().into(),
            stream_type,
            metadata,
            expected_version,
            sink,
            AppendLane::Bulk,
        );
        let mut domain_events = std::pin::pin!(domain_events.into_stream());

        let mut appended_any = false;
        while let Some(first) = domain_events.try_next().await? {
            appended_any = true;
            let mut transaction = self.begin_append().await?;
            appender.write(&mut transaction, first).await?;

            let mut ended = false;
            while appender.written < self.bulk_segment_size {
                match domain_events.try_next().await? {
                    Some(event) => appender.write(&mut transaction, event).await?,
                    None => {
                        ended = true;
                        break;
                    }
                }
            }

            appender.commit(transaction, gate.clone()).await?;
            if ended {
                return Ok(());
            }
        }

        // A bulk that produced nothing writes nothing, but its gate is still asked, as
        // an online append that writes nothing asks it.
        if !appended_any {
            gate.check().await.into_result()?;
        }
        Ok(())
    }

    /// Queue this transaction's bulk-lane events for every Policy registered on the bulk
    /// lane that tracks `stream_type`, one row per event per Policy.
    ///
    /// One statement, run in the database: the events are found by the transaction that
    /// wrote them, through `idx_events_commit_txid_position`, so nothing about the append
    /// is held here whatever its size. The registrations it fans out over are the ones
    /// committed when it runs.
    async fn queue_bulk_work(
        conn: &mut sqlx::PgConnection,
        stream_type: &str,
    ) -> Result<(), replay::Error> {
        sqlx::query(
            "INSERT INTO policy_bulk_work (policy, global_position) \
             SELECT r.policy, e.global_position \
               FROM events e \
               JOIN policy_bulk_registrations r \
                 ON r.tracked_stream_types IS NULL OR $1 = ANY(r.tracked_stream_types) \
              WHERE e.commit_txid = pg_current_xact_id() AND e.lane = 'bulk' \
             ON CONFLICT DO NOTHING",
        )
        .bind(stream_type)
        .execute(conn)
        .await
        .map_err(crate::db_error)?;
        Ok(())
    }
}

impl EventStore for PostgresEventStore {
    async fn stream_head<S: replay::EventStream>(
        &self,
        id: &S::StreamId,
    ) -> Result<crate::StreamHead, replay::Error> {
        let stream_id: Urn = id.clone().into();
        let head: Option<(i64, Option<Uuid>)> = sqlx::query_as(
            "SELECT s.version, e.id FROM streams s \
               LEFT JOIN events e ON e.stream_id = s.id AND e.stream_seq = s.stream_seq \
                                  AND e.aggregate_version IS NULL \
              WHERE s.id = $1",
        )
        .bind(stream_id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(crate::db_error)?;
        Ok(
            head.map_or_else(crate::StreamHead::default, |(version, event)| {
                crate::StreamHead { version, event }
            }),
        )
    }

    async fn store_events_stream<S, ES, Sink, Gate>(
        &self,
        stream_id: &S::StreamId,
        stream_type: String,
        metadata: replay::Metadata,
        domain_events: ES,
        expected_version: Option<i64>,
        sink: Sink,
        gate: Gate,
    ) -> Result<(), replay::Error>
    where
        S: replay::EventStream,
        ES: TryStream<Ok = S::Event, Error = replay::Error> + Send,
        Sink: EventSink<S::Event> + Send,
        Gate: CommitGate,
    {
        // One transaction for the whole append, however many events the producer
        // yields: the producer is consumed one event at a time, so a large append (e.g.
        // 160k rows) never has to live fully in memory, and it commits or rolls back
        // as one.
        let mut appender = Appender::new(
            self,
            stream_id.clone().into(),
            stream_type,
            metadata,
            expected_version,
            sink,
            AppendLane::Online,
        );
        let mut transaction = self.begin_append().await?;
        let mut domain_events = std::pin::pin!(domain_events.into_stream());
        while let Some(event) = domain_events.try_next().await? {
            appender.write(&mut transaction, event).await?;
        }
        appender.commit(transaction, gate).await
    }

    fn stream_events<E: Event>(
        &self,
        filter: StreamFilter,
    ) -> impl TryStream<Ok = PersistedEvent<E>, Error = replay::Error> + Send {
        async_stream::stream! {
            let sql = "SELECT id, data, metadata, stream_id, type, version, created, aggregate_version, compacted_snapshot
                FROM events 
                WHERE " ;

            let mut query_builder: QueryBuilder<Postgres> = QueryBuilder::new(sql);
            Self::add_filters(&mut query_builder, filter.clone());

            let query_builder = query_builder.push(" ORDER BY global_position ASC");

            let mut rows = query_builder
                .build()
                .fetch(&self.pool)
                .map_err(|e: sqlx::Error| crate::db_error(e).with_operation("fetching events from Postgres").with_context("filter", format!("{:?}", filter)))
                .map(|result| async {
                    result.and_then(PersistedEvent::<E>::try_from)
                }).buffered(4);

            let mut count = 0;

            while let Some(row) = rows.try_next().await? {
                count += 1;
                yield Ok(row);
            }

            tracing::debug!("Streamed {} events from Postgres", count);
        }
    }

    async fn needs_compaction(&self, stream_id: &Urn) -> Result<bool, replay::Error> {
        let stream_id_str = stream_id.to_string();

        // Pure streams-row scalar test, no lock: has anything been appended past the
        // watermark since the last compaction?  A missing stream reports false.
        let needs: Option<bool> = sqlx::query_scalar(
            "SELECT version > COALESCE(last_compacted_version, 0) FROM streams WHERE id = $1",
        )
        .bind(&stream_id_str)
        .fetch_optional(&self.pool)
        .await
        .map_err(crate::db_error)?;

        Ok(needs.unwrap_or(false))
    }

    async fn streams_needing_compaction_page(
        &self,
        stream_type: &str,
        scope: &crate::StreamScope,
        after: Option<&Urn>,
        limit: u32,
    ) -> Result<Vec<Urn>, replay::Error> {
        // `needs_compaction`'s predicate over a keyset page of `streams`, in `id` order.
        // `idx_streams_type_id (type, id)` (#272) can serve `type = $1 AND id > $after
        // ORDER BY id` without reading another type's rows, but the planner chooses
        // between it and the primary key from its estimates (#277 measured it taking the
        // primary key for a similar query at scale). The scope is a filter either way: no
        // index serves a suffix, and under a non-C collation no btree serves a `LIKE`
        // prefix, so the scan stops after `limit` matches rather than narrowing to the
        // scope first.
        let mut query: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT id FROM streams \
             WHERE version > COALESCE(last_compacted_version, 0) AND type = ",
        );
        query.push_bind(stream_type);
        if let Some(after) = after {
            query.push(" AND id > ").push_bind(after.to_string());
        }
        if let Some(pattern) = scope.like_pattern() {
            query
                .push(" AND id LIKE ")
                .push_bind(pattern)
                .push(" ESCAPE '\\'");
        }
        query
            .push(" ORDER BY id LIMIT ")
            .push_bind(i64::from(limit));

        // Bounded by `limit`, the caller's page size: never by the number of due streams.
        let ids: Vec<String> = query
            .build_query_scalar()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                crate::db_error(e)
                    .with_operation("reading the streams that need compaction")
                    .with_context("stream_type", stream_type.to_string())
                    .with_context("scope", format!("{:?}", scope))
            })?;

        ids.into_iter()
            .map(|id| crate::error::stored_stream_id(&id, "streams_needing_compaction_page"))
            .collect()
    }

    async fn compact<A>(
        &self,
        aggregate: &A,
        metadata: replay::Metadata,
    ) -> Result<CompactionOutcome, replay::Error>
    where
        A: replay::Aggregate + Compactable + Sync,
    {
        let stream_id: Urn = aggregate.get_id().clone().into();
        let stream_id_str = stream_id.to_string();

        let mut tx = self.pool.begin().await.map_err(crate::db_error)?;

        // The same bound as the append path, on the same row: a compaction queued behind
        // an append is stranded exactly as an append queued behind a compaction is.
        crate::lock_wait::bound(&mut tx, self.stream_lock_wait)
            .await
            .map_err(crate::db_error)?;

        // 1. Lock the stream row for the duration of this transaction.
        //    Any concurrent `append_event` call that updates (or inserts into) this stream
        //    will block on this lock and only proceed after we commit, so no events can
        //    be appended between the read and the archive steps.
        //    If the stream does not exist (0 rows matched) we return NotFound immediately
        //    rather than silently producing an empty compaction for a phantom aggregate.
        let lock_result = sqlx::query("SELECT id FROM streams WHERE id = $1 FOR UPDATE")
            .bind(&stream_id_str)
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                stream_lock_error(error, &stream_id_str, self.stream_lock_wait, "compact")
            })?;

        if lock_result.rows_affected() == 0 {
            return Err(replay::Error::not_found("Stream not found")
                .with_operation("compact")
                .with_context("stream_id", stream_id_str));
        }

        // 2. Stream the current live events inside the transaction (now protected by the lock),
        //    processing rows one at a time so the full history is never held in memory.
        let event_stream = sqlx::query(
            "SELECT data FROM events WHERE stream_id = $1 AND aggregate_version IS NULL ORDER BY global_position",
        )
        .bind(&stream_id_str)
        .fetch(&mut *tx)
        .map_err(crate::db_error)
        .and_then(|row: PgRow| async move {
            let data: serde_json::Value = row.get("data");
            serde_json::from_value::<A::Event>(data).map_err(crate::deser_error)
        });

        let compacted = match aggregate.compacted_events(event_stream).await? {
            replay::Compaction::Rewrite(events) => events,
            replay::Compaction::AlreadyCompacted => {
                // The author reports the live stream is already minimal: write nothing, but
                // settle the watermark at the current head so `needs_compaction` skips this
                // stream until a new event is appended past it.
                sqlx::query("UPDATE streams SET last_compacted_version = version WHERE id = $1")
                    .bind(&stream_id_str)
                    .execute(&mut *tx)
                    .await
                    .map_err(crate::db_error)?;
                tx.commit().await.map_err(crate::db_error)?;
                return Ok(CompactionOutcome::Skipped);
            }
        };

        // 3. Determine the next archive version number.
        let next_version: i32 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(aggregate_version), 0) + 1 FROM events WHERE stream_id = $1",
        )
        .bind(&stream_id_str)
        .fetch_one(&mut *tx)
        .await
        .map_err(crate::db_error)?;

        // 4. Archive all current (un-versioned) events for this stream.
        sqlx::query(
            "UPDATE events SET aggregate_version = $1 WHERE stream_id = $2 AND aggregate_version IS NULL",
        )
        .bind(next_version)
        .bind(&stream_id_str)
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;

        // 5. Reset the stream's version counter so compacted events start from 1.
        sqlx::query("UPDATE streams SET version = 0 WHERE id = $1")
            .bind(&stream_id_str)
            .execute(&mut *tx)
            .await
            .map_err(crate::db_error)?;

        // 6. Write the compacted events as the new current stream, through the same
        //    function a normal append goes through: one place decides a stream's version
        //    and its place, so the two cannot drift apart (ADR-0023). Step 5 reset the
        //    version, so these come back out as 1..N; their place continues the stream's.
        //    `compacted_snapshot = TRUE` is what keeps the Policy feed from delivering
        //    them, since the archived originals carry the true history.
        let stream_type = A::stream_type();
        let meta_json = metadata.to_json();
        for (expected, event) in (0_i64..).zip(compacted.iter()) {
            let event_type = event.event_type();
            let data = serde_json::to_value(event).map_err(crate::ser_error)?;

            let row = sqlx::query("SELECT id FROM write_event($1, $2, $3, $4, $5, $6, $7, TRUE)")
                .bind(Uuid::new_v4())
                .bind(&data)
                .bind(&meta_json)
                .bind(&event_type)
                .bind(&stream_id_str)
                .bind(&stream_type)
                .bind(expected)
                .fetch_optional(&mut *tx)
                .await
                .map_err(crate::db_error)?;
            if row.is_none() {
                return Err(version_mismatch(&mut tx, &stream_id, expected).await);
            }
        }

        // 7. Update the stream version to the count of compacted events, and advance the
        //    compaction watermark to that same version so `needs_compaction` skips this
        //    stream until a new event is appended past it.
        let new_stream_version = compacted.len() as i64;
        sqlx::query(
            "UPDATE streams SET version = $1, type = $2, last_compacted_version = $1 WHERE id = $3",
        )
        .bind(new_stream_version)
        .bind(&stream_type)
        .bind(&stream_id_str)
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;

        tx.commit().await.map_err(crate::db_error)?;

        Ok(CompactionOutcome::Compacted {
            archive_version: next_version,
        })
    }
}

impl Clone for PostgresEventStore {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            projections: self.projections.clone(),
            projection_flush_size: self.projection_flush_size,
            stream_lock_wait: self.stream_lock_wait,
            bulk_segment_size: self.bulk_segment_size,
        }
    }
}

impl<D: DeserializeOwned> TryFrom<PgRow> for PersistedEvent<D> {
    type Error = replay::Error;

    fn try_from(value: PgRow) -> Result<Self, replay::Error> {
        let id: Uuid = value.get("id");

        let data_raw: Value = value.get("data");
        // `from_value` takes ownership, so the document is moved in: strings are
        // moved into `D` rather than deep-copied. The `stored_json` diagnostic is
        // built lazily, by decoding the column again on the failure branch only —
        // the happy path must not pay for a diagnostic it never reads.
        let data: D = serde_json::from_value(data_raw).map_err(|e| {
            let stored_json: Value = value.get("data");
            crate::deser_error(e)
                .with_context("operation", "serde json from store")
                .with_context("stored_json", stored_json)
        })?;

        let stream_id_string: String = value.get("stream_id");
        let stream_id: Urn = Urn::try_from(stream_id_string.clone()).map_err(|e| {
            replay::Error::internal("failed to parse persisted stream_id as URN")
                .with_operation("postgres_row_to_persisted_event")
                .with_context("stream_id", stream_id_string)
                .with_source(e)
        })?;
        let r#type: String = value.get("type");
        let version: i64 = value.get("version");
        let created: chrono::DateTime<Utc> = value.get("created");
        let metadata: Value = value.get("metadata");
        // Already a `Value`: move it in instead of round-tripping it through the
        // serializer, which would deep-copy the document for every row.
        let metadata: Metadata = Metadata::from_json(metadata);
        let aggregate_version: Option<i32> = value.get("aggregate_version");
        let compacted_snapshot: bool = value.get("compacted_snapshot");

        Ok(PersistedEvent {
            id,
            r#type,
            version,
            aggregate_version,
            compacted_snapshot,
            observed: ObservedEvent {
                data,
                stream_id,
                metadata,
                created,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        await_attempt_wait, bulk_segment_size_or_default, resolve_flush_size,
        stream_lock_wait_or_default, DEFAULT_BULK_SEGMENT_SIZE, DEFAULT_PROJECTION_FLUSH_SIZE,
        DEFAULT_STREAM_LOCK_WAIT,
    };

    /// A stream lock wait of zero opts an append out of the bound; an attempt to await
    /// the commits in flight stays bounded, so a dropped call never waits forever.
    #[test]
    fn an_await_attempt_is_bounded_even_when_the_stream_lock_wait_is_not() {
        assert_eq!(await_attempt_wait(Duration::ZERO), DEFAULT_STREAM_LOCK_WAIT);
        assert_eq!(
            await_attempt_wait(Duration::from_millis(500)),
            Duration::from_millis(500)
        );
    }

    #[test]
    fn the_bulk_segment_size_falls_back_to_the_built_in_default() {
        assert_eq!(
            bulk_segment_size_or_default(None, None),
            DEFAULT_BULK_SEGMENT_SIZE
        );
        assert_eq!(
            bulk_segment_size_or_default(None, Some("not-a-number".into())),
            DEFAULT_BULK_SEGMENT_SIZE
        );
    }

    #[test]
    fn the_bulk_segment_size_reads_the_env_var_and_a_store_override_beats_it() {
        assert_eq!(bulk_segment_size_or_default(None, Some("250".into())), 250);
        assert_eq!(
            bulk_segment_size_or_default(Some(40), Some("250".into())),
            40
        );
    }

    #[test]
    fn a_zero_bulk_segment_size_is_clamped_to_one_so_a_segment_always_holds_an_event() {
        assert_eq!(bulk_segment_size_or_default(Some(0), None), 1);
        assert_eq!(bulk_segment_size_or_default(None, Some("0".into())), 1);
    }

    #[test]
    fn flush_size_falls_back_to_the_built_in_default() {
        assert_eq!(
            resolve_flush_size(None, None),
            DEFAULT_PROJECTION_FLUSH_SIZE
        );
    }

    #[test]
    fn flush_size_reads_the_env_var_when_there_is_no_store_override() {
        assert_eq!(resolve_flush_size(None, Some("32".into())), 32);
    }

    #[test]
    fn store_override_beats_the_env_var() {
        assert_eq!(resolve_flush_size(Some(8), Some("32".into())), 8);
    }

    #[test]
    fn an_unparseable_env_var_falls_back_to_the_default() {
        assert_eq!(
            resolve_flush_size(None, Some("not-a-number".into())),
            DEFAULT_PROJECTION_FLUSH_SIZE
        );
    }

    #[test]
    fn zero_is_clamped_to_one_so_a_flush_always_makes_progress() {
        assert_eq!(resolve_flush_size(Some(0), None), 1);
        assert_eq!(resolve_flush_size(None, Some("0".into())), 1);
    }

    #[test]
    fn the_stream_lock_wait_falls_back_to_the_built_in_default() {
        assert_eq!(
            stream_lock_wait_or_default(None, None),
            DEFAULT_STREAM_LOCK_WAIT
        );
    }

    #[test]
    fn the_stream_lock_wait_reads_the_env_var_in_milliseconds() {
        assert_eq!(
            stream_lock_wait_or_default(None, Some("1500".into())),
            Duration::from_millis(1_500)
        );
    }

    #[test]
    fn a_store_override_beats_the_env_var_for_the_stream_lock_wait() {
        assert_eq!(
            stream_lock_wait_or_default(Some(Duration::from_secs(5)), Some("1500".into())),
            Duration::from_secs(5)
        );
    }

    /// Zero is the documented opt-out, from either source: it is passed to
    /// `lock_timeout`, where zero already means "wait forever".
    #[test]
    fn zero_disables_the_stream_lock_wait_rather_than_reading_as_unset() {
        assert_eq!(
            stream_lock_wait_or_default(Some(Duration::ZERO), None),
            Duration::ZERO
        );
        assert_eq!(
            stream_lock_wait_or_default(None, Some("0".into())),
            Duration::ZERO
        );
    }

    /// A typo must not silently remove a bound, which is what parsing it as zero
    /// would do.
    #[test]
    fn an_unparseable_or_negative_stream_lock_wait_falls_back_to_the_default() {
        for env in ["not-a-number", "-1", "30s", ""] {
            assert_eq!(
                stream_lock_wait_or_default(None, Some(env.into())),
                DEFAULT_STREAM_LOCK_WAIT,
                "{env:?} must not disable the bound"
            );
        }
    }
}
