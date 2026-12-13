//! `after_logical_restore()` resets what a `pg_dump`/`pg_restore` into another cluster
//! carries over: commit stamps, catch-up horizons and applied marks that name the old
//! cluster's transaction ids (funkode-io/replay#355).
//!
//! No test runs `pg_dump`: the defect is the state a restore leaves, and the tests
//! reproduce it directly by shifting every stored transaction id far above the server's
//! counter, which is what a dump of a cluster whose counter ran ahead looks like once
//! restored. Every assertion is on what an operator can see: the columns themselves, the
//! report, the view, and the commands the Policy dispatched.

use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, PgPool};

use replay_persistence::{
    Cqrs, Dispatch, InlineProjection, PersistedEvent, PolicySettings, PostgresEventStore,
    RestoreReport, StartAt,
};

use crate::common;
use common::migrations::{through as migrations_through, MIGRATOR};
use common::policy_harness::{
    PolicyDaemonHarness, Probe, ProbeCommand, ProbeEvent, ProbeUrn, OBSERVE_TIMEOUT,
};
use common::postgres_image::{postgres_database, TestDatabase};

/// The production safety net, far enough away that the sweep and the place are what
/// deliver after the restore, not the comparison.
const SAFETY_NET: Duration = Duration::from_secs(300);

/// The last migration before 0038 added the horizon columns and the marks table.
const BEFORE_CATCH_UP: i64 = 37;

/// How far above the server's counter the simulated dump's ids sit. A cluster hands out
/// a few ids per transaction, so no test reaches this.
const FAR_AHEAD: u64 = 1 << 40;

/// Upper bound on the rows any observation reads: these tests write a handful of events.
const OBSERVATION_LIMIT: i64 = 1_000;

/// The sentinel the restore gives every event: what events written before migration 0018
/// carry, ordering before every real id.
const SENTINEL: &str = "0";

/// The stream the Policy has a place in before the restore and is appended to after it.
const LEDGER: &str = "ledger";

/// The stream appended to once while the Policy runner is down, and never again: after the
/// restore its one event is past the Policy's cursor, carrying the sentinel, and only the
/// sweep can find it.
const SIDE: &str = "side";

/// The stream id `stream` is appended under, as the log and the Policy's places hold it.
fn stream_urn(stream: &str) -> String {
    ProbeUrn::new(stream)
        .expect("a valid NSS")
        .to_urn()
        .to_string()
}

// ── The inline projection ────────────────────────────────────────────────────

/// One row per `Pinged` event handed to `handle`, deliberately not idempotent: an event
/// applied twice is a duplicate row, which a fresh rebuild never produces.
struct PingedView {
    version: i32,
}

impl InlineProjection for PingedView {
    type Exec = sqlx::PgConnection;
    type Event = ProbeEvent;

    fn name(&self) -> &str {
        "pinged_view"
    }

    fn version(&self) -> i32 {
        self.version
    }

    fn event_types(&self) -> Option<Vec<String>> {
        Some(vec!["Pinged".to_string()])
    }

    async fn init(&mut self, conn: &mut Self::Exec) -> Result<(), replay::Error> {
        sqlx::query("CREATE TABLE IF NOT EXISTS pinged_view (event_id uuid NOT NULL)")
            .execute(conn)
            .await
            .map_err(replay_persistence::db_error)?;
        Ok(())
    }

    async fn reset(&mut self, conn: &mut Self::Exec) -> Result<(), replay::Error> {
        sqlx::query("DELETE FROM pinged_view")
            .execute(conn)
            .await
            .map_err(replay_persistence::db_error)?;
        Ok(())
    }

    async fn handle(
        &mut self,
        conn: &mut Self::Exec,
        events: &[PersistedEvent<Self::Event>],
    ) -> Result<(), replay::Error> {
        for event in events {
            sqlx::query("INSERT INTO pinged_view (event_id) VALUES ($1)")
                .bind(event.id)
                .execute(&mut *conn)
                .await
                .map_err(replay_persistence::db_error)?;
        }
        Ok(())
    }
}

// ── Fixtures ─────────────────────────────────────────────────────────────────

async fn pool_on(container: &TestDatabase) -> PgPool {
    PgPoolOptions::new()
        .max_connections(8)
        .acquire_timeout(OBSERVE_TIMEOUT)
        .connect(&container.url())
        .await
        .expect("Failed to connect to Postgres")
}

/// A store with the view registered at `version` and no background task, so a test
/// decides when a catch-up runs.
async fn store_with_view(pool: &PgPool, version: i32) -> PostgresEventStore {
    PostgresEventStore::builder(pool.clone())
        .projection_catch_up_interval(Duration::ZERO)
        .register(PingedView { version })
        .build()
        .await
        .expect("build must succeed")
}

/// Append one `Pinged` to `stream` through `cqrs`, and return its position.
async fn ping(pool: &PgPool, cqrs: &Cqrs<PostgresEventStore>, stream: &str, tag: &str) -> i64 {
    let id = ProbeUrn::new(stream).expect("a valid NSS");
    cqrs.execute::<Probe>(
        &id,
        replay::Metadata::default(),
        ProbeCommand::Ping {
            tag: tag.to_string(),
        },
        &(),
        None,
    )
    .await
    .expect("append must succeed");
    sqlx::query_scalar(
        "SELECT global_position FROM events \
          WHERE stream_id = $1 AND type = 'Pinged' ORDER BY stream_seq DESC LIMIT 1",
    )
    .bind(id.to_urn().to_string())
    .fetch_one(pool)
    .await
    .expect("the ping is in the log")
}

/// A Policy that echoes every `Pinged` into a stream of its own, so what it received is
/// readable from the log as the commands it dispatched.
fn echo(event: &replay_persistence::ObservedEvent<ProbeEvent>) -> Vec<Dispatch> {
    match &event.data {
        ProbeEvent::Pinged { tag } => vec![Dispatch::to::<Probe>(
            ProbeUrn::new(format!("{tag}-echo")).expect("a valid NSS"),
            ProbeCommand::Echo { tag: tag.clone() },
        )],
        ProbeEvent::Echoed { .. } => vec![],
    }
}

// ── Observations ─────────────────────────────────────────────────────────────

/// Every event's commit stamp, as text, in `global_position` order.
async fn stamps(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT commit_txid::text FROM events ORDER BY global_position LIMIT $1")
        .bind(OBSERVATION_LIMIT)
        .fetch_all(pool)
        .await
        .expect("reading the stamps must succeed")
}

/// Each registry row's `(caught_up_below, caught_up_version)`, by name.
async fn horizons(pool: &PgPool) -> Vec<(Option<String>, Option<i32>)> {
    sqlx::query_as("SELECT caught_up_below::text, caught_up_version FROM projections ORDER BY name")
        .fetch_all(pool)
        .await
        .expect("reading the registry must succeed")
}

async fn marks(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM projection_applied_transactions")
        .fetch_one(pool)
        .await
        .expect("counting the marks must succeed")
}

async fn event_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(pool)
        .await
        .expect("counting events must succeed")
}

/// `(rows, distinct events)` in the view: equal when nothing was applied twice.
async fn view_rows(pool: &PgPool) -> (i64, i64) {
    sqlx::query_as("SELECT COUNT(*), COUNT(DISTINCT event_id) FROM pinged_view")
        .fetch_one(pool)
        .await
        .expect("reading the view must succeed")
}

/// Leave the database as a restore of an old cluster's dump leaves it: every stored
/// transaction id shifted far above this server's counter. Stamps, horizons and marks
/// keep their relative order, as a dump keeps it.
async fn shift_stored_transaction_ids_far_ahead(pool: &PgPool) {
    let shift = FAR_AHEAD.to_string();
    for statement in [
        "UPDATE events SET commit_txid = (commit_txid::text::bigint + $1::bigint)::text::xid8",
        "UPDATE projections \
            SET caught_up_below = (caught_up_below::text::bigint + $1::bigint)::text::xid8 \
          WHERE caught_up_below IS NOT NULL",
        "UPDATE projection_applied_transactions \
            SET txid = (txid::text::bigint + $1::bigint)::text::xid8",
    ] {
        sqlx::query(statement)
            .bind(&shift)
            .execute(pool)
            .await
            .expect("simulating the restore must succeed");
    }
}

/// Whether every stamp names a transaction this server has not reached.
async fn every_stamp_is_far_ahead(pool: &PgPool) -> bool {
    sqlx::query_scalar("SELECT NOT EXISTS (SELECT 1 FROM events WHERE commit_txid < $1::xid8)")
        .bind(FAR_AHEAD.to_string())
        .fetch_one(pool)
        .await
        .expect("reading the stamps must succeed")
}

// ── The restored database ────────────────────────────────────────────────────

/// A database as the operator finds it right after the call: the harness's Policy runner is
/// stopped, nothing is deployed yet.
struct RestoredDatabase {
    harness: PolicyDaemonHarness,
    pool: PgPool,
    /// The positions of the ledger's pings, all echoed before the backup.
    ledger_pinged: Vec<i64>,
    /// The position of the side stream's one ping, appended while the Policy runner was
    /// down: the restored event past the Policy's cursor.
    side_pinged: i64,
    /// How many applied marks the appends left before the restore.
    marks_before: i64,
    /// What the call reported.
    report: RestoreReport,
}

/// The shape every test below starts from: a store with an inline projection and a Policy
/// run before the backup; one more append while the Policy runner is down; the restore
/// lands in a cluster whose counter is far below the dump's ids; the operator migrates
/// (already done here) and calls `after_logical_restore()`.
async fn restored_database() -> RestoredDatabase {
    let mut harness = PolicyDaemonHarness::start("after_logical_restore", |builder, policy| {
        builder
            .reconcile_every(SAFETY_NET)
            .register_policy_fn::<ProbeEvent, _>(
                policy,
                PolicySettings::new().starting_at(StartAt::Beginning),
                echo,
            )
    })
    .await;
    let pool = harness.pool().clone();

    // Before the backup: three pings, each applied live and echoed by the Policy.
    let store = store_with_view(&pool, 1).await;
    let cqrs = Cqrs::new(store.clone());
    let mut ledger_pinged = Vec::new();
    for tag in ["one", "two", "three"] {
        ledger_pinged.push(ping(&pool, &cqrs, LEDGER, tag).await);
    }
    harness
        .observe("the Policy to echo the three pings", || async {
            (harness.dispatches().await.len() == 3).then_some(())
        })
        .await;
    harness.await_passed(ledger_pinged[2]).await;
    assert_eq!(view_rows(&pool).await, (3, 3));
    assert_eq!(
        harness.place_in(&stream_urn(LEDGER)).await,
        Some(3),
        "the Policy has a place at the ledger's head"
    );

    // The Policy runner is down when one more append lands, in a stream it has no place
    // in; then the backup is taken with writers quiesced.
    harness.stop().await;
    let side_pinged = ping(&pool, &cqrs, SIDE, "aside").await;
    drop(cqrs);
    drop(store);
    assert_eq!(
        view_rows(&pool).await,
        (4, 4),
        "the side ping was applied live"
    );
    assert_eq!(harness.place_in(&stream_urn(SIDE)).await, None);
    let marks_before = marks(&pool).await;
    assert!(marks_before > 0, "the appends left marks");

    // Simulate the state a restore into another cluster leaves: the dump's ids far above
    // the new counter.
    shift_stored_transaction_ids_far_ahead(&pool).await;
    assert!(every_stamp_is_far_ahead(&pool).await);

    // Migrated, then the call.
    let report = PostgresEventStore::builder(pool.clone())
        .after_logical_restore()
        .await
        .expect("the call must succeed on a migrated schema");

    RestoredDatabase {
        harness,
        pool,
        ledger_pinged,
        side_pinged,
        marks_before,
        report,
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

/// The report counts what was reset, and the columns show it: every event carries the
/// sentinel, no registry row has a horizon, no mark is left.
#[tokio::test]
async fn the_call_restamps_every_event_clears_every_horizon_and_drops_every_mark_postgres_test() {
    let restored = restored_database().await;
    let pool = &restored.pool;

    let events = event_count(pool).await;
    assert_eq!(
        restored.report,
        RestoreReport {
            events_restamped: events as u64,
            projections_cleared: 1,
            applied_marks_dropped: restored.marks_before as u64,
        }
    );
    assert!(
        stamps(pool).await.iter().all(|stamp| stamp == SENTINEL),
        "every event carries the sentinel"
    );
    assert_eq!(horizons(pool).await, vec![(None, None)]);
    assert_eq!(marks(pool).await, 0);

    restored.harness.shutdown().await;
}

/// A second call before anything is deployed finds nothing of the old cluster left.
#[tokio::test]
async fn a_second_call_before_the_deploy_reports_zeros_and_changes_nothing_postgres_test() {
    let restored = restored_database().await;
    let pool = &restored.pool;
    let stamps_before = stamps(pool).await;

    let again = PostgresEventStore::builder(pool.clone())
        .after_logical_restore()
        .await
        .expect("a repeated call must succeed");

    assert_eq!(again, RestoreReport::default());
    assert_eq!(stamps(pool).await, stamps_before);
    assert_eq!(horizons(pool).await, vec![(None, None)]);
    assert_eq!(marks(pool).await, 0);

    restored.harness.shutdown().await;
}

/// The case the issue raises: a restored event past the Policy's cursor, in a stream
/// nothing touches again, is still delivered — the sweep finds it by position, the restamp
/// does not hide it. The stream the Policy had a place in is picked up from that place.
#[tokio::test]
async fn after_the_call_the_policy_resumes_from_its_place_postgres_test() {
    let mut restored = restored_database().await;
    let pool = restored.pool.clone();
    let mut pinged = restored.ledger_pinged.clone();
    pinged.push(restored.side_pinged);

    // Deploy: the store, then the Policy runner.
    let store = store_with_view(&pool, 1).await;
    let cqrs = Cqrs::new(store.clone());
    restored.harness.resume();

    // The side ping is delivered with no further append to its stream.
    restored
        .harness
        .await_dispatch_caused_by(restored.side_pinged)
        .await;
    restored.harness.await_passed(restored.side_pinged).await;
    assert_eq!(
        restored.harness.place_in(&stream_urn(SIDE)).await,
        Some(1),
        "the Policy's place in the side stream is its one event"
    );

    // New appends to the stream the Policy had a place in.
    for tag in ["four", "five"] {
        pinged.push(ping(&pool, &cqrs, LEDGER, tag).await);
    }
    restored
        .harness
        .observe("the Policy to echo the two new pings", || async {
            (restored.harness.dispatches().await.len() == 6).then_some(())
        })
        .await;
    let mut caused_by: Vec<i64> = restored
        .harness
        .dispatches()
        .await
        .iter()
        .map(|dispatch| dispatch.caused_by_position)
        .collect();
    caused_by.sort_unstable();
    pinged.sort_unstable();
    assert_eq!(
        caused_by, pinged,
        "each ping was received once: the three before the restore stay received, the one \
         past the cursor is found by the sweep, the two after it are delivered from the \
         Policy's place"
    );
    restored
        .harness
        .await_passed(pinged[pinged.len() - 1])
        .await;
    assert_eq!(
        restored.harness.place_in(&stream_urn(LEDGER)).await,
        Some(5)
    );

    drop(cqrs);
    drop(store);
    restored.harness.shutdown().await;
}

/// The first `build()` adopts the restored log as it stands: the view keeps its rows,
/// nothing is applied twice, nothing is owed, and after new appends it holds what a fresh
/// rebuild holds.
#[tokio::test]
async fn after_the_call_the_view_applies_nothing_twice_and_matches_a_rebuild_postgres_test() {
    let restored = restored_database().await;
    let pool = &restored.pool;

    // Deploy: the projection adopts the restored log.
    let store = store_with_view(pool, 1).await;
    assert_eq!(
        view_rows(pool).await,
        (4, 4),
        "adoption applies nothing twice"
    );
    assert_eq!(
        store.catch_up_projections().await.unwrap(),
        0,
        "nothing is owed after the adoption"
    );

    // New appends are applied live, as before.
    let cqrs = Cqrs::new(store.clone());
    ping(pool, &cqrs, LEDGER, "four").await;
    let before_rebuild = view_rows(pool).await;
    assert_eq!(before_rebuild, (5, 5));

    // The view holds what a fresh rebuild holds.
    drop(cqrs);
    drop(store);
    let _rebuilt = store_with_view(pool, 2).await;
    assert_eq!(view_rows(pool).await, before_rebuild);

    restored.harness.shutdown().await;
}

/// The three resets are one transaction: when the last of them fails, the events and the
/// registry rows are as they were.
#[tokio::test]
async fn a_failure_in_the_last_reset_leaves_the_events_and_the_registry_unchanged_postgres_test() {
    let container = postgres_database().await;
    let pool = pool_on(&container).await;
    MIGRATOR.run(&pool).await.expect("migrations must succeed");

    let store = store_with_view(&pool, 1).await;
    let cqrs = Cqrs::new(store.clone());
    ping(&pool, &cqrs, LEDGER, "one").await;
    ping(&pool, &cqrs, LEDGER, "two").await;
    drop(cqrs);
    drop(store);
    let stamps_before = stamps(&pool).await;
    let horizons_before = horizons(&pool).await;
    let marks_before = marks(&pool).await;
    assert!(stamps_before.iter().all(|stamp| stamp != SENTINEL));
    assert!(matches!(horizons_before.as_slice(), [(Some(_), Some(1))]));
    assert!(marks_before > 0);

    // The marks refuse to go: the last statement of the call fails.
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_delete() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'the marks refuse to go'; END $$; \
         CREATE TRIGGER marks_refuse_delete BEFORE DELETE ON projection_applied_transactions \
         FOR EACH STATEMENT EXECUTE FUNCTION refuse_delete()",
    )
    .execute(&pool)
    .await
    .expect("installing the trigger must succeed");

    PostgresEventStore::builder(pool.clone())
        .after_logical_restore()
        .await
        .expect_err("the call must fail when the marks cannot be dropped");

    assert_eq!(stamps(&pool).await, stamps_before, "no event was restamped");
    assert_eq!(
        horizons(&pool).await,
        horizons_before,
        "no horizon was cleared"
    );
    assert_eq!(marks(&pool).await, marks_before);
}

/// A dump taken before migration 0038 has neither the horizon columns nor the marks
/// table. The call does not skip them: it refuses, tells the operator to migrate first,
/// and changes nothing — `build()` needs the migration anyway.
#[tokio::test]
async fn a_schema_behind_migration_0038_is_refused_and_left_unchanged_postgres_test() {
    let container = postgres_database().await;
    let pool = pool_on(&container).await;
    migrations_through(BEFORE_CATCH_UP)
        .run(&pool)
        .await
        .expect("migrations up to the catch-up must succeed");

    let cqrs = Cqrs::new(PostgresEventStore::new(pool.clone()));
    ping(&pool, &cqrs, LEDGER, "one").await;
    let stamps_before = stamps(&pool).await;
    assert!(stamps_before.iter().all(|stamp| stamp != SENTINEL));

    let refused = PostgresEventStore::builder(pool.clone())
        .after_logical_restore()
        .await
        .expect_err("a schema behind 0038 must be refused");
    assert_eq!(
        refused.kind(),
        replay::ErrorKind::InvalidInput,
        "a schema to migrate is misuse, not something to retry: {refused:?}"
    );
    assert!(
        refused.to_string().contains("migration 0038"),
        "the error names the migration to run first: {refused}"
    );
    assert_eq!(
        stamps(&pool).await,
        stamps_before,
        "nothing was changed on the schema that was refused"
    );

    // Migrated, the same call goes through.
    MIGRATOR
        .run(&pool)
        .await
        .expect("the rest of the migrations must succeed");
    let report = PostgresEventStore::builder(pool.clone())
        .after_logical_restore()
        .await
        .expect("the call must succeed once migrated");
    assert_eq!(report.events_restamped, 1);
    assert!(stamps(&pool).await.iter().all(|stamp| stamp == SENTINEL));
}
