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
async fn restore_from_a_cluster_far_ahead(pool: &PgPool) {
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

// ── Tests ────────────────────────────────────────────────────────────────────

/// The whole shape: a store with an inline projection and a Policy run before the backup;
/// the restore lands in a cluster whose counter is far below the dump's ids; the operator
/// migrates (already done here), calls `after_logical_restore()`, deploys. The projection
/// adopts the restored log without applying anything twice, and the Policy picks up the
/// stream it had a place in from that place.
#[tokio::test]
async fn after_the_call_the_policy_resumes_from_its_place_and_the_view_applies_nothing_twice_postgres_test(
) {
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
    let mut pinged = Vec::new();
    for tag in ["one", "two", "three"] {
        pinged.push(ping(&pool, &cqrs, LEDGER, tag).await);
    }
    harness
        .observe("the Policy to echo the three pings", || async {
            (harness.dispatches().await.len() == 3).then_some(())
        })
        .await;
    assert_eq!(view_rows(&pool).await, (3, 3));
    assert_eq!(
        harness.place_in("urn:probe:ledger").await,
        Some(3),
        "the Policy has a place at the ledger's head"
    );

    // The backup is taken with writers quiesced, and restored into another cluster.
    harness.stop().await;
    drop(cqrs);
    drop(store);
    let marks_before = marks(&pool).await;
    assert!(marks_before > 0, "the appends left marks");
    restore_from_a_cluster_far_ahead(&pool).await;
    assert!(every_stamp_is_far_ahead(&pool).await);

    // Migrate, then the call.
    let report = PostgresEventStore::builder(pool.clone())
        .after_logical_restore()
        .await
        .expect("the call must succeed on a migrated schema");
    let events = event_count(&pool).await;
    assert_eq!(
        report,
        RestoreReport {
            events_restamped: events as u64,
            projections_cleared: 1,
            applied_marks_dropped: marks_before as u64,
        }
    );
    assert!(
        stamps(&pool).await.iter().all(|stamp| stamp == SENTINEL),
        "every event carries the sentinel"
    );
    assert_eq!(horizons(&pool).await, vec![(None, None)]);
    assert_eq!(marks(&pool).await, 0);

    // A second call finds nothing to change.
    let again = PostgresEventStore::builder(pool.clone())
        .after_logical_restore()
        .await
        .expect("a repeated call must succeed");
    assert_eq!(again, RestoreReport::default());

    // Then deploy: the projection adopts the restored log as it stands.
    let store = store_with_view(&pool, 1).await;
    let cqrs = Cqrs::new(store.clone());
    assert_eq!(
        view_rows(&pool).await,
        (3, 3),
        "adoption applies nothing twice"
    );
    assert_eq!(
        store.catch_up_projections().await.unwrap(),
        0,
        "nothing is owed after the adoption"
    );
    harness.resume();

    // New appends to the stream the Policy had a place in.
    for tag in ["four", "five"] {
        pinged.push(ping(&pool, &cqrs, LEDGER, tag).await);
    }
    harness
        .observe("the Policy to echo the two new pings", || async {
            (harness.dispatches().await.len() == 5).then_some(())
        })
        .await;
    let mut caused_by: Vec<i64> = harness
        .dispatches()
        .await
        .iter()
        .map(|dispatch| dispatch.caused_by_position)
        .collect();
    caused_by.sort_unstable();
    assert_eq!(
        caused_by, pinged,
        "each ping was received once: the three before the restore stay received, the two \
         after it are delivered from the Policy's place"
    );
    assert_eq!(harness.place_in("urn:probe:ledger").await, Some(5));

    // The view holds what a fresh rebuild holds.
    let before_rebuild = view_rows(&pool).await;
    assert_eq!(before_rebuild, (5, 5));
    drop(cqrs);
    drop(store);
    let _rebuilt = store_with_view(&pool, 2).await;
    assert_eq!(view_rows(&pool).await, before_rebuild);

    harness.shutdown().await;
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
        replay::ErrorKind::Unavailable,
        "{refused:?}"
    );
    assert!(
        refused.to_string().contains("migration"),
        "the error tells the operator to run the migrations first: {refused}"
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
