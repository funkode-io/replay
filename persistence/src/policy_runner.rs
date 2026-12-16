//! The native Policy runner.
//!
//! Where [`crate::policy`] is the portable *contract* (no Postgres/tokio types),
//! this module is the server-side *runtime*: it reads the global event feed,
//! routes events through registered [`Policy`]s, executes the [`Dispatch`]es they
//! return through [`Cqrs`], stamps causation metadata, and advances each policy's
//! persisted cursor.
//!
//! This is the #77 walking skeleton: a single, manual [`PolicyRunner::drain`].
//! The background daemon, leadership election, batching, and NOTIFY wake-ups are
//! later slices that build on this substrate.

use std::any::{Any, TypeId};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::num::NonZeroU32;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use futures::FutureExt;
use serde_json::{Map, Value};
use sqlx::{Pool, Postgres, QueryBuilder, Row};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use replay::{Aggregate, Dispatch, Metadata, ObservedEvent, Policy};

use crate::command_middleware::Causation;
use crate::policy::{
    AggregateClosurePolicy, ClosurePolicy, PolicySettings, RegisteredPolicy, StartAt,
};
use crate::policy_frontier::{
    discovered_from_sweep, recovering, Discovered, Nominations, PollPlan,
};
use crate::policy_liveness::{
    Beat, HeartbeatColumns, HeartbeatWriter, LivenessHandle, LivenessRegistry, WorkerLiveness,
};
use crate::policy_narration::{Narration, Poll, Record, PROGRESS_EVERY};
use crate::{Cqrs, PersistedEvent, PostgresEventStore, StreamFilter};

mod bulk_lane;

/// Erased, services-bound execution path for one aggregate type.
///
/// Registered via [`PolicyRunnerBuilder::register_services`], which captures the
/// concrete aggregate `A` *and* its `Services`. At drain time the runner looks up
/// the executor by the [`Dispatch`]'s [`TypeId`] and hands the dispatch over; the
/// executor takes the `(A::StreamId, A::Command)` pair back out of it and runs it
/// through [`Cqrs::execute`]. The pair is moved rather than borrowed, which is why the
/// whole dispatch crosses this seam.
trait AggregateExecutor: Send + Sync {
    fn execute<'a>(
        &'a self,
        cqrs: &'a Cqrs<PostgresEventStore>,
        dispatch: Dispatch,
        metadata: Metadata,
    ) -> BoxFuture<'a, Result<(), replay::Error>>;

    /// Open a session that executes commands against one instance of this aggregate,
    /// loading it once for a reaction or a bulk batch (ADR-0034).
    fn session<'a>(&'a self, cqrs: &'a Cqrs<PostgresEventStore>) -> Box<dyn TargetSession + 'a>;
}

struct TypedExecutor<A: Aggregate> {
    services: A::Services,
}

impl<A> AggregateExecutor for TypedExecutor<A>
where
    A: Aggregate + 'static,
    A::Error: Into<replay::Error>,
    A::StreamId: 'static,
    A::Command: 'static,
    A::Services: Send + Sync + 'static,
{
    fn execute<'a>(
        &'a self,
        cqrs: &'a Cqrs<PostgresEventStore>,
        dispatch: Dispatch,
        metadata: Metadata,
    ) -> BoxFuture<'a, Result<(), replay::Error>> {
        Box::pin(async move {
            let expected_version = dispatch.expected_version();
            let (id, command) = dispatch.into_parts::<A>().map_err(|_| {
                replay::Error::internal("policy dispatch payload type mismatch")
                    .with_operation("policy_execute")
            })?;

            cqrs.execute::<A>(&id, metadata, command, &self.services, expected_version)
                .await
                .map(|_| ())
                .map_err(Into::into)
        })
    }

    fn session<'a>(&'a self, cqrs: &'a Cqrs<PostgresEventStore>) -> Box<dyn TargetSession + 'a> {
        Box::new(TypedSession::<A> {
            cqrs,
            services: &self.services,
            loaded: None,
        })
    }
}

/// Commands executed one after another against one aggregate instance, which is loaded
/// once and kept between them.
///
/// [`AggregateExecutor::session`] opens one per target stream for an online reaction
/// or bulk batch.
trait TargetSession: Send {
    fn execute<'s>(
        &'s mut self,
        dispatch: Dispatch,
        metadata: Metadata,
        retry: Box<dyn FnOnce() -> Option<Dispatch> + Send + 's>,
    ) -> BoxFuture<'s, Result<(), replay::Error>>;
}

/// The [`TargetSession`] of aggregate `A`.
struct TypedSession<'a, A: Aggregate> {
    cqrs: &'a Cqrs<PostgresEventStore>,
    services: &'a A::Services,
    /// The aggregate as the last command that committed left it, with its stream
    /// version. Taken out while a command runs and put back only when it commits: a
    /// command that fails, or whose future is dropped on a timeout, may have folded in
    /// events whose append rolled back, so the next command loads the aggregate afresh.
    loaded: Option<crate::cqrs::Loaded<A>>,
}

impl<A> TargetSession for TypedSession<'_, A>
where
    A: Aggregate + 'static,
    A::Error: Into<replay::Error>,
    A::StreamId: 'static,
    A::Command: 'static,
    A::Services: Send + Sync + 'static,
{
    fn execute<'s>(
        &'s mut self,
        dispatch: Dispatch,
        metadata: Metadata,
        retry: Box<dyn FnOnce() -> Option<Dispatch> + Send + 's>,
    ) -> BoxFuture<'s, Result<(), replay::Error>> {
        Box::pin(async move {
            let expected_version = dispatch.expected_version();
            let (id, command) = dispatch.into_parts::<A>().map_err(|_| {
                replay::Error::internal("policy dispatch payload type mismatch")
                    .with_operation("policy_execute")
            })?;

            // A command that names the version it expects is decided as `execute` decides
            // it — on the stream at that version — so it is never served from the cache,
            // and the cached instance is dropped: this command may move the stream.
            if expected_version.is_some() {
                self.loaded = None;
                self.cqrs
                    .execute::<A>(&id, metadata, command, self.services, expected_version)
                    .await
                    .map_err(Into::into)?;
                return Ok(());
            }

            let result = self
                .cqrs
                .execute_cached(
                    &mut self.loaded,
                    &id,
                    metadata.clone(),
                    command,
                    self.services,
                    expected_version,
                )
                .await
                .map_err(Into::into);
            match result {
                Err(error) if error.kind() == replay::ErrorKind::Conflict => {
                    let Some(dispatch) = retry() else {
                        return Err(error);
                    };
                    let (id, command) = dispatch.into_parts::<A>().map_err(|_| error)?;
                    self.cqrs
                        .execute_cached(
                            &mut self.loaded,
                            &id,
                            metadata,
                            command,
                            self.services,
                            None,
                        )
                        .await
                        .map_err(Into::into)
                }
                result => result,
            }
        })
    }
}

#[derive(PartialEq, Eq, Hash)]
struct DispatchTarget<S = String> {
    aggregate_type: TypeId,
    stream_id: S,
}

impl<'a> DispatchTarget<&'a str> {
    fn of(dispatch: &'a Dispatch) -> Self {
        // PostgreSQL keys streams by full text. Urn equality ignores optional components.
        Self {
            aggregate_type: dispatch.target(),
            stream_id: dispatch.target_stream_id().as_str(),
        }
    }

    fn into_owned(self) -> DispatchTarget {
        DispatchTarget {
            aggregate_type: self.aggregate_type,
            stream_id: self.stream_id.to_owned(),
        }
    }
}

impl DispatchTarget {
    fn as_borrowed(&self) -> DispatchTarget<&str> {
        DispatchTarget {
            aggregate_type: self.aggregate_type,
            stream_id: &self.stream_id,
        }
    }
}

// Bound the number of retained aggregate instances independently of reaction fan-out.
const MAX_REACTION_SESSIONS: usize = 16;

#[derive(Default)]
struct ReactionSessions<'a>(VecDeque<(DispatchTarget, Box<dyn TargetSession + 'a>)>);

impl<'a> ReactionSessions<'a> {
    fn position(&self, target: &DispatchTarget) -> Option<usize> {
        self.0.iter().position(|(key, _)| key == target)
    }

    fn take(&mut self, target: &DispatchTarget) -> Option<Box<dyn TargetSession + 'a>> {
        if let Some(index) = self.position(target) {
            return self.0.remove(index).map(|(_, session)| session);
        }
        None
    }

    fn keep(&mut self, target: DispatchTarget, session: Box<dyn TargetSession + 'a>) {
        if self.0.len() == MAX_REACTION_SESSIONS {
            self.0.pop_front();
        }
        self.0.push_back((target, session));
    }
}

struct SharedDispatch<'a, 's> {
    sessions: &'s mut ReactionSessions<'a>,
    target: DispatchTarget,
    policy: &'s RegisteredPolicy,
    ordinal: usize,
}

/// Postgres NOTIFY channel used to wake waiting policy tasks after an append.
/// Policy tasks LISTEN on this channel; `PostgresEventStore::store_events`
/// fires a NOTIFY on it after every successful commit.
pub const REPLAY_NOTIFY_CHANNEL: &str = "replay_events";

/// How often a replica writes the durable heartbeat for the Policies it leads,
/// unless the consumer sets another cadence
/// ([`PolicyRunnerBuilder::with_heartbeat`]).
///
/// Five seconds costs one statement per beat per replica — 0.2 a second — and
/// lets a consumer call a Leader gone after three missed beats, well inside the
/// time anybody notices. It is deliberately unrelated to the poll interval: a
/// deployment polling every 30s still wants its liveness answered in seconds.
pub const HEARTBEAT_CADENCE: Duration = Duration::from_secs(5);

/// The longest a beat waits for the cursor row before giving up the tick, when
/// half the cadence would be longer still.
const HEARTBEAT_LOCK_WAIT: Duration = Duration::from_secs(1);

/// The shortest cadence a consumer may ask for
/// ([`PolicyRunnerBuilder::with_heartbeat`]).
///
/// Ten beats a second is already far past what any staleness threshold can use,
/// and below it the beat stops being a report and becomes a write loop against
/// the row the checkpoint uses.
pub const HEARTBEAT_MIN_CADENCE: Duration = Duration::from_millis(100);

/// The `error_kind` written to `policy_dead_letters` when a reaction **panicked**
/// rather than returning an error.
///
/// The two demand different responses, so they are not merged into one kind: a
/// returned error is usually data (the reaction worked, the command was refused
/// or the dependency was down), a panic is usually a defect in the reaction
/// itself. Distinct from every [`replay::ErrorKind`] rendering, so
/// `WHERE error_kind = 'Panic'` finds exactly the reactions that blew up.
pub const PANIC_ERROR_KIND: &str = "Panic";

/// The `error_kind` written to `policy_dead_letters` when a dispatch was
/// **abandoned on its timeout** rather than returning an error.
///
/// Distinct from every [`replay::ErrorKind`] rendering and from
/// [`PANIC_ERROR_KIND`]: a hang is diagnosed by looking at what the command was
/// waiting for, and nothing else could carry that — a command that never
/// returned produced no error to take a kind from.
pub const TIMEOUT_ERROR_KIND: &str = "Timeout";

// ─────────────────────────────────────────────────────────────────────────────

/// Builds a [`PolicyRunner`] by registering aggregate services and policies.
pub struct PolicyRunnerBuilder {
    cqrs: Cqrs<PostgresEventStore>,
    pool: Pool<Postgres>,
    policies: Vec<Arc<RegisteredPolicy>>,
    executors: HashMap<TypeId, Arc<dyn AggregateExecutor>>,
    notifications: bool,
    heartbeat: Option<Duration>,
    replica_id: Option<String>,
    supervision: WorkerSupervision,
    on_escalation: EscalationHook,
    reconcile_cadence: Duration,
    reconcile_window: NonZeroU32,
}

impl PolicyRunnerBuilder {
    /// Register the `Services` for aggregate `A`, enabling policies to dispatch
    /// commands to it. The runner owns the services and injects them when it
    /// executes a [`Dispatch::to::<A>`].
    pub fn register_services<A>(mut self, services: A::Services) -> Self
    where
        A: Aggregate + 'static,
        A::Error: Into<replay::Error>,
        A::StreamId: 'static,
        A::Command: 'static,
        A::Services: Send + Sync + 'static,
    {
        self.executors
            .insert(TypeId::of::<A>(), Arc::new(TypedExecutor::<A> { services }));
        self
    }

    /// Register a policy, and the [`PolicySettings`] the runner drives it with. Its
    /// `name` becomes the stable cursor key.
    ///
    /// Takes an [`AggregatePolicy`](replay::AggregatePolicy) too — the blanket impl in
    /// `es-replay` makes one a `Policy` — so a single-target rule needs no registration
    /// of its own.
    ///
    /// ```rust,ignore
    /// builder.register_policy(
    ///     DepositFee,
    ///     PolicySettings::new().starting_at(StartAt::Beginning),
    /// )
    /// ```
    pub fn register_policy<P>(mut self, policy: P, settings: PolicySettings) -> Self
    where
        P: Policy + 'static,
    {
        self.policies
            .push(Arc::new(RegisteredPolicy::new(policy, settings)));
        self
    }

    /// Disable the `LISTEN/NOTIFY` latency optimisation; the daemon will use
    /// the fixed poll interval only, with no `PgListener` connection.
    ///
    /// Useful in environments where `pg_notify` is unavailable or for
    /// deterministic testing without a NOTIFY wakeup.
    pub fn without_notifications(mut self) -> Self {
        self.notifications = false;
        self
    }

    /// Replace the cadence of the durable heartbeat ([`HEARTBEAT_CADENCE`]).
    ///
    /// The cadence is deliberately independent of the poll interval and of what
    /// any worker is doing: a beat that slowed down when a worker got busy could
    /// not be used to tell busy from dead, which is the only thing it is for. A
    /// consumer reads a Leader as gone after some multiple of this — three beats
    /// is the usual choice — so shortening it shortens detection, at one
    /// statement per beat per replica.
    ///
    /// Floored at [`HEARTBEAT_MIN_CADENCE`]: a cadence of zero is a write loop
    /// rather than a fast heartbeat, and turning the durable half off is
    /// [`without_heartbeat`](Self::without_heartbeat) rather than a cadence
    /// nobody could serve.
    pub fn with_heartbeat(mut self, cadence: Duration) -> Self {
        if cadence < HEARTBEAT_MIN_CADENCE {
            tracing::warn!(
                asked_ms = cadence.as_millis() as u64,
                using_ms = HEARTBEAT_MIN_CADENCE.as_millis() as u64,
                "heartbeat cadence below the floor; using the floor. To stop writing \
                 the heartbeat entirely, call without_heartbeat()"
            );
        }
        self.heartbeat = Some(cadence.max(HEARTBEAT_MIN_CADENCE));
        self
    }

    /// Replace how often each Policy compares one reconciliation window
    /// (`REPLAY_POLICY_RECONCILE_SECS`, else 300 s).
    ///
    /// [`Duration::ZERO`] compares on every poll. That is for tests: a test that moves a
    /// place by hand is then answered on the next poll instead of waiting out a cadence.
    pub fn reconcile_every(mut self, cadence: Duration) -> Self {
        self.reconcile_cadence = cadence;
        self
    }

    /// Maximum stream rows per reconciliation statement. Defaults to 10,000.
    /// Typed policies scan up to this many rows per tracked type before merging the window.
    /// Larger windows shorten safety-net recovery at the cost of more work per cadence.
    pub fn reconcile_window(mut self, window: NonZeroU32) -> Self {
        self.reconcile_window = window;
        self
    }

    /// Stop writing the durable heartbeat altogether. Liveness stays readable
    /// from [`PolicyRunnerDaemon::liveness`]; nothing about this process becomes
    /// readable from the database.
    pub fn without_heartbeat(mut self) -> Self {
        self.heartbeat = None;
        self
    }

    /// Name this replica in the heartbeat's `led_by`, so an operator reading a
    /// beat knows whose logs to open.
    ///
    /// Defaults to `HOSTNAME`, which is the pod name under Kubernetes. When
    /// neither is set the column is left null rather than carrying an invented
    /// identity.
    pub fn replica_id(mut self, replica_id: impl Into<String>) -> Self {
        self.replica_id = Some(replica_id.into());
        self
    }

    /// Replace the default [`WorkerSupervision`]: how long the runner waits
    /// before restarting a worker that died outside its reaction, and how many
    /// such restarts it allows within a window before giving up on it.
    pub fn with_worker_supervision(mut self, supervision: WorkerSupervision) -> Self {
        self.supervision = supervision;
        self
    }

    /// Replace what happens when a worker is down for good: it died more often
    /// than its [`WorkerSupervision`] budget allows, or the lock manager that
    /// elects it has stopped ([`EscalationReason`]).
    ///
    /// The hook is called once per Policy, on the supervisor's task, after the
    /// stop has been recorded in [`PolicyRunnerDaemon::stopped_workers`]. It runs
    /// in place of the default, which **exits the process** with
    /// [`ESCALATION_EXIT_CODE`] — the only outcome that releases the Policy's
    /// advisory lock, so that a standby replica can take it over ([ADR-0019]).
    ///
    /// **A hook that returns leaves the Policy stopped in every replica**, so it
    /// must arrange the ending itself: fail a liveness probe, drain and exit,
    /// page someone.
    ///
    /// A test that starts a daemon should install a hook here for the same
    /// reason: a test binary is a process, and the default ends it.
    ///
    /// [ADR-0019]: https://github.com/funkode-io/replay/blob/main/docs/adr/0019-escalation-is-a-consumer-hook-that-exits-by-default.md
    ///
    /// ```rust,ignore
    /// runner_builder.on_escalation(|escalation| {
    ///     tracing::error!(policy = %escalation.policy, "policy is down: {}", escalation.reason);
    ///     liveness_probe.fail();          // Kubernetes restarts the pod, which exits it
    /// })
    /// ```
    pub fn on_escalation<F>(mut self, hook: F) -> Self
    where
        F: Fn(&Escalation) + Send + Sync + 'static,
    {
        self.on_escalation = Arc::new(hook);
        self
    }

    /// Register a policy using a **closure** instead of a full [`Policy`] impl.
    ///
    /// This is the low-ceremony path for simple, single-aggregate reactions where
    /// writing a dedicated struct + `impl Policy` would be boilerplate:
    ///
    /// ```rust,ignore
    /// runner_builder
    ///     .register_policy_fn::<BankAccountEvent, _>(
    ///         "deposit_fee",
    ///         PolicySettings::new().starting_at(StartAt::Beginning),
    ///         |event| match &event.data {
    ///             BankAccountEvent::Deposited { amount } => vec![
    ///                 Dispatch::to::<FeeLedger>(ledger_id.clone(), ChargeFee { amount: amount * 0.01 })
    ///             ],
    ///             _ => vec![],
    ///         },
    ///     )
    /// ```
    ///
    /// The closure runs through the exact same runner machinery as a `Policy` impl:
    /// causation stamping, failure handling, batching, advisory lock, etc.
    pub fn register_policy_fn<E, F>(
        self,
        name: impl Into<String>,
        settings: PolicySettings,
        react: F,
    ) -> Self
    where
        E: replay::Event + 'static,
        F: Fn(&ObservedEvent<E>) -> Vec<Dispatch> + Send + Sync + 'static,
    {
        self.register_policy(
            ClosurePolicy {
                name: name.into(),
                react,
                _phantom: std::marker::PhantomData,
            },
            settings,
        )
    }

    /// Register a closure policy that names the aggregate it commands, so the closure
    /// returns `(StreamId, Command)` pairs instead of building [`Dispatch`]es.
    ///
    /// The typed twin of [`register_policy_fn`](Self::register_policy_fn), and the one
    /// to reach for when every command of the reaction goes to one aggregate: a test
    /// asserts the closure's return value with `==`. A reaction addressing several
    /// aggregate types stays on `register_policy_fn`.
    ///
    /// ```rust,ignore
    /// runner_builder.register_aggregate_policy_fn::<BankAccountEvent, FeeLedger, _>(
    ///     "deposit_fee",
    ///     PolicySettings::new().starting_at(StartAt::Beginning),
    ///     |event| match &event.data {
    ///         BankAccountEvent::Deposited { amount } => {
    ///             vec![(ledger_id.clone(), ChargeFee { amount: amount * 0.01 })]
    ///         }
    ///         _ => vec![],
    ///     },
    /// )
    /// ```
    pub fn register_aggregate_policy_fn<E, A, F>(
        self,
        name: impl Into<String>,
        settings: PolicySettings,
        react: F,
    ) -> Self
    where
        E: replay::Event + 'static,
        A: Aggregate + 'static,
        A::StreamId: 'static,
        A::Command: 'static,
        F: Fn(&ObservedEvent<E>) -> Vec<(A::StreamId, A::Command)> + Send + Sync + 'static,
    {
        self.register_policy(
            AggregateClosurePolicy::<E, A, F> {
                name: name.into(),
                react,
                dispatch_metadata: None,
                _phantom: std::marker::PhantomData,
            },
            settings,
        )
    }

    /// The same, for a reaction that stamps its own metadata on the commands it issues.
    ///
    /// `dispatch_metadata` runs **once per reaction**, before the pairs become
    /// dispatches, so a correlation id minted there is the same on every command that
    /// reaction issues; the runner then merges it with causation metadata, rejecting
    /// colliding top-level keys. It is what
    /// [`Dispatch::with_metadata`] is to `register_policy_fn`.
    ///
    /// ```rust,ignore
    /// runner_builder.register_aggregate_policy_fn_with_metadata::<BankAccountEvent, FeeLedger, _, _>(
    ///     "deposit_fee",
    ///     PolicySettings::new(),
    ///     |event| Some(Metadata::new(json!({ "source_stream": event.stream_id.to_string() }))),
    ///     |event| vec![(ledger_id.clone(), ChargeFee { amount: 1.0 })],
    /// )
    /// ```
    pub fn register_aggregate_policy_fn_with_metadata<E, A, M, F>(
        self,
        name: impl Into<String>,
        settings: PolicySettings,
        dispatch_metadata: M,
        react: F,
    ) -> Self
    where
        E: replay::Event + 'static,
        A: Aggregate + 'static,
        A::StreamId: 'static,
        A::Command: 'static,
        M: Fn(&ObservedEvent<E>) -> Option<Metadata> + Send + Sync + 'static,
        F: Fn(&ObservedEvent<E>) -> Vec<(A::StreamId, A::Command)> + Send + Sync + 'static,
    {
        self.register_policy(
            AggregateClosurePolicy::<E, A, F> {
                name: name.into(),
                react,
                dispatch_metadata: Some(Box::new(dispatch_metadata)),
                _phantom: std::marker::PhantomData,
            },
            settings,
        )
    }

    pub fn build(self) -> PolicyRunner {
        PolicyRunner {
            cqrs: self.cqrs,
            pool: self.pool,
            policies: self.policies,
            executors: self.executors,
            notifications: self.notifications,
            heartbeat: self.heartbeat,
            replica_id: self.replica_id,
            supervision: self.supervision,
            on_escalation: self.on_escalation,
            reconcile_cadence: self.reconcile_cadence,
            reconcile_window: self.reconcile_window,
            drained: tokio::sync::Mutex::new(HashMap::new()),
        }
    }
}

/// Outcome of [`PolicyRunner::retry_dead_letter`] for the row it was called
/// for. The replay it reports on settled every row of that row's reaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadLetterRetry {
    /// The row's command succeeded, or the aggregate now declines it with a
    /// `BusinessRuleViolation`, or the reaction no longer emits it: the row was
    /// archived into `discarded_dead_letters` (reason `retried`).
    Resolved,
    /// The row's command failed permanently again: an existing row was updated
    /// in place with **its own** fresh error and its retry count incremented; a
    /// command the reaction had not parked before got a row of its own, untried.
    /// Either way no row was duplicated, and the row stays retryable.
    StillFailing,
    /// Another writer parked this row's command while the replay ran — a
    /// delivery of the event, or another retry of the same reaction — so what is
    /// parked is not what this retry concluded, and is no staler than it. The
    /// row is left as that writer wrote it: settling it would archive a failure
    /// nobody retried, or overwrite it with an error from a replay that started
    /// earlier (funkode-io/replay#227). Retry again to act on what is parked now.
    Superseded,
    /// The replay met a command a middleware answered [`Busy`](replay::ErrorKind::Busy)
    /// for — not now, rather than wrong (ADR-0036). Nothing was settled: every row of
    /// the reaction is left parked exactly as it was, its retry count included, so a
    /// retry made during maintenance does nothing and loses nothing. Retry again once
    /// the middleware lets commands through.
    Busy,
    /// No dead-letter row matched the supplied id: nothing to do.
    NotFound,
}

/// Outcome of [`PolicyRunner::discard_dead_letter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadLetterDiscard {
    /// The dead-letter row was archived into `discarded_dead_letters` (reason
    /// `discarded`) — a soft delete, not a hard delete.
    Discarded,
    /// No dead-letter row matched the supplied id: nothing to do.
    NotFound,
}

/// Summary of a bulk [`PolicyRunner::retry_policy_dead_letters`] run, counted in
/// **reactions** — a reaction being one replay of one Policy's reaction to one
/// event, however many of its commands were parked.
///
/// The unit is stated in the field names because it differs from
/// [`PolicyStatus::dead_letter_count`](crate::PolicyStatus::dead_letter_count),
/// which counts parked commands (rows).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DeadLetterRetrySummary {
    /// Reactions whose every parked row resolved and was archived (reason
    /// `retried`).
    pub reactions_resolved: usize,
    /// Reactions with at least one row still parked after the replay. A reaction
    /// whose replay met a busy command is counted in
    /// [`reactions_busy`](Self::reactions_busy) instead, though its rows are parked too.
    pub reactions_still_failing: usize,
    /// Reactions whose replay met a [`Busy`](replay::ErrorKind::Busy) command and
    /// settled nothing: every row left parked as it was ([`DeadLetterRetry::Busy`]).
    pub reactions_busy: usize,
}

/// Native runner that drives registered policies against the event feed.
pub struct PolicyRunner {
    cqrs: Cqrs<PostgresEventStore>,
    pool: Pool<Postgres>,
    policies: Vec<Arc<RegisteredPolicy>>,
    executors: HashMap<TypeId, Arc<dyn AggregateExecutor>>,
    notifications: bool,
    /// How often the durable heartbeat is written, or `None` when the consumer
    /// turned it off.
    heartbeat: Option<Duration>,
    /// What the heartbeat writes in `led_by`.
    replica_id: Option<String>,
    supervision: WorkerSupervision,
    /// What the consumer does about a worker this runner has given up on.
    on_escalation: EscalationHook,
    /// How often each Policy compares one window.
    reconcile_cadence: Duration,
    reconcile_window: NonZeroU32,
    /// Where each policy's search had got to at the end of the last [`Self::drain`].
    ///
    /// A daemon worker keeps this for its leadership term; a manual drain has no term, so
    /// the runner keeps it instead. Dropping it between calls would reset the rotation
    /// that shares a poll between its discovery sources, and a batch too small to divide
    /// between them would then hand every slot to the same source for ever
    /// (funkode-io/replay#231 review).
    drained: tokio::sync::Mutex<HashMap<String, PolicyProgress>>,
}

/// Handle for background policy tasks spawned by [`PolicyRunner::start_polling`].
pub struct PolicyRunnerDaemon {
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    stopped: StoppedWorkers,
    liveness: LivenessRegistry,
}

impl PolicyRunnerDaemon {
    /// Signal all policy tasks to stop and await their completion.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks {
            let _ = task.await;
        }
    }

    /// The workers the runner has given up on, in the order they stopped.
    ///
    /// A worker that dies outside its reaction is restarted (see
    /// [`WorkerSupervision`]); one that dies more often than its budget allows is
    /// named here instead. Nothing is reacting for those policies, and nothing in
    /// this process will start them again.
    ///
    /// Every entry here was also escalated through the hook
    /// ([`PolicyRunnerBuilder::on_escalation`]), which by default ends the
    /// process — so a consumer reads a non-empty list only after replacing that
    /// default with one that returns.
    pub fn stopped_workers(&self) -> Vec<StoppedWorker> {
        self.stopped.snapshot()
    }

    /// What each of this process's workers is doing: leading, standing by,
    /// restarting, stopped or unknown, with the instant each last finished a
    /// poll ([`WorkerLiveness`]).
    ///
    /// This is the [Liveness] axis — "is this worker running" — and it is known
    /// only here: it is published from memory by the workers themselves and is
    /// never derived from the operational tables. [`crate::PolicyStatusStore`]
    /// answers the other one, "is this Policy moving", from the tables alone.
    /// Neither implies the other: a [Standby] runs and advances nothing, and a
    /// [Leader] parked in front of a hole runs and advances nothing either.
    ///
    /// Every registered Policy appears, including one whose worker has not
    /// reached its first election ([`Liveness::Unknown`](crate::Liveness::Unknown)). A Policy another
    /// replica leads is [`Liveness::StandingBy`](crate::Liveness::StandingBy) here — a standby is healthy and
    /// deliberately idle, and reading it as down is the false alarm this
    /// accessor exists to prevent.
    ///
    /// ```rust,ignore
    /// for worker in daemon.liveness() {
    ///     tracing::info!(
    ///         policy = %worker.policy,
    ///         liveness = %worker.liveness,
    ///         last_poll_secs = worker.last_polled_at.map(|at| at.elapsed().as_secs()),
    ///         "policy worker"
    ///     );
    /// }
    /// ```
    ///
    /// [Liveness]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#liveness
    /// [Standby]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#standby
    /// [Leader]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#leader
    pub fn liveness(&self) -> Vec<WorkerLiveness> {
        self.liveness.snapshot()
    }
}

// ── Worker supervision ───────────────────────────────────────────────────────

/// How the runner supervises a worker that dies for a reason the per-event path
/// cannot contain — a panic in the drain loop, in cursor I/O, in the feed read.
///
/// Such a death kills the worker task. The runner restarts it, which costs at
/// most a checkpoint's worth of re-delivery because the restarted worker resumes
/// from the last durable checkpoint. Restarting is bounded twice over:
///
/// - each attempt waits [`initial_backoff`](Self::initial_backoff), doubled per
///   restart already spent in the window and capped at
///   [`max_backoff`](Self::max_backoff);
/// - at most [`max_restarts`](Self::max_restarts) restarts are allowed within
///   [`restart_window`](Self::restart_window); past that the worker stays down,
///   is named by [`PolicyRunnerDaemon::stopped_workers`] and is escalated
///   ([`PolicyRunnerBuilder::on_escalation`]).
///
/// The budget is per worker, and so is everything a restart touches: it re-reads
/// one policy's cursor and no other's, and leadership is unaffected because the
/// advisory locks live on the process's shared lock-manager session rather than
/// on the worker task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerSupervision {
    max_restarts: u32,
    window: Duration,
    initial_backoff: Duration,
    max_backoff: Duration,
}

impl Default for WorkerSupervision {
    /// Five restarts a minute, backing off from 100 ms to at most 30 s: a
    /// transient fault is ridden out without a human, while a worker dying from a
    /// defect stops within about a minute instead of hiding in a restart loop.
    fn default() -> Self {
        Self {
            max_restarts: 5,
            window: Duration::from_secs(60),
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(30),
        }
    }
}

impl WorkerSupervision {
    /// How many restarts are allowed within [`restart_window`](Self::restart_window).
    ///
    /// `0` disables restarting: the first death stops the worker for good.
    pub fn max_restarts(mut self, max_restarts: u32) -> Self {
        self.max_restarts = max_restarts;
        self
    }

    /// The sliding window the restart budget is counted over. A restart older
    /// than this stops counting against it, so a worker that dies once a day is
    /// restarted every day.
    ///
    /// `Duration::ZERO` means no window: restarts never age out, so
    /// [`max_restarts`](Self::max_restarts) bounds the worker's whole life. A
    /// zero window must not read as "every restart has already expired", which
    /// would make the budget unbounded.
    pub fn restart_window(mut self, window: Duration) -> Self {
        self.window = window;
        self
    }

    /// How long the runner waits before the first restart in a window; each
    /// further restart in the same window doubles it.
    pub fn initial_backoff(mut self, initial_backoff: Duration) -> Self {
        self.initial_backoff = initial_backoff;
        self
    }

    /// The ceiling the doubling backoff stops at.
    pub fn max_backoff(mut self, max_backoff: Duration) -> Self {
        self.max_backoff = max_backoff;
        self
    }

    /// Backoff before the `restarts`-th restart of the current window (1-based).
    fn backoff_for(&self, restarts: u32) -> Duration {
        let doublings = restarts.saturating_sub(1).min(31);
        self.initial_backoff
            .saturating_mul(1u32 << doublings)
            .min(self.max_backoff)
    }
}

/// A worker the runner has given up on: it died more often than its
/// [`WorkerSupervision`] budget allows, so it was not restarted again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoppedWorker {
    /// The policy whose worker stopped. Nothing is reacting to its feed.
    pub policy: String,
    /// How many times it was restarted before the budget ran out.
    pub restarts: u32,
}

/// The stopped workers, shared by the supervisors that record one and the
/// [`PolicyRunnerDaemon`] a consumer reads them from.
///
/// Bounded by the number of registered policies: a supervisor records exactly
/// one entry, and then it is done.
#[derive(Clone, Default)]
struct StoppedWorkers(Arc<Mutex<Vec<StoppedWorker>>>);

impl StoppedWorkers {
    fn record(&self, policy: &str, restarts: u32) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(StoppedWorker {
                policy: policy.to_string(),
                restarts,
            });
    }

    fn snapshot(&self) -> Vec<StoppedWorker> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

// ── Escalation ───────────────────────────────────────────────────────────────

/// Exit code the default escalation hook ends the process with.
///
/// `EX_SOFTWARE` from `sysexits.h`: a defect in the service, told apart from the
/// `1` an ordinary error exit uses, so a crash-looping pod's exit code says which
/// of the two it is.
pub const ESCALATION_EXIT_CODE: i32 = 70;

/// A Policy whose worker is down for good, handed to the consumer's escalation
/// hook.
///
/// One per worker: a supervisor escalates once and then stops supervising, so a
/// hook that counts its invocations counts Policies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Escalation {
    /// The Policy nothing is reacting for.
    pub policy: String,
    /// What the runner gave up on.
    pub reason: EscalationReason,
}

/// Why a worker is down for good.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EscalationReason {
    /// The worker died with its [`WorkerSupervision`] budget already spent:
    /// `restarts` restarts had been made within the window, and this death is the
    /// one none was left for. `cause` is its panic message.
    ///
    /// The worker therefore died `restarts + 1` times, and `restarts` is `0` when
    /// the budget was `max_restarts(0)` and the first death was terminal.
    BudgetExhausted { restarts: u32, cause: String },
    /// The lock manager that elects this worker has itself stopped for good, so
    /// the worker can never be elected again. No restart was attempted: there is
    /// nothing in this process left to restart it into.
    Abandoned,
}

impl EscalationReason {
    /// Restarts spent before giving up — zero when none was ever attempted.
    fn restarts(&self) -> u32 {
        match self {
            Self::BudgetExhausted { restarts, .. } => *restarts,
            Self::Abandoned => 0,
        }
    }
}

impl fmt::Display for EscalationReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BudgetExhausted { restarts, cause } => write!(
                f,
                "the worker died with its restart budget spent \
                 ({restarts} used in the window); cause: {cause}"
            ),
            Self::Abandoned => {
                f.write_str("the lock manager that elects the worker has stopped for good")
            }
        }
    }
}

/// What a consumer does about a Policy the runner has given up on.
///
/// Runs on the supervisor's task, after the stop has been recorded, so it may
/// end the process without losing the report.
type EscalationHook = Arc<dyn Fn(&Escalation) + Send + Sync>;

/// End the process, which is the only outcome that frees the Policy.
///
/// Leadership is held by this process's lock-manager session, not by the worker
/// task ([ADR-0008]), so a stopped worker's replica keeps the advisory lock and
/// no [Standby] takes over. Exiting drops the session, which releases the lock.
///
/// [ADR-0008]: https://github.com/funkode-io/replay/blob/main/docs/adr/0008-policy-runner-shared-connection-leadership.md
/// [Standby]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#standby
fn exit_the_process() -> EscalationHook {
    Arc::new(|escalation: &Escalation| {
        tracing::error!(
            policy = %escalation.policy,
            reason = %escalation.reason,
            exit_code = ESCALATION_EXIT_CODE,
            "escalating: exiting so this process releases the policy's advisory lock \
             and a standby replica can take it over"
        );
        std::process::exit(ESCALATION_EXIT_CODE);
    })
}

/// Why a supervised task came back of its own accord.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// It was asked to stop, or the daemon that owns it is gone. Nothing to
    /// supervise: this is the end of the line for that task.
    Shutdown,
    /// Something it depends on has stopped for good — for a worker, the lock
    /// manager that elects it. Restarting cannot help, so the stop is published
    /// rather than retried.
    Abandoned,
}

/// What the supervisor does about a worker that just died.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestartDecision {
    /// Restart after `backoff`; this is restart number `restarts` in the window.
    Restart { backoff: Duration, restarts: u32 },
    /// The budget is spent: `restarts` restarts already happened in this window
    /// and the worker stays down.
    Exhausted { restarts: u32 },
}

/// One worker's restart budget: the restarts it has spent inside the current
/// window.
///
/// Bounded by `max_restarts` entries — the budget is declared exhausted rather
/// than recording one past it — and entries are dropped as they age out of the
/// window.
struct RestartBudget {
    supervision: WorkerSupervision,
    spent: VecDeque<Instant>,
}

impl RestartBudget {
    fn new(supervision: WorkerSupervision) -> Self {
        Self {
            supervision,
            spent: VecDeque::new(),
        }
    }

    /// Charge a death that happened at `now` to the budget.
    fn record_death(&mut self, now: Instant) -> RestartDecision {
        while !self.supervision.window.is_zero()
            && self
                .spent
                .front()
                .is_some_and(|spent| now.duration_since(*spent) >= self.supervision.window)
        {
            self.spent.pop_front();
        }

        let already_spent = self.spent.len() as u32;
        if already_spent >= self.supervision.max_restarts {
            return RestartDecision::Exhausted {
                restarts: already_spent,
            };
        }

        self.spent.push_back(now);
        let restarts = already_spent + 1;
        RestartDecision::Restart {
            backoff: self.supervision.backoff_for(restarts),
            restarts,
        }
    }
}

impl PolicyRunner {
    /// Begin configuring a runner bound to `cqrs` (and its connection pool).
    pub fn builder(cqrs: Cqrs<PostgresEventStore>) -> PolicyRunnerBuilder {
        let pool = cqrs.store().pool().clone();
        PolicyRunnerBuilder {
            cqrs,
            pool,
            policies: Vec::new(),
            executors: HashMap::new(),
            notifications: true,
            heartbeat: Some(HEARTBEAT_CADENCE),
            replica_id: std::env::var("HOSTNAME").ok().filter(|id| !id.is_empty()),
            supervision: WorkerSupervision::default(),
            on_escalation: exit_the_process(),
            reconcile_cadence: resolve_reconcile_cadence(),
            reconcile_window: DEFAULT_RECONCILE_WINDOW,
        }
    }

    /// Manually drain every registered policy once.
    ///
    /// For each policy: find the streams it is behind on, read each one's events past the
    /// place it has reached, `react`, execute the returned dispatches through [`Cqrs`],
    /// and advance that stream's place — one event at a time, advancing only after that
    /// event's commands have committed (at-least-once delivery; reactions must be
    /// idempotent).
    ///
    /// **The runner remembers where each policy's search had got to**, so repeated calls
    /// behave like a daemon's successive polls: the streams one call could not finish are
    /// looked at by the next, late-write candidates are checked after each sweep, and the
    /// full comparison's rotation carries on rather than restarting. A fresh runner starts
    /// the search afresh — from what is stored, never from the beginning.
    ///
    /// Always compares, wrapping once from the saved rotation until a candidate batch
    /// or a complete pass. A caught-up pass costs roughly `ceil(tracked / window)`
    /// statements plus boundary probes before delivery starts.
    ///
    /// A command a middleware answers [`Busy`](replay::ErrorKind::Busy) for is held here
    /// exactly as a daemon's worker holds it (ADR-0036): the call does not return until
    /// the middleware lets the command through. Nothing is parked meanwhile, so dropping
    /// the future — under a timeout of the caller's, say — loses nothing; the next drain
    /// delivers the event again.
    ///
    /// Returns how many dispatches **committed** across all policies — a progress
    /// signal, not an audit. A delivery that fails does not contribute its
    /// partial work: a permanent failure counts only the dispatches that
    /// committed before it, an exhausted retry budget counts nothing for that
    /// event, and a contained panic likewise counts nothing. The cursor, not this
    /// number, is what records what was processed.
    pub async fn drain(&self) -> Result<usize, replay::Error> {
        let mut total = 0;
        for policy in &self.policies {
            if policy.lanes().online() {
                total += self.drain_policy(policy.as_ref()).await?;
            }
            if policy.lanes().bulk() {
                bulk_lane::register(&self.pool, policy).await?;
                total += bulk_lane::BulkDelivery {
                    cqrs: &self.cqrs,
                    pool: &self.pool,
                    executors: &self.executors,
                    policy: policy.as_ref(),
                }
                .drain(&StandDown::never())
                .await?;
            }
        }
        Ok(total)
    }

    /// Re-run a parked dead letter's reaction against current state, settling
    /// every row that reaction parked.
    ///
    /// Loads the dead-letter row `id`, looks up its owning policy by name, and
    /// replays the reaction of the event it pinned **once** through the same
    /// [`Cqrs`] path the live drain uses — taking no advisory lock and never
    /// touching `policy_cursors`. A reaction is `(policy_name, event_id)`, so
    /// the rows settled are every row that pair parked, not only `id`: the by-id
    /// and the bulk path must not conclude different things from one replay
    /// (ADR-0021).
    ///
    /// The replay **carries on past a failure**, as the drain does, and each row
    /// is then settled by its own command's outcome:
    ///
    /// - the command succeeds, is declined with a `BusinessRuleViolation`, or is
    ///   no longer emitted by the reaction at all → the row is **archived** into
    ///   `discarded_dead_letters` with reason `retried`.
    /// - it fails permanently again → the row is **updated in place** with its
    ///   own fresh error; no second row is ever inserted, and the row stays
    ///   retryable.
    /// - it **hangs** → it is abandoned on the same dispatch timeout the drain
    ///   applies, so a bulk retry of parked hangs returns instead of wedging the
    ///   operator's call. The row is updated to [`TIMEOUT_ERROR_KIND`], without
    ///   the drain's re-attempts: an operator retries.
    /// - the reaction **panics** → the dispatches that concluded before it still
    ///   settle their own rows; every other row of the group is updated to
    ///   [`PANIC_ERROR_KIND`] and the panic's message. The panic never reaches
    ///   the caller, so a bulk retry continues with the next reaction.
    /// - a command is **busy** — a middleware answered `Busy` → the replay stops
    ///   there and settles **nothing**: every row of the group is left parked as it
    ///   was, retry count included, and the row reports [`DeadLetterRetry::Busy`]. A
    ///   retry never holds the way the drain does; it is the operator's call, and it
    ///   answers rather than waits (ADR-0036).
    ///
    /// A row that names no dispatch — parked before the identity migration, or
    /// parked for a panic in `react` itself — is settled by the replay as a
    /// whole: archived when nothing failed, re-parked with the replay's first
    /// failure otherwise.
    ///
    /// A dispatch that **fails and has no row** gets one. The replay runs the
    /// policy as its code defines it now, so a deploy between the park and the
    /// retry can make the reaction fail on a command it never parked; the retry
    /// parks it exactly as the drain would, and reports the reaction still
    /// failing. This is the only insert a retry makes: a row for a command
    /// already parked is never duplicated — and two concurrent retries of the
    /// same reaction settle it the same way, since the table now keys a parked
    /// command and the second insert leaves the first writer's row as it stands,
    /// reported [`DeadLetterRetry::Superseded`] (ADR-0024).
    ///
    /// Settling a row that already existed stamps its `retry_count` and
    /// `last_retried_at`, the archived copy included, so what has already been
    /// tried survives the error message being overwritten. A row this retry
    /// *parks* carries neither: it is a first parking, born untried exactly as
    /// the drain's rows are, and the column counts retries made on a row, not
    /// executions of a command.
    ///
    /// Re-execution safety comes from the target's idempotent command shape (the
    /// command carries a key the rule reads off the triggering event, ADR-0027) plus
    /// the optimistic-concurrency check in [`Cqrs::execute`], so retrying an
    /// already-applied reaction is a no-op.
    ///
    /// Returns the outcome for the row `id` names, and
    /// [`DeadLetterRetry::NotFound`] when no row matches it. Returns a clear
    /// error (never panics) when the dead letter's policy is not registered on
    /// this runner, when a reproduced dispatch targets an aggregate whose
    /// services are not registered, or when the pinned triggering event can no
    /// longer be found.
    pub async fn retry_dead_letter(&self, id: i64) -> Result<DeadLetterRetry, replay::Error> {
        const OPERATION: &str = "retry_dead_letter";

        let Some(row) = sqlx::query(
            "SELECT policy_name, global_position, event_id \
             FROM policy_dead_letters WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(crate::db_error)?
        else {
            return Ok(DeadLetterRetry::NotFound);
        };

        let reaction = ParkedReaction {
            policy_name: row.get("policy_name"),
            global_position: row.get("global_position"),
            event_id: row.get("event_id"),
        };
        let settled = self.retry_reaction(reaction, OPERATION, Some(id)).await?;

        // The row `id` names is normally in the group this replay settled; it is
        // absent when a concurrent discard took it out between the SELECT above
        // and the group read, which is the same nothing-to-do as an absent id.
        Ok(settled.asked_about.unwrap_or(DeadLetterRetry::NotFound))
    }

    /// Replay one reaction and settle every row it parked.
    ///
    /// The group is read here rather than by the caller, so the by-id and the
    /// bulk path settle exactly the same set. `asked_about` names the row a
    /// by-id retry wants the outcome of: the group is **folded** rather than
    /// returned, since it is not a set worth holding (funkode-io/replay#228).
    async fn retry_reaction(
        &self,
        reaction: ParkedReaction,
        operation: &'static str,
        asked_about: Option<i64>,
    ) -> Result<ReactionSettlement, replay::Error> {
        // The group as it stands before anything is re-executed, in a fixed
        // number of bytes ([`GroupDigest`]). A reaction whose every row was
        // discarded between the caller's read and this one has nothing left to
        // settle, and replaying it would dispatch commands on behalf of rows an
        // operator has just retired.
        let before = group_digest(&self.pool, &reaction).await?;
        if before.rows == 0 {
            return Ok(ReactionSettlement::default());
        }

        let ParkedReaction {
            policy_name,
            global_position,
            event_id,
        } = &reaction;
        let (policy_name, global_position, event_id) =
            (policy_name.as_str(), *global_position, *event_id);

        let policy = self
            .policies
            .iter()
            .find(|p| p.name() == policy_name)
            .ok_or_else(|| {
                replay::Error::invalid_input(
                    "no registered policy matches the dead letter's policy_name",
                )
                .with_operation(operation)
                .with_context("policy", policy_name)
            })?;

        let Some(raw) = load_event_by_id(&self.pool, event_id).await? else {
            // A deletion of the event's stream that committed since the group was read
            // deleted the group with it (ADR-0033): nothing is left to settle, as for a
            // group discarded meanwhile. A group still parked against an event that is
            // gone is one nothing in this library removed, and is reported.
            if group_digest(&self.pool, &reaction).await?.rows == 0 {
                return Ok(ReactionSettlement::default());
            }
            return Err(replay::Error::not_found(
                "triggering event for dead letter no longer exists",
            )
            .with_operation(operation)
            .with_context("policy", policy_name)
            .with_context("event_id", event_id));
        };

        // Reproduce and execute every dispatch the reaction now yields, carrying
        // on past a failure exactly as the forward drain does: stopping at the
        // first one is what used to lose the later commands' errors. A missing
        // executor is an operator misconfiguration (a clear error to the caller),
        // distinct from a dispatch that executes but fails permanently (which
        // re-parks its row in place).
        //
        // The concluded dispatches live outside the `catch_unwind` for the reason
        // the drain's do (ADR-0016): a panicking command handler settles the
        // replay by unwinding, and what its siblings concluded first must settle
        // their rows rather than vanish with the stack.
        let concluded = ReplayedDispatches::default();
        let attempt = AssertUnwindSafe(async {
            let delivery = Delivery {
                cqrs: &self.cqrs,
                pool: &self.pool,
                executors: &self.executors,
                policy_name,
                dispatch_timeout: resolve_dispatch_timeout(policy.settings()),
                // A retry never holds: it is the operator's call, and it answers busy
                // instead of waiting for the middleware.
                stand_down: &StandDown::never(),
            };
            for (ordinal, dispatch) in policy.react_erased(&raw).into_iter().enumerate() {
                if !self.executors.contains_key(&dispatch.target()) {
                    return Err(replay::Error::invalid_input(
                        "no services registered for the aggregate targeted by a policy dispatch",
                    )
                    .with_operation(operation)
                    .with_context("policy", policy_name)
                    .with_context("aggregate", dispatch.aggregate_name()));
                }

                let identity = DispatchIdentity::of(ordinal, &dispatch);
                concluded.dispatching(identity.clone());
                let outcome = match delivery
                    .execute_dispatch_within(global_position, &raw, dispatch, None)
                    .await
                {
                    Ok(()) => None,
                    // Not now (ADR-0036): the replay stops here and settles nothing.
                    // The dispatches after this one would meet the same middleware,
                    // and what the ones before it concluded would settle only part
                    // of a reaction that has not been tried as a whole.
                    Err(busy) if busy.busy() => return Ok(Some(busy.to_string())),
                    // Stale reaction: the aggregate now declines it. A clean
                    // resolution, so the row it belongs to is archived.
                    Err(declined) if declined.declined() => None,
                    Err(failure) => Some(Settlement::of(&failure)),
                };
                concluded.push(identity, outcome);
            }
            Ok(None)
        })
        .catch_unwind()
        .await;

        let replay = match attempt {
            Ok(result) => match result? {
                Some(reason) => {
                    tracing::info!(
                        policy   = %policy_name,
                        event_id = %event_id,
                        global_position,
                        reason   = %reason,
                        "retried policy reaction met a busy command; leaving every \
                         dead letter it parked as it was"
                    );
                    // The row asked about is busy if it is still parked; one a
                    // concurrent discard took out while the replay ran is gone, and
                    // says so, as a settlement that matched nothing does.
                    let asked = match asked_about {
                        Some(id) => Some(match unsettled(&self.pool, id).await? {
                            DeadLetterRetry::NotFound => DeadLetterRetry::NotFound,
                            _ => DeadLetterRetry::Busy,
                        }),
                        None => None,
                    };
                    return Ok(ReactionSettlement {
                        busy: true,
                        asked_about: asked,
                        ..Default::default()
                    });
                }
                None => Replay::Ran(concluded.take(None)),
            },
            Err(payload) => {
                let message = panic_message(&*payload);
                tracing::error!(
                    policy   = %policy_name,
                    event_id = %event_id,
                    global_position,
                    panic    = %message,
                    "retried policy reaction panicked; every dead letter it did not \
                     resolve first stays parked"
                );
                Replay::Panicked {
                    concluded: concluded.take(Some(&message)),
                    message,
                }
            }
        };

        self.settle(&reaction, before, replay, asked_about).await
    }

    /// Settle each row of a reaction's group with what the replay concluded for
    /// **its** command, and park what failed with no row to settle.
    ///
    /// One transaction, so a database error part-way through leaves the group as
    /// the replay found it. Without that, a row archived early and an insert that
    /// then failed would take a still-failing command out of the table with
    /// nothing put back: the drain is long past the event and would never park it
    /// again.
    ///
    /// The group is settled a page at a time and never held whole
    /// (funkode-io/replay#228), so what guards it against a writer that moved it
    /// is not a per-row version but the pair a snapshot and a digest make: the
    /// [digest](GroupDigest) `before` catches what moved while the replay ran,
    /// and the transaction's snapshot catches what moves while it settles. A
    /// group that moved settles **nothing** — every row of it is reported
    /// [`DeadLetterRetry::Superseded`], which is one reaction still failing
    /// (ADR-0025).
    async fn settle(
        &self,
        reaction: &ParkedReaction,
        before: GroupDigest,
        replay: Replay,
        asked_about: Option<i64>,
    ) -> Result<ReactionSettlement, replay::Error> {
        let mut replay = replay;
        let moved = match self
            .settle_unmoved(reaction, before, &mut replay, asked_about)
            .await
        {
            Ok(Some(settled)) => return Ok(settled),
            // The group was already something else when the settlement read it.
            Ok(None) => "before the settlement began",
            // Postgres saw a writer move a row out from under the snapshot
            // before this transaction could, and refused it the inconsistent
            // read: the same conclusion, reached by the server — except when
            // what moved the group took the last row with it. Then there is
            // nothing left to settle and nowhere else for this replay's
            // failures to be recorded, so it is attempted once more against the
            // group as it now stands. A rolled-back settlement claimed nothing.
            Err(error) if error.kind() == replay::ErrorKind::Conflict => {
                let emptied = group_digest(&self.pool, reaction).await?;
                if emptied.rows == 0 {
                    replay.forget_claims();
                    match self
                        .settle_unmoved(reaction, emptied, &mut replay, asked_about)
                        .await
                    {
                        Ok(Some(settled)) => return Ok(settled),
                        // Rows again: it is a moved group after all.
                        Ok(None) => {}
                        Err(again) if again.kind() == replay::ErrorKind::Conflict => {}
                        Err(again) => return Err(again),
                    }
                }
                "while it was settling"
            }
            Err(error) => return Err(error),
        };

        tracing::info!(
            policy   = %reaction.policy_name,
            event_id = %reaction.event_id,
            moved,
            "a reaction moved while its retry replayed it; settling none of its \
             rows, so the writer that moved it keeps what it wrote"
        );
        Ok(ReactionSettlement {
            any_still_failing: true,
            asked_about: match asked_about {
                Some(id) => Some(unsettled(&self.pool, id).await?),
                None => None,
            },
            ..Default::default()
        })
    }

    /// The settlement itself, on one snapshot of a group nobody else is writing:
    /// `Some` when it ran, `None` when the group had already moved.
    async fn settle_unmoved(
        &self,
        reaction: &ParkedReaction,
        before: GroupDigest,
        replay: &mut Replay,
        asked_about: Option<i64>,
    ) -> Result<Option<ReactionSettlement>, replay::Error> {
        let mut settled = ReactionSettlement::default();
        let (mut tx, locked) = begin_settlement(&self.pool, reaction).await?;
        // A group emptied under the replay has no row to settle and no row to
        // mismatch about: every failure the replay found is one nothing speaks
        // for, and parking those is what the loop below is. Leaving it to "the
        // next retry" would leave nothing to retry — a discarded reaction is not
        // enumerable, and the drain is long past the event.
        if locked != before && locked.rows > 0 {
            return Ok(None);
        }

        // Which rows of the group name each dispatch the replay ran, read once
        // under the lock: a count over a page would answer for the page
        // ([`Replay::settlement_for`]).
        let naming = count_rows_naming(&mut tx, reaction, replay.concluded()).await?;

        for phase in [GroupPhase::Naming, GroupPhase::Nameless] {
            let mut after = 0;
            loop {
                let rows = load_parked_page(&mut tx, reaction, phase, after).await?;
                let Some(last) = rows.last().map(|row| row.id) else {
                    break;
                };
                let exhausted = (rows.len() as i64) < RETRY_ROW_PAGE_SIZE;
                after = last;

                for row in rows {
                    let outcome = match row.identity.as_ref() {
                        // The command this row was parked for ran again: its own
                        // outcome settles it.
                        Some(identity) => {
                            replay.settlement_for(identity, rows_naming(&naming, identity))
                        }
                        // The row names no command, so only the replay as a
                        // whole can settle it.
                        None => replay.verdict(),
                    };

                    // The group is locked and was verified unchanged, so every
                    // one of these statements matches its row; `unsettled` is
                    // the defence in depth for the day that stops being true.
                    let settlement = match outcome {
                        None => {
                            if move_dead_letter_to_archive(&mut *tx, row.id, "retried").await? {
                                DeadLetterRetry::Resolved
                            } else {
                                unsettled(&mut *tx, row.id).await?
                            }
                        }
                        Some(Settlement {
                            error_kind,
                            error_message,
                        }) => {
                            if re_park_dead_letter(&mut *tx, row.id, &error_kind, &error_message)
                                .await?
                            {
                                DeadLetterRetry::StillFailing
                            } else {
                                unsettled(&mut *tx, row.id).await?
                            }
                        }
                    };
                    settled.record(row.id, settlement, asked_about);
                }

                if exhausted {
                    break;
                }
            }
        }

        // A replay is the drain's equal, so it parks what failed: a dispatch
        // that failed and no row spoke for is a command this reaction did not
        // park before — the policy's code changed between the park and the
        // retry, which is the whole point of replaying the reaction as defined
        // now (ADR-0007). Without this it would be executed, fail, and leave
        // nothing behind while the retry reported the reaction resolved.
        //
        // The locks cover the rows that existed; this one is a row that does
        // not, so what guards it is the key itself: a command that acquired a
        // row while the replay ran has one from a writer whose error is no
        // staler than this one's, and the insert leaves it as it stands.
        for unclaimed in replay.unclaimed_failures() {
            let parked = write_dead_letter(
                &mut *tx,
                DeadLetterWrite {
                    policy_name: &reaction.policy_name,
                    global_position: reaction.global_position,
                    event_id: reaction.event_id,
                    identity: Some(&unclaimed.identity),
                    error_kind: &unclaimed.settlement.error_kind,
                    error_message: &unclaimed.settlement.error_message,
                    parking: Parking::Retry,
                },
            )
            .await?;
            // The event went with its stream while the replay ran (ADR-0033): there is
            // nothing left to park this command against, and nobody left to retry it.
            let Some(parked) = parked else {
                tracing::info!(
                    policy   = %reaction.policy_name,
                    event_id = %reaction.event_id,
                    command  = unclaimed.identity.command_name,
                    "a retried reaction failed on a command it had not parked, but its \
                     triggering event has been deleted with its stream; parking nothing"
                );
                continue;
            };
            tracing::warn!(
                policy    = %reaction.policy_name,
                event_id  = %reaction.event_id,
                aggregate = unclaimed.identity.aggregate_name,
                target    = %unclaimed.identity.target_stream_id,
                command   = unclaimed.identity.command_name,
                error     = %unclaimed.settlement.error_message,
                dead_letter_id = parked.id,
                superseded = parked.conflicted,
                "a retried reaction failed on a command it had not parked; parking it, \
                 or leaving the row another writer parked for it meanwhile"
            );
            settled.record(
                parked.id,
                if parked.conflicted {
                    DeadLetterRetry::Superseded
                } else {
                    DeadLetterRetry::StillFailing
                },
                asked_about,
            );
        }

        tx.commit().await.map_err(crate::db_error)?;

        Ok(Some(settled))
    }

    /// Discard a parked dead letter without re-running its reaction.
    ///
    /// Pure bookkeeping: **archives** the dead-letter row `id` into
    /// `discarded_dead_letters` (reason `discarded`) in a single statement —
    /// a soft delete that removes it from the active set the status read model
    /// scans while keeping the audit trail. Unlike
    /// [`retry_dead_letter`](Self::retry_dead_letter) it performs **no**
    /// `react`, executes **no** command, and therefore produces **no** new
    /// aggregate event. It takes no advisory lock and never touches
    /// `policy_cursors`. Once the row leaves the active table,
    /// [`PolicyStatusStore::list`](crate::PolicyStatusStore::list) reports the policy leaving `Degraded`
    /// exactly as it does after a successful retry.
    ///
    /// Returns [`DeadLetterDiscard::NotFound`] when no active row matches `id`
    /// — a defined no-op, never a panic.
    pub async fn discard_dead_letter(&self, id: i64) -> Result<DeadLetterDiscard, replay::Error> {
        if move_dead_letter_to_archive(&self.pool, id, "discarded").await? {
            Ok(DeadLetterDiscard::Discarded)
        } else {
            Ok(DeadLetterDiscard::NotFound)
        }
    }

    /// Bulk-retry every reaction `policy_name` has parked, oldest-first.
    ///
    /// The unit is the **reaction**, not the row: the policy's parked rows are
    /// grouped by the reaction they came from — `(policy_name, event_id)`, since
    /// the event a reaction is a pure function of already identifies it
    /// (ADR-0003) — and each reaction is replayed **once** however many of its
    /// commands are parked, in ascending `global_position` order. Every row of a
    /// group is then settled from that one replay exactly as
    /// [`retry_dead_letter`](Self::retry_dead_letter) defines; this method adds
    /// only enumeration and ordering. It takes no advisory lock and never
    /// touches `policy_cursors`.
    ///
    /// Returns a [`DeadLetterRetrySummary`] counting **reactions**, as this run
    /// settled them: one whose every row was archived is resolved, one with any
    /// row still parked is still failing, and one whose replay met a
    /// [`Busy`](replay::ErrorKind::Busy) command is busy, its rows left as they were
    /// ([`DeadLetterRetry::Busy`]). A busy reaction does not stop the run: the next
    /// one is replayed, and answers for itself. `reactions_still_failing == 0` and
    /// `reactions_busy == 0` together say the run settled everything it read — a busy
    /// reaction settled nothing and is still parked — not that the table is empty now: a
    /// delivery parking a command while the run walks, or one statement after it
    /// returns, is a row the count cannot have seen. `PolicyStatus` is what
    /// answers "is anything parked", and the next bulk retry picks it up. A
    /// policy with no parked dead letters is a clean no-op (a zero summary), and
    /// so is a reaction whose rows were all discarded concurrently: it is
    /// skipped without being replayed.
    ///
    /// The backlog this drains is the one an outage leaves — one parked reaction
    /// per event the downstream refused — so the enumeration is **paged**:
    /// `RETRY_PAGE_SIZE` (100) reactions are read at a time, settled, and the next
    /// page read from the last `(global_position, event_id)` of the previous
    /// one. Nothing here grows with the size of the backlog. A page settles
    /// before the next is read, so a reaction re-parked by this run is behind
    /// the keyset and is not replayed twice.
    /// The walk is bounded at both ends: a page at a time, and never past the
    /// last reaction parked when the call began. Retries take no advisory lock,
    /// so the policy's worker keeps parking reactions *above* the keyset while
    /// this runs — without a high-water mark an operator's call would chase a
    /// failing policy indefinitely instead of draining what they asked it to.
    pub async fn retry_policy_dead_letters(
        &self,
        policy_name: &str,
    ) -> Result<DeadLetterRetrySummary, replay::Error> {
        const OPERATION: &str = "retry_policy_dead_letters";

        let mut summary = DeadLetterRetrySummary::default();
        let Some(backlog) = last_parked_position(&self.pool, policy_name).await? else {
            return Ok(summary);
        };
        let mut after = ReactionKeyset::start();

        loop {
            let page = load_parked_reactions(&self.pool, policy_name, after, backlog).await?;
            let Some(last) = page.last().map(ReactionKeyset::after) else {
                return Ok(summary);
            };
            after = last;

            for reaction in page {
                let settled = self.retry_reaction(reaction, OPERATION, None).await?;

                if settled.busy {
                    summary.reactions_busy += 1;
                } else if settled.any_still_failing {
                    summary.reactions_still_failing += 1;
                } else if settled.any_resolved {
                    summary.reactions_resolved += 1;
                }
                // A group whose every row was taken concurrently settled
                // nothing: there is no reaction left to count either way.
            }
        }
    }

    /// Start one long-lived worker task per registered policy, backed by two
    /// shared per-process connections rather than two connections per policy.
    ///
    /// The steady-state connection footprint is **constant** in the number of
    /// policies `P`, not `O(2P)`, which is what previously exhausted a shared
    /// SQLx pool when many policies were registered:
    ///
    /// - **One shared lock-manager connection** holds every policy's
    ///   `pg_advisory_lock`. Postgres session advisory locks are per-session and a
    ///   single session may hold many distinct lock keys, so one pinned connection
    ///   elects leadership for all `P` policies. Each key is tried independently,
    ///   so **different policies may still lead on different instances**, and
    ///   **exactly one** instance leads each policy (single-consumer correctness
    ///   for the ordered global feed). The manager publishes per-policy leadership
    ///   on a [`watch`] channel that each worker observes.
    /// - **One shared `PgListener` connection** receives `NOTIFY` and fans each
    ///   wakeup out to every worker in-process via a [`broadcast`] channel, instead
    ///   of one listener connection per policy. A missed or lagged broadcast is
    ///   harmless: the worker still wakes on the poll `interval` (polling is the
    ///   correctness baseline; `NOTIFY` is only a latency hint).
    ///
    /// **Leader failover is automatic**: the advisory locks are session-scoped, so
    /// when a leader process dies its lock-manager connection drops and releases
    /// all of its locks at once; a standby's lock manager acquires them on its next
    /// tick and each worker resumes from its stored cursor. The trade-off relative
    /// to the previous per-policy design is coarser failover granularity — a single
    /// instance's policies fail over together — which is acceptable because each
    /// policy is still recovered independently and exactly once.
    ///
    /// Use [`PolicyRunnerDaemon::shutdown`] to stop all tasks cleanly. Shutdown
    /// releases the held advisory locks so a standby can take over without waiting
    /// for a TCP-level session timeout.
    pub fn start_polling(&self, interval: Duration) -> PolicyRunnerDaemon {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut tasks = Vec::with_capacity(self.policies.len() + 2);
        let stopped_workers = StoppedWorkers::default();
        let liveness = LivenessRegistry::default();
        // One answer per process about the consumer's schema, shared across
        // restarts of the beat task.
        let heartbeat_columns = HeartbeatColumns::default();

        // ── Shared NOTIFY listener: one connection, broadcast fan-out ─────────
        // A single PgListener receives every append NOTIFY and rebroadcasts it to
        // all worker tasks. Workers that lag simply fall back to interval polling.
        let wake_tx = if self.notifications {
            let (wake_tx, _) = broadcast::channel::<()>(16);
            let pool = self.pool.clone();
            let listener_shutdown_rx = shutdown_rx.clone();
            let tx = wake_tx.clone();
            tasks.push(tokio::spawn(supervise(
                SupervisedTask {
                    kind: "notify listener",
                    policy: None,
                    stopped: stopped_workers.clone(),
                    liveness: None,
                    on_escalation: Arc::clone(&self.on_escalation),
                },
                self.supervision,
                shutdown_rx.clone(),
                move || {
                    tokio::spawn(run_notify_listener(
                        pool.clone(),
                        tx.clone(),
                        listener_shutdown_rx.clone(),
                        interval,
                    ))
                },
            )));
            Some(wake_tx)
        } else {
            None
        };

        // ── Shared lock manager: one connection holds every policy's lock ─────
        // Per-policy leadership is published on a `watch<bool>` each worker
        // observes. The manager keeps retrying keys it does not yet hold so a
        // standby takes over when a current leader releases on shutdown.
        let mut leadership_rx: HashMap<String, watch::Receiver<bool>> = HashMap::new();
        let mut leadership: Vec<(String, watch::Sender<bool>)> =
            Vec::with_capacity(self.policies.len());
        for policy in &self.policies {
            let name = policy.name().to_string();
            let (l_tx, l_rx) = watch::channel(false);
            leadership_rx.insert(name.clone(), l_rx);
            leadership.push((name, l_tx));
        }
        // The heartbeat beats for the Policies whose advisory lock this process
        // holds, which is what these channels say. Read from the same source the
        // workers are elected by, so a beat cannot claim a leadership a worker
        // does not have — including for a worker that has stopped while its
        // replica still holds the lock, the half-dead case worth reporting.
        let leadership_for_heartbeat: Arc<Vec<(String, watch::Receiver<bool>)>> = Arc::new(
            leadership_rx
                .iter()
                .map(|(name, rx)| (name.clone(), rx.clone()))
                .collect(),
        );

        {
            // The senders live here rather than inside the task, so a manager
            // that dies does not take every worker's leadership channel with it:
            // a restarted manager publishes on the same channels, and the
            // workers simply see leadership go false and come back.
            let leadership = Arc::new(leadership);
            let pool = self.pool.clone();
            let lock_shutdown_rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(supervise(
                SupervisedTask {
                    kind: "lock manager",
                    policy: None,
                    stopped: stopped_workers.clone(),
                    liveness: None,
                    on_escalation: Arc::clone(&self.on_escalation),
                },
                self.supervision,
                shutdown_rx.clone(),
                move || {
                    tokio::spawn(run_lock_manager(
                        pool.clone(),
                        Arc::clone(&leadership),
                        lock_shutdown_rx.clone(),
                        interval,
                    ))
                },
            )));
        }

        // ── Per-policy supervised workers ─────────────────────────────────────
        // Every policy gets a supervisor that owns its worker task and restarts
        // it when it dies for a reason the per-event path cannot contain. The
        // supervisors are independent of one another, and none of them holds a
        // lock: a restart re-reads one policy's cursor and leaves every other
        // policy — and this process's leadership — untouched.
        for policy in &self.policies {
            let name = policy.name().to_string();
            let leader_rx = leadership_rx
                .remove(&name)
                .expect("every policy has a leadership channel");
            let lanes = policy.lanes();

            // A Policy on the bulk lane gets a worker of its own, elected by the same
            // advisory lock: whoever leads the Policy drains its queue (ADR-0034). It
            // reports liveness only when there is no online worker to report it.
            if lanes.bulk() {
                let worker = bulk_lane::BulkWorker {
                    policy: Arc::clone(policy),
                    cqrs: self.cqrs.clone(),
                    pool: self.pool.clone(),
                    executors: self.executors.clone(),
                    shutdown_rx: shutdown_rx.clone(),
                    leader_rx: leader_rx.clone(),
                    wake_tx: wake_tx.clone(),
                    interval,
                    liveness: (!lanes.online()).then(|| liveness.register(&name)),
                    name: name.clone(),
                };
                tasks.push(tokio::spawn(supervise(
                    SupervisedTask {
                        kind: "bulk worker",
                        policy: Some(name.clone()),
                        stopped: stopped_workers.clone(),
                        liveness: worker.liveness.clone(),
                        on_escalation: Arc::clone(&self.on_escalation),
                    },
                    self.supervision,
                    shutdown_rx.clone(),
                    move || tokio::spawn(worker.clone().run()),
                )));
            }
            if !lanes.online() {
                continue;
            }

            let worker = PolicyWorker {
                policy: Arc::clone(policy),
                cqrs: self.cqrs.clone(),
                pool: self.pool.clone(),
                executors: self.executors.clone(),
                shutdown_rx: shutdown_rx.clone(),
                leader_rx,
                wake_tx: wake_tx.clone(),
                interval,
                reconcile_cadence: self.reconcile_cadence,
                reconcile_window: self.reconcile_window,
                liveness: liveness.register(&name),
                name,
            };

            tasks.push(tokio::spawn(supervise(
                SupervisedTask {
                    kind: "policy worker",
                    policy: Some(worker.name.clone()),
                    stopped: stopped_workers.clone(),
                    liveness: Some(worker.liveness.clone()),
                    on_escalation: Arc::clone(&self.on_escalation),
                },
                self.supervision,
                shutdown_rx.clone(),
                move || tokio::spawn(worker.clone().run()),
            )));
        }

        // ── The durable heartbeat ─────────────────────────────────────────────
        // A sibling of the workers, not a layer above them: it reads the same
        // registry a consumer reads in-process and writes it out on a fixed
        // cadence. It has to be a task of its own because a worker awaiting a
        // hung dispatch cannot write anything — which is the case the beat is
        // there for.
        if let Some(cadence) = self.heartbeat {
            // Half a beat: long enough to outlast a checkpoint's single UPDATE,
            // short enough that a skipped tick is never a late one.
            let beat_lock_wait = (cadence / 2).min(HEARTBEAT_LOCK_WAIT);
            let pool = self.pool.clone();
            let liveness = liveness.clone();
            let leadership = leadership_for_heartbeat;
            let columns = heartbeat_columns.clone();
            let replica_id = self.replica_id.clone();
            let beat_shutdown_rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(supervise(
                SupervisedTask {
                    kind: "heartbeat",
                    policy: None,
                    stopped: stopped_workers.clone(),
                    liveness: None,
                    on_escalation: Arc::clone(&self.on_escalation),
                },
                self.supervision,
                shutdown_rx.clone(),
                move || {
                    tokio::spawn(run_heartbeat(
                        pool.clone(),
                        liveness.clone(),
                        Arc::clone(&leadership),
                        columns.writer(replica_id.clone(), beat_lock_wait),
                        beat_shutdown_rx.clone(),
                        cadence,
                    ))
                },
            )));
        }

        PolicyRunnerDaemon {
            shutdown_tx,
            tasks,
            stopped: stopped_workers,
            liveness,
        }
    }

    async fn drain_policy(&self, policy: &RegisteredPolicy) -> Result<usize, replay::Error> {
        let name = policy.name().to_string();
        // Held across the drain: two manual drains of one policy at once would each work
        // from the other's stale search state, and the second would undo the first's turn.
        let mut drained = self.drained.lock().await;
        let progress = match drained.entry(name.clone()) {
            Entry::Occupied(kept) => kept.into_mut(),
            Entry::Vacant(first) => {
                let tracked = TrackedStreams::of(&policy.stream_filter());
                first.insert(
                    PolicyProgress::load(&self.pool, &name, policy.start_at(), tracked)
                        .await?
                        .reconciling_every(self.reconcile_cadence)
                        .with_reconcile_window(self.reconcile_window),
                )
            }
        };

        // Manual drains must find rewound places even when the safety cadence is not due.
        progress.reconcile_fully_now();

        let max_depth = resolve_max_depth(policy.settings());
        drain_policy_once(
            &self.cqrs,
            &self.pool,
            &self.executors,
            policy,
            progress,
            max_depth,
            &mut Reporting {
                narration: None,
                stand_down: StandDown::never(),
            },
        )
        .await
        .map(|polled| polled.executed)
    }
}

/// Receive every append `NOTIFY` on one connection and fan it out to the workers.
///
/// A wakeup is a latency hint, never a correctness requirement: a worker that
/// misses one still drains on its poll interval, which is why every failure here
/// is a reconnect rather than an error anybody has to see.
async fn run_notify_listener(
    pool: Pool<Postgres>,
    wake_tx: broadcast::Sender<()>,
    mut shutdown_rx: watch::Receiver<bool>,
    interval: Duration,
) -> Stop {
    'reconnect: loop {
        if *shutdown_rx.borrow() {
            return Stop::Shutdown;
        }

        let mut listener = match sqlx::postgres::PgListener::connect_with(&pool).await {
            Ok(mut l) => match l.listen(REPLAY_NOTIFY_CHANNEL).await {
                Ok(()) => {
                    tracing::debug!(
                        channel = REPLAY_NOTIFY_CHANNEL,
                        "shared LISTEN active; fanning NOTIFY to workers"
                    );
                    l
                }
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        "shared LISTEN setup failed; workers fall back to polling"
                    );
                    tokio::select! {
                        _ = shutdown_rx.changed() => return Stop::Shutdown,
                        _ = tokio::time::sleep(interval) => {}
                    }
                    continue 'reconnect;
                }
            },
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "shared PgListener connect failed; workers fall back to polling"
                );
                tokio::select! {
                    _ = shutdown_rx.changed() => return Stop::Shutdown,
                    _ = tokio::time::sleep(interval) => {}
                }
                continue 'reconnect;
            }
        };

        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        return Stop::Shutdown;
                    }
                }
                res = listener.recv() => match res {
                    // Best-effort fan-out; a send error just means no
                    // live receivers right now, which is fine.
                    Ok(_) => {
                        let _ = wake_tx.send(());
                    }
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            "shared PgListener recv error; reconnecting"
                        );
                        continue 'reconnect;
                    }
                }
            }
        }
    }
}

/// The lock manager's pinned connection, ended rather than returned when the
/// manager lets go of it.
///
/// Postgres releases a session advisory lock only when the *session* ends, and a
/// pooled connection outlives the task that borrowed it: sqlx pings a dropped
/// connection and puts it back in the idle queue with its session state intact,
/// locks and all. A lock manager that panicked would therefore leave every
/// Policy it led locked by an idle connection — unleadable here and in every
/// standby replica, and invisible, because a worker waiting to be elected looks
/// exactly like a healthy standby. A `Drop` rather than a line at the end of the
/// task, so the unwind path releases the locks too.
struct PinnedSession(sqlx::pool::PoolConnection<Postgres>);

impl PinnedSession {
    fn pin(connection: sqlx::pool::PoolConnection<Postgres>) -> Self {
        Self(connection)
    }
}

impl Drop for PinnedSession {
    fn drop(&mut self) {
        // Takes effect when the connection itself drops, immediately after this.
        self.0.close_on_drop();
    }
}

impl std::ops::Deref for PinnedSession {
    type Target = sqlx::PgConnection;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for PinnedSession {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// Revoke every policy's leadership when the lock manager lets go of it.
struct RevokeLeadership(Arc<Vec<(String, watch::Sender<bool>)>>);

impl Drop for RevokeLeadership {
    fn drop(&mut self) {
        for (_name, tx) in self.0.iter() {
            let _ = tx.send(false);
        }
    }
}

/// Hold every policy's advisory lock on one pinned connection and publish who
/// leads what.
///
/// `leadership` is owned by the caller rather than by this task, so a manager
/// that dies and is restarted resumes publishing on the same channels instead of
/// closing them under the workers.
async fn run_lock_manager(
    pool: Pool<Postgres>,
    leadership: Arc<Vec<(String, watch::Sender<bool>)>>,
    mut shutdown_rx: watch::Receiver<bool>,
    interval: Duration,
) -> Stop {
    // Covers every way this task can end, the unwind included: leaving a `true`
    // behind would let this process's workers drain a policy whose advisory lock
    // the dead session has already released, and which a standby may already
    // hold. It also revokes on the way in, where a fresh session holds no locks
    // whatever its predecessor believed.
    let _revoke_on_exit = RevokeLeadership(Arc::clone(&leadership));
    for (_name, tx) in leadership.iter() {
        let _ = tx.send(false);
    }

    // Which keys this session currently leads. Preserved across
    // reconnects so a dropped session revokes exactly what it held.
    let mut held = vec![false; leadership.len()];

    // Revoke all locally-believed leadership. Used when the pinned
    // session is lost: Postgres has already released the locks
    // server-side, so we must stop the workers (set leadership false)
    // before any standby can also acquire and double-process.
    let revoke_all = |held: &mut [bool]| {
        for (idx, (_name, tx)) in leadership.iter().enumerate() {
            if held[idx] {
                held[idx] = false;
                let _ = tx.send(false);
            }
        }
    };

    'session: loop {
        if *shutdown_rx.borrow() {
            break 'session;
        }

        // (Re)acquire the single pinned connection. All of this
        // instance's advisory locks live on this one session; when it
        // ends they are all released together, so on reconnect we
        // recompete for every key from scratch.
        let mut lock_conn = loop {
            if *shutdown_rx.borrow() {
                return Stop::Shutdown;
            }
            match pool.acquire().await {
                Ok(conn) => break PinnedSession::pin(conn),
                Err(error) => {
                    tracing::error!(
                        error = %error,
                        "lock manager could not acquire its connection; retrying"
                    );
                    tokio::select! {
                        _ = shutdown_rx.changed() => return Stop::Shutdown,
                        _ = tokio::time::sleep(interval) => {}
                    }
                }
            }
        };

        loop {
            if *shutdown_rx.borrow() {
                // Clean shutdown: explicitly release every held lock on
                // the live connection so a standby can take over
                // immediately (without waiting for a TCP session timeout).
                for (idx, (name, tx)) in leadership.iter().enumerate() {
                    if held[idx] {
                        let _ = sqlx::query("SELECT pg_advisory_unlock(hashtext($1)::bigint)")
                            .bind(name)
                            .execute(&mut *lock_conn)
                            .await;
                        held[idx] = false;
                        let _ = tx.send(false);
                    }
                }
                break 'session;
            }

            // Liveness probe: if we already lead at least one policy,
            // verify the pinned session is still alive. A dropped
            // session releases ALL our advisory locks server-side, so we
            // must revoke leadership locally (stopping the workers before
            // a standby can also acquire) and reconnect to recompete.
            // This bounds any split-brain window to one poll interval.
            if held.iter().any(|h| *h) {
                if let Err(error) = sqlx::query("SELECT 1").execute(&mut *lock_conn).await {
                    tracing::warn!(
                        error = %error,
                        "lock manager connection lost; revoking leadership and reconnecting"
                    );
                    revoke_all(&mut held);
                    continue 'session;
                }
            }

            // Try to acquire any keys we do not yet hold.
            let mut connection_lost = false;
            for (idx, (name, tx)) in leadership.iter().enumerate() {
                if held[idx] {
                    continue;
                }
                // pg_try_advisory_lock is non-blocking: returns true only
                // when this session exclusively holds the lock for `name`.
                match sqlx::query_scalar::<_, bool>(
                    "SELECT pg_try_advisory_lock(hashtext($1)::bigint)",
                )
                .bind(name)
                .fetch_one(&mut *lock_conn)
                .await
                {
                    Ok(true) => {
                        tracing::info!(policy = %name, "acquired advisory lock; leading");
                        held[idx] = true;
                        let _ = tx.send(true);
                    }
                    Ok(false) => {
                        tracing::debug!(
                            policy = %name,
                            "advisory lock held by another instance; standing by"
                        );
                    }
                    Err(error) => {
                        // A query error may mean the session has dropped:
                        // revoke leadership and reconnect rather than
                        // continuing to believe we lead the held keys.
                        tracing::warn!(
                            policy = %name,
                            error = %error,
                            "advisory lock query failed; reconnecting"
                        );
                        connection_lost = true;
                        break;
                    }
                }
            }
            if connection_lost {
                revoke_all(&mut held);
                continue 'session;
            }

            tokio::select! {
                _ = shutdown_rx.changed() => {}
                _ = tokio::time::sleep(interval) => {}
            }
        }
    }

    Stop::Shutdown
}

/// Write the durable heartbeat on a fixed cadence, for the Policies this process
/// leads.
///
/// It is a sibling of the workers and reads the same in-memory registry a
/// consumer reads through [`PolicyRunnerDaemon::liveness`]. The separation is
/// the whole design: a worker awaiting a reaction that never returns cannot
/// write anything, so a beat it emitted would go silent exactly when a consumer
/// needs to tell "wedged" from "gone". Beating from here keeps the two questions
/// apart — a fresh beat says the process is alive and says what its supervisor
/// knows about each worker; an ageing `last_polled_at` in the same row says the
/// worker is not finishing polls.
///
/// Only Policies this replica holds the advisory lock for are written: one row
/// per Policy is shared by every replica, so a Standby writing it would overwrite
/// the Leader's beat with its own idleness. A Leader whose worker has *stopped*
/// still holds the lock, and still beats — `liveness = 'Stopped'` against a fresh
/// beat is the half-dead state nothing could see in funkode-io/replay#164.
///
/// Leadership is read from the same channels the workers are elected by, so a
/// beat is exactly as current as the election that drives the work. It is not a
/// fence: a replica whose pinned lock session has just dropped can write one more
/// beat before its lock manager notices and revokes, so a `led_by` naming the
/// previous Leader can survive a failover by up to a beat. That is the split-brain
/// window [ADR-0008] already bounds for the workers themselves, and here it costs
/// a stale line in a report rather than a double-processed event: the new Leader
/// overwrites the row on its next beat. Reading this row as authority over who
/// may act would be the mistake; it reports, and the advisory lock decides.
///
/// [ADR-0008]: https://github.com/funkode-io/replay/blob/main/docs/adr/0008-policy-runner-shared-connection-leadership.md
async fn run_heartbeat(
    pool: Pool<Postgres>,
    liveness: LivenessRegistry,
    leadership: Arc<Vec<(String, watch::Receiver<bool>)>>,
    mut writer: HeartbeatWriter,
    mut shutdown_rx: watch::Receiver<bool>,
    cadence: Duration,
) -> Stop {
    // A schedule rather than a sleep between beats: sleeping `cadence` *after*
    // each write would make every period `cadence + however long the write took`,
    // so a slow database would stretch the one interval a consumer's staleness
    // threshold is derived from. `Skip` drops a tick the previous beat ran into
    // instead of firing twice to catch up — a beat that missed its slot is of no
    // use, and the next one is due immediately anyway.
    let mut schedule = tokio::time::interval(cadence);
    schedule.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => return Stop::Shutdown,
            _ = schedule.tick() => {}
        }
        if *shutdown_rx.borrow() {
            return Stop::Shutdown;
        }

        // Bounded by the registered policies: one line each, at most.
        let led: std::collections::HashSet<&str> = leadership
            .iter()
            .filter(|(_, leader_rx)| *leader_rx.borrow())
            .map(|(name, _)| name.as_str())
            .collect();
        let now = Instant::now();
        let beats: Vec<Beat> = liveness
            .snapshot()
            .into_iter()
            .filter(|worker| led.contains(worker.policy.as_str()))
            .map(|worker| Beat {
                policy: worker.policy,
                liveness: worker.liveness,
                polled_ago: worker
                    .last_polled_at
                    .map(|at| now.saturating_duration_since(at)),
            })
            .collect();

        writer.beat(&pool, &beats).await;
    }
}
/// Everything one policy's worker needs to run, cloned afresh on each restart.
///
/// The supervisor keeps this and spawns each attempt from a clone, which is what
/// makes a restart possible at all.
#[derive(Clone)]
struct PolicyWorker {
    policy: Arc<RegisteredPolicy>,
    cqrs: Cqrs<PostgresEventStore>,
    pool: Pool<Postgres>,
    executors: HashMap<TypeId, Arc<dyn AggregateExecutor>>,
    shutdown_rx: watch::Receiver<bool>,
    leader_rx: watch::Receiver<bool>,
    /// Kept as the sender so each attempt subscribes its own receiver; a
    /// restarted worker misses the wakeups it was dead for, which costs latency
    /// and nothing else (polling is the correctness baseline).
    wake_tx: Option<broadcast::Sender<()>>,
    interval: Duration,
    /// How often its Policy compares one window.
    reconcile_cadence: Duration,
    reconcile_window: NonZeroU32,
    /// Where this worker publishes what it is doing, shared with its supervisor.
    liveness: LivenessHandle,
    name: String,
}

impl PolicyWorker {
    /// Drive one policy until shutdown: wait to be elected, load the cursor,
    /// drain until leadership or the process ends.
    ///
    /// Returning is the *clean* exit, and says which one it was. Anything else —
    /// a panic in the drain loop, in cursor I/O, in the feed read — unwinds this
    /// task and is the supervisor's business.
    async fn run(self) -> Stop {
        let PolicyWorker {
            policy,
            cqrs,
            pool,
            executors,
            mut shutdown_rx,
            mut leader_rx,
            wake_tx,
            interval,
            reconcile_cadence,
            reconcile_window,
            liveness,
            name,
        } = self;
        let mut wake_rx = wake_tx.as_ref().map(broadcast::Sender::subscribe);

        let max_depth = resolve_max_depth(policy.settings());

        'lifetime: loop {
            if *shutdown_rx.borrow() {
                return Stop::Shutdown;
            }

            // Wait until the shared lock manager elects this worker leader.
            if !*leader_rx.borrow() {
                // Unelected and running: the state a replica that leads nothing
                // spends its whole life in, and the one an operator must never
                // read as down.
                liveness.standing_by();
            }
            while !*leader_rx.borrow() {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            return Stop::Shutdown;
                        }
                    }
                    changed = leader_rx.changed() => {
                        // The channel is closed: the lock manager this worker is
                        // elected by is gone for good, so nothing will ever make
                        // it a leader again.
                        if changed.is_err() {
                            return Stop::Abandoned;
                        }
                    }
                }
            }

            liveness.leading();

            // Initialize progress from the stored places (or bootstrap).
            let tracked = TrackedStreams::of(&policy.stream_filter());
            let mut progress =
                match PolicyProgress::load(&pool, &name, policy.start_at(), tracked).await {
                    Ok(progress) => progress
                        .reconciling_every(reconcile_cadence)
                        .with_reconcile_window(reconcile_window),
                    Err(error) => {
                        tracing::error!(
                            policy = %name,
                            error = %error,
                            "leader failed to initialize its progress; retrying"
                        );
                        tokio::select! {
                            _ = shutdown_rx.changed() => return Stop::Shutdown,
                            _ = tokio::time::sleep(interval) => {}
                        }
                        continue 'lifetime;
                    }
                };

            // A new leader compares the frontier with its places within a few polls, at
            // its own phase, so the Policies of one runner do not all scan at once. That
            // comparison is also how it finds the writes in flight across the election:
            // the late-write state it would have found them with lived in the old leader.
            progress.spread_first_reconciliation(&name, interval);

            // Where this worker picks up, once per election. A Policy resumes per
            // stream, so what it announces is where its search resumes; what it has
            // processed is one row per stream in `policy_stream_cursors`, which is
            // where an operator looks for a Policy that is not moving.
            tracing::info!(
                policy = %name,
                swept_through = progress.swept_through,
                "policy worker is leading; resuming its search after its last sweep"
            );

            // One election, one bracket: a burst this worker does not finish is
            // abandoned rather than closed by whoever leads next.
            let mut narration = Narration::new(PROGRESS_EVERY);

            // Leadership polling loop.
            loop {
                if *shutdown_rx.borrow() || !*leader_rx.borrow() {
                    break;
                }

                // Narrated from inside the drain, as the Policy moves: a batch
                // whose dispatches take minutes is working throughout, and a
                // record earned only when the poll returns would be paced by the
                // work rather than by the clock.
                let behind = match drain_policy_once(
                    &cqrs,
                    &pool,
                    &executors,
                    policy.as_ref(),
                    &mut progress,
                    max_depth,
                    &mut Reporting {
                        narration: Some(&mut narration),
                        stand_down: StandDown::on(shutdown_rx.clone(), leader_rx.clone()),
                    },
                )
                .await
                {
                    Ok(polled) => polled.behind,
                    Err(error) => {
                        // The failure earns no record of its own: it did not catch
                        // up, and the error below is what says so. Whatever the poll
                        // observed before failing — the window it opened on, the
                        // positions it advanced over — happened, and its records
                        // stand.
                        //
                        // A poll cut short because this worker is to stop leading is
                        // not a fault: a hold on a busy command ends that way, and has
                        // said so itself.
                        if *shutdown_rx.borrow() || !*leader_rx.borrow() {
                            tracing::debug!(
                                policy = %name,
                                error = %error,
                                "policy poll ended as the worker stopped leading"
                            );
                        } else {
                            tracing::error!(
                                policy = %name,
                                error = %error,
                                "policy polling iteration failed"
                            );
                        }
                        // Waits out the interval like a caught-up poll: a failure
                        // retried at once would only fail again at the speed of
                        // the database.
                        false
                    }
                };

                // Published after the drain rather than before it, so the stamp
                // reads "last poll that came back": a worker held inside one long
                // reaction is leading with an ageing stamp, which is what tells it
                // from an idle one. The heartbeat task carries it to the database;
                // this worker never writes it, because it cannot write anything
                // while a reaction holds it.
                liveness.polled(Instant::now());

                // A poll that left work it knows about polls again rather than
                // sleeping: the interval is the safety net for a missed NOTIFY,
                // not the pace a backlog is worked through at (funkode-io/replay#322).
                // It gives the runtime a turn first, so the other Policies'
                // workers and the lock manager are not starved by a long backlog,
                // and still answers shutdown and a leadership change before it
                // goes on: the select below is biased towards them, and its
                // `behind` branch is ready only once neither has news.
                if behind {
                    tokio::task::yield_now().await;
                }

                // Wait for the next wakeup: NOTIFY broadcast (if enabled),
                // poll timeout, leadership change, or shutdown — whichever
                // fires first; at once if the poll left work behind.
                if let Some(ref mut wake) = wake_rx {
                    tokio::select! {
                        biased;
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        changed = leader_rx.changed() => {
                            if changed.is_err() {
                                return Stop::Abandoned;
                            }
                        }
                        _ = std::future::ready(()), if behind => {}
                        _ = tokio::time::sleep(interval) => {}
                        res = wake.recv() => {
                            // Ok or Lagged both mean "drain now"; Closed
                            // means the listener stopped, fall back to polling.
                            if let Err(broadcast::error::RecvError::Closed) = res {
                                wake_rx = None;
                            }
                        }
                    }
                } else {
                    tokio::select! {
                        biased;
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        changed = leader_rx.changed() => {
                            if changed.is_err() {
                                return Stop::Abandoned;
                            }
                        }
                        _ = std::future::ready(()), if behind => {}
                        _ = tokio::time::sleep(interval) => {}
                    }
                }
            }

            narration.stood_down();

            if *shutdown_rx.borrow() {
                return Stop::Shutdown;
            }
            // Lost leadership without shutdown: loop back and wait to be
            // re-elected before draining again.
        }
    }
}

/// What is under supervision, for the log and for whoever hears it stop.
struct SupervisedTask {
    /// What kind of task it is: `policy worker`, `lock manager`, `notify listener`.
    kind: &'static str,
    /// The policy a worker drives. `None` for the process-wide shared tasks.
    policy: Option<String>,
    /// Where a permanent stop is published.
    stopped: StoppedWorkers,
    /// Where a worker's own state is published. `None` for the process-wide
    /// shared tasks, which drive no Policy and so have no liveness of their own:
    /// what a consumer reads is the workers they abandon.
    liveness: Option<LivenessHandle>,
    /// What the consumer does about a permanent stop, once it is published.
    on_escalation: EscalationHook,
}

impl SupervisedTask {
    /// Publish a worker's permanent stop and hand it to the consumer.
    ///
    /// Recorded before the hook runs, in that order deliberately: the default
    /// hook never returns, and a supplied one may be defective, so the library's
    /// own report cannot depend on either. The hook is called only for a task
    /// that owns a Policy — a shared task that stops is escalated by each worker
    /// it abandons, naming the Policy an operator acts on rather than the
    /// plumbing.
    fn escalate(&self, reason: EscalationReason) {
        let Some(policy) = self.policy.clone() else {
            return;
        };
        self.stopped.record(&policy, reason.restarts());
        if let Some(liveness) = &self.liveness {
            liveness.stopped();
        }

        let escalation = Escalation { policy, reason };
        let hook = &self.on_escalation;
        if std::panic::catch_unwind(AssertUnwindSafe(|| hook(&escalation))).is_err() {
            tracing::error!(
                policy = %escalation.policy,
                "the escalation hook panicked; the worker stays stopped and this process \
                 keeps the policy's advisory lock"
            );
        }
    }
}

/// Own a task and restart it when it dies.
///
/// `spawn` is called for each attempt, so the caller decides what a restarted
/// task is built from. Three outcomes, and only one of them is quiet:
///
/// - the task returns [`Stop::Shutdown`] — it was asked to stop, and supervision
///   ends with it;
/// - the task returns [`Stop::Abandoned`] — something it depends on is gone for
///   good, so restarting it cannot help. It is recorded as stopped and escalated;
/// - the task panicked — charged to `supervision`'s [`RestartBudget`], which
///   either grants a restart after a backoff or declares the task stopped and
///   escalates it.
///
/// A stop is recorded against the policy a worker drives. The shared tasks name
/// no policy: a lock manager that stops takes every policy's leadership with it,
/// and each of those workers reports its own abandonment.
///
/// Nothing is recorded or escalated once the daemon is shutting down. A worker
/// racing the lock manager's dropped leadership channel reads that as
/// abandonment, and escalating it would exit the process on every clean shutdown.
async fn supervise<F>(
    task: SupervisedTask,
    supervision: WorkerSupervision,
    mut shutdown_rx: watch::Receiver<bool>,
    spawn: F,
) where
    F: Fn() -> JoinHandle<Stop>,
{
    let kind = task.kind;
    let policy_name = task.policy.as_deref().unwrap_or("-");
    let mut budget = RestartBudget::new(supervision);

    loop {
        if *shutdown_rx.borrow() {
            return;
        }

        let cause = match spawn().await {
            Ok(Stop::Shutdown) => return,
            Ok(Stop::Abandoned) => {
                if *shutdown_rx.borrow() {
                    return;
                }
                tracing::error!(
                    task = kind,
                    policy = policy_name,
                    "a task this one depends on has stopped; it cannot be restarted \
                     into a process that no longer runs it"
                );
                task.escalate(EscalationReason::Abandoned);
                return;
            }
            // Aborted from outside (a runtime shutting down): not a fault, and
            // respawning into a dying runtime helps nobody.
            Err(error) if error.is_cancelled() => return,
            Err(error) => panic_cause(error),
        };

        if *shutdown_rx.borrow() {
            return;
        }

        match budget.record_death(Instant::now()) {
            RestartDecision::Restart { backoff, restarts } => {
                tracing::warn!(
                    task = kind,
                    policy = policy_name,
                    restarts,
                    window_secs = supervision.window.as_secs(),
                    backoff_ms = backoff.as_millis() as u64,
                    cause = %cause,
                    "task died outside its reaction; restarting after backoff"
                );
                if let Some(liveness) = &task.liveness {
                    liveness.restarting();
                }
                tokio::select! {
                    _ = shutdown_rx.changed() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
            }
            RestartDecision::Exhausted { restarts } => {
                tracing::error!(
                    task = kind,
                    policy = policy_name,
                    restarts,
                    window_secs = supervision.window.as_secs(),
                    cause = %cause,
                    "task exhausted its restart budget and is stopped"
                );
                task.escalate(EscalationReason::BudgetExhausted { restarts, cause });
                return;
            }
        }
    }
}

/// Read a dead task's panic message, so a restart says what killed the worker.
fn panic_cause(error: tokio::task::JoinError) -> String {
    let payload = error.into_panic();
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        return (*message).to_string();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    "panic carrying a payload of an unrecognised type".to_string()
}

/// Maximum number of times a retryable dispatch error is retried before the
/// event is dead-lettered.  Each retry is preceded by an exponential back-off
/// starting at 100 ms.
const MAX_DISPATCH_RETRIES: u32 = 3;

/// The first wait of a [hold](Delivery::execute_event_reactions), doubled after each
/// busy attempt up to [`HOLD_MAX_BACKOFF`].
const HOLD_INITIAL_BACKOFF: Duration = Duration::from_millis(100);

/// The ceiling a hold's backoff stops doubling at: the longest a held Policy can take
/// to notice that its middleware lets commands through again. A maintenance window is
/// minutes long, so a few seconds of it is small; one attempt per this long is what a
/// hold costs the middleware while it lasts.
const HOLD_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// How long to wait before the next attempt of a hold that has already been busy
/// `busy_attempts` times: [`HOLD_INITIAL_BACKOFF`] doubled per attempt, never past
/// [`HOLD_MAX_BACKOFF`].
fn hold_backoff(busy_attempts: u32) -> Duration {
    HOLD_INITIAL_BACKOFF
        .saturating_mul(1u32 << busy_attempts.min(16))
        .min(HOLD_MAX_BACKOFF)
}

/// What ends a hold other than the command running: the worker being asked to stop
/// leading, by a shutdown or a lost election.
///
/// A hold lasts for as long as a middleware stays busy, which has no bound the runner
/// knows. A worker that only looked at its signals between polls would never see them
/// from inside one: a shutdown would wait for the maintenance window to end, and a
/// replica that lost its lock would keep dispatching after another had taken over.
#[derive(Clone, Default)]
struct StandDown {
    /// The daemon's shutdown and this Policy's leadership, or `None` where nothing can
    /// call a hold off — a manual [`PolicyRunner::drain`], whose caller drops the future
    /// instead, and a retry, which never holds.
    signals: Option<(watch::Receiver<bool>, watch::Receiver<bool>)>,
}

impl StandDown {
    /// A hold nothing but its own end can call off.
    fn never() -> Self {
        Self::default()
    }

    /// A hold called off when `shutdown` turns true or `leader` turns false.
    fn on(shutdown: watch::Receiver<bool>, leader: watch::Receiver<bool>) -> Self {
        Self {
            signals: Some((shutdown, leader)),
        }
    }

    /// Whether the worker should stop leading now; never, for [`Self::never`].
    fn now(&self) -> bool {
        self.signals
            .as_ref()
            .is_some_and(|(shutdown, leader)| *shutdown.borrow() || !*leader.borrow())
    }

    /// Resolves once the worker should stop leading; never, for [`Self::never`]. A
    /// channel whose sender is gone resolves it too: nothing is left to say "carry on".
    async fn signalled(&self) {
        let Some((shutdown, leader)) = &self.signals else {
            return std::future::pending().await;
        };
        let (mut shutdown, mut leader) = (shutdown.clone(), leader.clone());
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => {}
            _ = leader.wait_for(|leading| !*leading) => {}
        }
    }
}

/// A Policy holding on one event because its command is busy (ADR-0036).
///
/// Lives for one delivery: it opens on the first busy attempt and closes on the first
/// attempt that is anything else, so it is two [Narration] records however long it
/// lasts.
///
/// [Narration]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#narration
struct Hold {
    since: Instant,
    /// Busy attempts so far, which is what the backoff doubles on.
    busy_attempts: u32,
    /// The dispatch that was busy: the hold ends when it answers anything else.
    dispatch: DispatchIdentity,
}

/// Returns `true` for errors whose cause may be transient and worth retrying.
fn is_retryable(kind: replay::ErrorKind) -> bool {
    use replay::ErrorKind::{Conflict, RateLimited, Unavailable};
    matches!(kind, Unavailable | RateLimited | Conflict)
}

/// A dispatch that did not complete, and why.
///
/// The arms stay apart all the way to the parked row: a returned error carries a
/// kind the aggregate chose, a timeout carries none because nothing came back to
/// produce one.
enum DispatchFailure {
    /// The command ran to completion and returned an error.
    Returned(replay::Error),
    /// The command was still running when `limit` expired, and was abandoned.
    TimedOut { limit: Duration },
}

impl DispatchFailure {
    /// The aggregate refused the command on a business rule: not a failure of
    /// the runner's, and the cursor advances past it.
    fn declined(&self) -> bool {
        matches!(self, Self::Returned(e) if e.kind() == replay::ErrorKind::BusinessRuleViolation)
    }

    /// A middleware (or the command handler) said not now: the runner holds the
    /// reaction rather than spending its retry budget on it (ADR-0036). A timeout is
    /// never busy — nothing came back to say so.
    fn busy(&self) -> bool {
        matches!(self, Self::Returned(e) if e.kind() == replay::ErrorKind::Busy)
    }

    /// A timeout is retryable by construction: the runner has no evidence the
    /// command cannot succeed, only that it did not succeed in time.
    fn retryable(&self) -> bool {
        match self {
            Self::Returned(e) => is_retryable(e.kind()),
            Self::TimedOut { .. } => true,
        }
    }

    /// The `error_kind` this failure is parked under.
    fn error_kind(&self) -> String {
        match self {
            Self::Returned(e) => e.kind().to_string(),
            Self::TimedOut { .. } => TIMEOUT_ERROR_KIND.to_string(),
        }
    }
}

impl std::fmt::Display for DispatchFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Returned(e) => write!(f, "{e}"),
            Self::TimedOut { limit } => write!(
                f,
                "policy dispatch abandoned after exceeding its {} ms timeout",
                limit.as_millis()
            ),
        }
    }
}

/// What one attempt at a delivery failed on, and which attempt it was.
#[derive(Default)]
struct Attempt {
    number: u32,
    failures: Vec<FailedDispatch>,
    /// The dispatch being awaited right now, if any. What names the failure when
    /// the delivery ends by unwinding out of a command handler instead of
    /// returning an error.
    in_flight: Option<DispatchIdentity>,
    /// When the delivery's open hold on a busy command began, if one is open. Kept
    /// across attempts, unlike the rest, so a panic that settles the delivery from
    /// outside the attempt loop can close the hold it unwound out of in the
    /// narration (ADR-0036: one record on entering, one on leaving).
    held_since: Option<Instant>,
}

/// A dispatch that failed, and which dispatch it was.
struct FailedDispatch {
    identity: DispatchIdentity,
    failure: DispatchFailure,
}

/// What a parked row names, read off a [`Dispatch`] before it is executed.
#[derive(Clone)]
struct DispatchIdentity {
    aggregate_name: &'static str,
    target_stream_id: String,
    command_name: &'static str,
    /// The dispatch's index in the vector the reaction returned.
    ///
    /// What keeps a reaction's own repeats apart in the table: two commands of
    /// one type to one instance are two parked commands, and the key that makes
    /// a redelivery refresh a row rather than insert one must not merge them
    /// (funkode-io/replay#220). It is not what matches a row to a replayed
    /// dispatch — [`ParkedIdentity::names`] is, and it stays blind to the
    /// ordinal so a row parked before this column existed is matched the same
    /// way as one parked after.
    ordinal: i32,
}

impl DispatchIdentity {
    /// Whether `other` is the same dispatch of the same reaction: its place in the
    /// vector, and the command and instance it names.
    fn is(&self, other: &DispatchIdentity) -> bool {
        self.ordinal == other.ordinal
            && self.aggregate_name == other.aggregate_name
            && self.target_stream_id == other.target_stream_id
            && self.command_name == other.command_name
    }

    fn of(ordinal: usize, dispatch: &Dispatch) -> Self {
        Self {
            aggregate_name: dispatch.aggregate_name(),
            target_stream_id: dispatch.target_stream_id().to_string(),
            command_name: dispatch.command_name(),
            // A reaction returning more than 2^31 dispatches has exhausted
            // memory long before it reaches the ordinal's range.
            ordinal: i32::try_from(ordinal).unwrap_or(i32::MAX),
        }
    }
}

// ── Retry: the reaction is the unit ───────────────────────────────────

/// A reaction with rows parked against it: what one replay settles.
///
/// Identified by `(policy_name, event_id)` — no synthetic id, because the event
/// a reaction is a pure function of already identifies it (ADR-0003).
struct ParkedReaction {
    policy_name: String,
    global_position: i64,
    event_id: uuid::Uuid,
}

/// Where a page of parked reactions resumes: the last one the previous page
/// settled, exclusive.
///
/// `(global_position, event_id)` rather than an offset, so rows leaving the
/// table as they settle cannot make a page skip what it has not seen.
#[derive(Clone, Copy)]
struct ReactionKeyset {
    global_position: i64,
    event_id: uuid::Uuid,
}

impl ReactionKeyset {
    /// Before every reaction: `global_position` is a sequence value, so the
    /// lowest one a row can carry is 1.
    fn start() -> Self {
        Self {
            global_position: 0,
            event_id: uuid::Uuid::nil(),
        }
    }

    fn after(reaction: &ParkedReaction) -> Self {
        Self {
            global_position: reaction.global_position,
            event_id: reaction.event_id,
        }
    }
}

/// One parked row, as the retry path needs it: which row, and which dispatch it
/// was parked for.
struct ParkedRow {
    id: i64,
    /// The dispatch the row names. `None` where there is none to name: a row
    /// parked before the identity migration, or parked for a panic in `react`
    /// itself.
    identity: Option<ParkedIdentity>,
}

/// What a reaction's group looked like at a moment, in a fixed number of bytes.
///
/// A retry reads a reaction's rows, replays it, and settles them after — seconds
/// during which a delivery of the same event (a crash inside the checkpoint
/// window, or a [Cursor move]) can re-park one of its commands, and another
/// operator's retry can settle one. Settling by `id` alone would then archive a
/// failure nobody retried, or overwrite it with the staler error this replay
/// produced (funkode-io/replay#227).
///
/// The group is too large to carry row by row (funkode-io/replay#228), so what a
/// retry carries across the replay is this: aggregates over the whole group,
/// read before it and re-read under the rows' locks before the settlement. Every
/// write a concurrent writer can make moves one of them — a park bumps
/// `deliveries` and `last_parked_at`, a settlement bumps `retries`, an insert or
/// an archive moves `rows` — so a group that reads the same has not moved, and
/// one that has not is the group the replay ran against.
///
/// [Cursor move]: ../../CONTEXT.md#cursor-move
#[derive(PartialEq, Eq, Clone, Copy)]
struct GroupDigest {
    rows: i64,
    deliveries: i64,
    retries: i64,
    last_parked_at: Option<DateTime<Utc>>,
}

impl GroupDigest {
    /// Read a digest off a row of the four aggregates, so the locked and
    /// unlocked readings cannot drift into two different answers.
    fn of(row: &sqlx::postgres::PgRow) -> Self {
        Self {
            rows: row.get("rows"),
            deliveries: row.get("deliveries"),
            retries: row.get("retries"),
            last_parked_at: row.get("last_parked_at"),
        }
    }
}

/// How many rows of the group name `identity`, from the counts read before the
/// walk. Absent means no row of the group names a dispatch the replay ran, which
/// [`Replay::settlement_for`] resolves without the number.
fn rows_naming(counts: &[(ParkedIdentity, usize)], identity: &ParkedIdentity) -> usize {
    counts
        .iter()
        .find_map(|(named, count)| (named == identity).then_some(*count))
        .unwrap_or(0)
}

/// Which half of a group a page comes from.
///
/// Rows that name a command are settled first, whatever their ids: a row that
/// names none is judged by the replay *as a whole* and speaks for every dispatch
/// of it, so letting one go first — an upgrade's row is older than the rows a
/// later delivery parked, hence lower-numbered — would leave its neighbours
/// nothing of their own to take (ADR-0021).
///
/// Two walks rather than one ordered by "names a command": an expression in the
/// `ORDER BY` is a sort of the group on every page, where `id` alone is the
/// index's own order.
#[derive(Clone, Copy)]
enum GroupPhase {
    Naming,
    Nameless,
}

impl GroupPhase {
    /// The page query this phase reads with.
    ///
    /// Written out twice rather than composed: sqlx takes only a `'static` query
    /// string, which is the rule that keeps a query from being assembled out of
    /// anything a caller supplies.
    fn page(self) -> &'static str {
        match self {
            Self::Naming => {
                "SELECT id, aggregate_name, target_stream_id, command_name \
                 FROM policy_dead_letters \
                 WHERE policy_name = $1 AND global_position = $2 AND event_id = $3 \
                   AND id > $4 \
                   AND aggregate_name IS NOT NULL AND target_stream_id IS NOT NULL \
                   AND command_name IS NOT NULL \
                 ORDER BY id ASC \
                 LIMIT $5"
            }
            Self::Nameless => {
                "SELECT id, aggregate_name, target_stream_id, command_name \
                 FROM policy_dead_letters \
                 WHERE policy_name = $1 AND global_position = $2 AND event_id = $3 \
                   AND id > $4 \
                   AND (aggregate_name IS NULL OR target_stream_id IS NULL \
                        OR command_name IS NULL) \
                 ORDER BY id ASC \
                 LIMIT $5"
            }
        }
    }
}

/// What settling one reaction concluded, counted rather than listed.
///
/// The group can be larger than anything worth holding
/// (funkode-io/replay#228), and neither caller needs it row by row: a bulk retry
/// counts reactions, and a by-id retry wants the outcome of the one row it was
/// asked about.
#[derive(Default)]
struct ReactionSettlement {
    /// Whether any row of the group was archived `retried`.
    any_resolved: bool,
    /// Whether any row is still parked after the settlement — re-parked, parked
    /// anew, or left to the writer that superseded this replay.
    any_still_failing: bool,
    /// What the row a by-id retry asked about concluded.
    asked_about: Option<DeadLetterRetry>,
    /// Whether the replay met a busy command and so settled nothing (ADR-0036).
    busy: bool,
}

impl ReactionSettlement {
    /// Fold one row's outcome in, keeping the one the caller asked about.
    fn record(&mut self, id: i64, outcome: DeadLetterRetry, asked_about: Option<i64>) {
        match outcome {
            DeadLetterRetry::Resolved => self.any_resolved = true,
            DeadLetterRetry::StillFailing | DeadLetterRetry::Superseded => {
                self.any_still_failing = true
            }
            DeadLetterRetry::Busy | DeadLetterRetry::NotFound => {}
        }
        if asked_about == Some(id) {
            self.asked_about = Some(outcome);
        }
    }
}

/// The dispatch a parked row names, read back off the row.
///
/// The stored counterpart of [`DispatchIdentity`], which is what a live
/// `Dispatch` carries; the two are compared to match a row to the command a
/// replay just ran.
#[derive(PartialEq, Eq)]
struct ParkedIdentity {
    aggregate_name: String,
    target_stream_id: String,
    command_name: String,
}

impl ParkedIdentity {
    /// Whether this row is about `dispatch`.
    ///
    /// The command's *variant* and payload are not recorded and
    /// `Dispatch::to::<A>` records `A::Command` — the command enum, not the
    /// variant — so this is in practice "the same command type at the same
    /// instance": any two dispatches of one reaction to one aggregate instance
    /// are indistinguishable here. What settles a row when they are is
    /// [`Replay::settlement_for`].
    fn names(&self, dispatch: &DispatchIdentity) -> bool {
        self.aggregate_name == dispatch.aggregate_name
            && self.target_stream_id == dispatch.target_stream_id
            && self.command_name == dispatch.command_name
    }
}

/// One dispatch a replay ran, and what it concluded.
struct ReplayedDispatch {
    identity: DispatchIdentity,
    /// `None` when it succeeded or was declined — both resolve the row.
    outcome: Option<Settlement>,
    /// Whether a row has already been settled from it, so a reaction emitting
    /// two identical dispatches settles two rows rather than one twice.
    claimed: bool,
}

/// The dispatches a replay has concluded, held until it settles.
///
/// Outside the `catch_unwind` in [`PolicyRunner::retry_reaction`] for the reason
/// the drain's [`PendingFailures`] is (ADR-0016): a panicking command handler
/// settles the replay by unwinding, and what its siblings concluded first must
/// settle their own rows instead of vanishing with the stack.
///
/// Bounded by the number of commands one reaction returns — the vector
/// `react_erased` already materialises.
#[derive(Default)]
struct ReplayedDispatches(Mutex<ReplayInProgress>);

/// What the replay has concluded, and what it is in the middle of.
#[derive(Default)]
struct ReplayInProgress {
    concluded: Vec<ReplayedDispatch>,
    /// The dispatch being awaited right now. What names the panic when the
    /// replay ends by unwinding out of a command handler, exactly as the
    /// drain's [`Attempt::in_flight`] does.
    in_flight: Option<DispatchIdentity>,
}

impl ReplayedDispatches {
    /// Record the dispatch about to be awaited, so a panic in its handler is a
    /// dispatch that concluded *with* that panic rather than one the replay
    /// never reached.
    fn dispatching(&self, identity: DispatchIdentity) {
        self.lock().in_flight = Some(identity);
    }

    fn push(&self, identity: DispatchIdentity, outcome: Option<Settlement>) {
        let mut replay = self.lock();
        replay.in_flight = None;
        replay.concluded.push(ReplayedDispatch {
            identity,
            outcome,
            claimed: false,
        });
    }

    /// Everything the replay concluded, the dispatch it unwound out of
    /// included, settled by `panic`.
    fn take(&self, panic: Option<&str>) -> Vec<ReplayedDispatch> {
        let mut replay = self.lock();
        let mut concluded = std::mem::take(&mut replay.concluded);
        if let (Some(identity), Some(message)) = (replay.in_flight.take(), panic) {
            concluded.push(ReplayedDispatch {
                identity,
                outcome: Some(Settlement::panicked(message)),
                claimed: false,
            });
        }
        concluded
    }

    /// A poisoned lock carries the dispatches concluded before the panic that
    /// poisoned it, which are exactly the ones that must still settle rows.
    fn lock(&self) -> MutexGuard<'_, ReplayInProgress> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a replay of a parked reaction concluded.
enum Replay {
    /// The reaction ran to completion: every dispatch it produced, in order.
    Ran(Vec<ReplayedDispatch>),
    /// It unwound. The dispatches concluded before the panic still settle their
    /// own rows; about the rest the replay says only that it panicked.
    Panicked {
        concluded: Vec<ReplayedDispatch>,
        message: String,
    },
}

impl Replay {
    /// What settles a row naming `identity`, given how many rows of the group
    /// name it.
    ///
    /// Matching a row to a dispatch by position is only honest when the two
    /// counts line up. They do not when a dispatch of that identity concluded
    /// without ever parking a row — the reaction sent two commands to one
    /// instance and only the later failed — or when a redelivery parked a
    /// second copy of one row (funkode-io/replay#220). Taking position on faith
    /// there archives a row whose command has just failed again, which is the
    /// one outcome a retry must never produce.
    ///
    /// So: counts aligned, settle in production order; counts apart, every row
    /// of that identity takes the same verdict — a failure among those
    /// dispatches re-parks it, all of them resolving archives it. The rows are
    /// indistinguishable by construction, so a shared error is what the table
    /// can honestly say about them.
    ///
    /// A panicked replay is matched the same way: the dispatch it unwound out
    /// of is one of its conclusions, carrying the panic, so only the dispatches
    /// it never reached are missing — and a row naming one of those falls
    /// through to [`unmatched`](Self::unmatched).
    fn settlement_for(
        &mut self,
        identity: &ParkedIdentity,
        rows_naming_it: usize,
    ) -> Option<Settlement> {
        if self.aligns_with(identity, rows_naming_it) {
            if let Some(outcome) = self.claim(identity) {
                return outcome;
            }
        } else if let Some(outcome) = self.verdict_on(identity) {
            return outcome;
        }
        self.unmatched()
    }

    /// Whether this replay ran exactly as many dispatches of `identity` as the
    /// group has rows naming it.
    fn aligns_with(&self, identity: &ParkedIdentity, rows_naming_it: usize) -> bool {
        self.concluded()
            .iter()
            .filter(|dispatch| identity.names(&dispatch.identity))
            .count()
            == rows_naming_it
    }

    /// Claim the dispatch `identity` names, if this replay ran one: `Some(None)`
    /// when it resolved, `Some(Some(_))` when it failed again, `None` when the
    /// replay produced no such dispatch, or none whose turn is still to come.
    fn claim(&mut self, identity: &ParkedIdentity) -> Option<Option<Settlement>> {
        let dispatch = self
            .concluded_mut()
            .iter_mut()
            .find(|dispatch| !dispatch.claimed && identity.names(&dispatch.identity))?;
        dispatch.claimed = true;
        Some(dispatch.outcome.clone())
    }

    /// What every row naming `identity` concluded together: the first failure
    /// among the replay's dispatches of that identity, or resolution when none
    /// of them failed. `None` when the replay produced no such dispatch — there
    /// is nothing to share a verdict from.
    ///
    /// Every dispatch of that identity is marked claimed: a row has spoken for
    /// all of them together, so none is left over to be parked anew.
    fn verdict_on(&mut self, identity: &ParkedIdentity) -> Option<Option<Settlement>> {
        let mut verdict = None;
        let mut matched = false;
        for dispatch in self.concluded_mut() {
            if !identity.names(&dispatch.identity) {
                continue;
            }
            matched = true;
            dispatch.claimed = true;
            verdict = verdict.or_else(|| dispatch.outcome.clone());
        }
        matched.then_some(verdict)
    }

    /// What settles a row naming a command this replay did not produce.
    ///
    /// The reaction no longer emits it, which resolves the row the way a
    /// declined command does — unless the reaction never got far enough to say,
    /// which only a panic does.
    fn unmatched(&self) -> Option<Settlement> {
        match self {
            Self::Panicked { message, .. } => Some(Settlement::panicked(message)),
            Self::Ran(_) => None,
        }
    }

    /// What settles a row that names no command at all: the replay as a whole,
    /// which is the only thing such a row can be judged by.
    ///
    /// The **first** failure the replay concluded, as the all-or-nothing retry
    /// this row was parked under would have stopped at; the panic only when the
    /// replay concluded nothing at all, which is a panic in `react` itself.
    /// Every dispatch is marked claimed: the row stands for the whole reaction,
    /// so it has already spoken for all of them.
    fn verdict(&mut self) -> Option<Settlement> {
        let panicked = match self {
            Self::Panicked { message, .. } => Some(Settlement::panicked(message)),
            Self::Ran(_) => None,
        };
        let mut verdict = None;
        for dispatch in self.concluded_mut() {
            dispatch.claimed = true;
            verdict = verdict.or_else(|| dispatch.outcome.clone());
        }
        verdict.or(panicked)
    }

    /// The failures no row spoke for: commands this reaction did not park
    /// before, which the retry has just watched fail.
    ///
    /// Borrowed rather than consumed, so a settlement that rolled back can be
    /// attempted again from the same replay. Bounded by the dispatch vector, of
    /// which this is the part nothing has settled.
    fn unclaimed_failures(&self) -> Vec<UnclaimedFailure> {
        self.concluded()
            .iter()
            .filter(|dispatch| !dispatch.claimed)
            .filter_map(|dispatch| {
                Some(UnclaimedFailure {
                    identity: dispatch.identity.clone(),
                    settlement: dispatch.outcome.clone()?,
                })
            })
            .collect()
    }

    /// Forget what has been claimed: the transaction that claimed it rolled
    /// back, so no row in the table speaks for any of these dispatches.
    fn forget_claims(&mut self) {
        for dispatch in self.concluded_mut() {
            dispatch.claimed = false;
        }
    }

    fn concluded(&self) -> &[ReplayedDispatch] {
        match self {
            Self::Ran(concluded) | Self::Panicked { concluded, .. } => concluded,
        }
    }

    fn concluded_mut(&mut self) -> &mut Vec<ReplayedDispatch> {
        match self {
            Self::Ran(concluded) | Self::Panicked { concluded, .. } => concluded,
        }
    }
}

/// A dispatch that failed and that no row of the reaction spoke for.
struct UnclaimedFailure {
    identity: DispatchIdentity,
    settlement: Settlement,
}

/// What a row that is still failing is re-parked with.
#[derive(Clone)]
struct Settlement {
    error_kind: String,
    error_message: String,
}

impl Settlement {
    fn of(failure: &DispatchFailure) -> Self {
        Self {
            error_kind: failure.error_kind(),
            error_message: failure.to_string(),
        }
    }

    fn panicked(message: &str) -> Self {
        Self {
            error_kind: PANIC_ERROR_KIND.to_string(),
            error_message: message.to_string(),
        }
    }
}

/// The failures of the attempt in progress, held until the delivery settles.
///
/// Lives outside the `catch_unwind` in [`Delivery::react_to_event`] rather than
/// on the attempt loop's stack: a panicking command handler settles the delivery
/// by unwinding, and the failures its siblings produced first are parked with
/// the panic instead of vanishing with the stack (ADR-0016).
///
/// `failures` is bounded by the number of commands one reaction returns for an
/// event — the vector `react_erased` already materialises — and is emptied at
/// the start of every attempt, so what is parked is the settling attempt's
/// outcome and not a tally across attempts (funkode-io/replay#209).
///
/// The `Mutex` is what makes the type usable across the unwind boundary, not
/// concurrency: one task pushes, and never across an `await`.
#[derive(Default)]
struct PendingFailures(Mutex<Attempt>);

impl PendingFailures {
    /// Start attempt `number`, discarding what the previous one failed on — a
    /// retry re-executes the same commands and produces its own failures.
    ///
    /// Called before the reaction runs, not before the first dispatch: `react`
    /// is user code and can panic, and the panic path must not park an earlier
    /// attempt's failures as if this one had produced them.
    fn begin(&self, number: u32) {
        let mut attempt = self.lock();
        attempt.number = number;
        attempt.failures.clear();
        attempt.in_flight = None;
    }

    /// A hold on a busy command opened at `since`.
    fn hold_opened(&self, since: Instant) {
        self.lock().held_since = Some(since);
    }

    /// The hold closed, and said so.
    fn hold_closed(&self) {
        self.lock().held_since = None;
    }

    /// Record the dispatch about to be awaited, so a panic in its handler is
    /// parked naming it. Cleared by [`Self::returned`] whatever the outcome, so
    /// what an unwind finds here is the dispatch it unwound out of.
    fn dispatching(&self, identity: DispatchIdentity) {
        self.lock().in_flight = Some(identity);
    }

    fn returned(&self) {
        self.lock().in_flight = None;
    }

    fn push(&self, identity: DispatchIdentity, failure: DispatchFailure) {
        self.lock()
            .failures
            .push(FailedDispatch { identity, failure });
    }

    /// Take what the attempt in progress has failed on, leaving it empty, so a
    /// second call (the panic path after the settling path) parks nothing twice.
    fn take(&self) -> Attempt {
        std::mem::take(&mut *self.lock())
    }

    /// A poisoned lock carries the failures of the panic that poisoned it, which
    /// are exactly what must still be parked.
    fn lock(&self) -> MutexGuard<'_, Attempt> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Write the record a [`Narration`] decided on.
///
/// `info`, because these are the lines an operator reads to see work start and
/// finish: two per burst, plus one while it lasts per [`PROGRESS_EVERY`], and
/// none at all while a Policy is idle. A dispatch that commits is a `debug`
/// record ([`Delivery::execute_dispatch_within`]) and stays off in production;
/// one that is declined, retried or parked already says so at its own level.
fn narrate(policy: &str, record: Record) {
    match record {
        Record::Working => tracing::info!(
            policy = %policy,
            "policy has work to do"
        ),
        Record::Progress { events, elapsed } => tracing::info!(
            policy = %policy,
            events,
            elapsed_ms = elapsed.as_millis(),
            "policy is working through its backlog"
        ),
        Record::CaughtUp { events, elapsed } => tracing::info!(
            policy = %policy,
            events,
            elapsed_ms = elapsed.as_millis(),
            "policy is caught up"
        ),
    }
}

/// Where one poll reports what it saw.
///
/// The two axes a poll feeds, carried together because a poll speaks to both at
/// the same moments: what stopped the feed ([Progress]) and what the worker is
/// doing about it ([Narration]).
///
/// [Progress]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#progress
/// [Narration]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#narration
struct Reporting<'a> {
    /// The bracket around a burst of work. `None` for [`PolicyRunner::drain`],
    /// which polls once on the caller's command: a manual drain that opened a
    /// burst would leave a bracket nothing ever closes.
    narration: Option<&'a mut Narration>,
    /// What tells a hold on a busy command that the worker is to stop leading.
    /// Carried here because it arrives on the same channels as the reasons a
    /// burst is abandoned ([`Narration::stood_down`]).
    stand_down: StandDown,
}

impl Reporting<'_> {
    /// Tell the narration what a poll found, and write whatever record it earns.
    fn tell(&mut self, policy: &str, poll: Poll) {
        if let Some(narration) = self.narration.as_deref_mut() {
            if let Some(record) = narration.polled(poll) {
                narrate(policy, record);
            }
        }
    }
}

async fn drain_policy_once(
    cqrs: &Cqrs<PostgresEventStore>,
    pool: &Pool<Postgres>,
    executors: &HashMap<TypeId, Arc<dyn AggregateExecutor>>,
    policy: &RegisteredPolicy,
    progress: &mut PolicyProgress,
    max_depth: u32,
    reporting: &mut Reporting<'_>,
) -> Result<Polled, replay::Error> {
    let started = Instant::now();
    let name = policy.name().to_string();
    let checkpoint_size = resolve_checkpoint_batch_size(policy.settings());
    let read_batch = resolve_read_batch_size(policy.settings(), checkpoint_size);
    let dispatch_timeout = resolve_dispatch_timeout(policy.settings());
    let stand_down = reporting.stand_down.clone();
    let delivery = Delivery {
        cqrs,
        pool,
        executors,
        policy_name: &name,
        dispatch_timeout,
        stand_down: &stand_down,
    };

    // Asked once per poll, not once per stream: it is the Policy's own code, and the
    // number of times a library calls back into it should not depend on how the log is
    // laid out.
    let filter = policy.stream_filter();
    // What the Policy tracks follows from that filter, and bounds every source below: a
    // stream it does not track is never read, so it never gets a place (ADR-0031).
    let tracked = TrackedStreams::of(&filter);
    progress.track(pool, &name, &tracked).await?;

    // The sweep and its snapshot are one statement: the snapshot says exactly which
    // transactions its rows could not see.
    let sweep = sweep_for_streams(pool, progress.swept_through, read_batch).await?;
    let mut discovered = sweep.discovered.clone();
    if remember_open_transactions(&mut progress.late_writes, &sweep.in_progress) {
        progress.reconcile_fully_now();
    }
    // After the sweep, not in it: the sweep reads its `LIMIT` of positions whatever streams
    // they name, and `swept_through` passes all of them. Filtering in its SQL would make it
    // search ahead for a matching row, examining rows in proportion to the ones it skips —
    // the cost #258 measured, moved rather than removed.
    discovered.streams = tracked.keep_tracked(pool, discovered.streams).await?;
    let mut late = lookup_late_writes(
        pool,
        &progress.late_writes,
        &sweep,
        discovered.swept_through,
        read_batch,
    )
    .await?;
    late.streams = tracked.keep_tracked(pool, late.streams).await?;
    if late.force_comparison {
        progress.reconcile_fully_now();
    }
    let reconciling = progress.reconcile_is_due();
    let reconciliation = if reconciling {
        reconciliation_page(
            pool,
            &name,
            &tracked,
            &progress.reconciled_through,
            progress.reconcile_window.get(),
            read_batch,
            progress.full_reconciliation,
        )
        .await?
    } else {
        ReconciliationPage::default()
    };

    // Everything this poll decides is decided in one place: which streams it reads and in
    // what order, how far its budget gets, where that leaves the rotation, and what the
    // next poll starts from. What is left here is the I/O those decisions are about
    // (funkode-io/replay#243).
    //
    // The carried queue is copied rather than taken, and `progress` keeps the old one
    // until the settle below replaces it. Taking it would mean every way out of this
    // function between here and there loses it — a `?` on either query, and a caller who
    // drops the future: `PolicyRunner::drain` is public and can be timed out or aborted
    // half way (funkode-io/replay#246 review). A poll that never settles costs the next
    // one a re-read of streams this one may already have caught up, which the places
    // decide when it gets there.
    let mut plan = PollPlan::plan(Nominations {
        carried: progress.unfinished.clone(),
        swept: discovered.streams,
        late: late.streams,
        page: reconciliation.scanned,
        page_limit: reconciliation.rotation_limit,
        examined: reconciliation.behind,
        reconciling,
        read_batch,
        share_from: progress.share_from,
    });
    progress.share_from += 1;

    // Whether the poll found nothing to read. Narrated once its rotation is written, so
    // an operator is never told a Policy is caught up by a poll that then failed.
    let mut exhausted = false;

    // The places this poll has moved and not yet written. One entry per stream advanced
    // since the last flush, so the batch bounds it. Declared out here because a poll that
    // fails still has to say what it was holding: these places are in memory only.
    let mut advanced: Vec<Reached> = Vec::new();

    // Everything from here to the settle is I/O against what the plan decided, and every
    // way out of it — including a failed statement — goes through the settle below.
    // The late-write state goes with the sweep it was computed against, so it is taken
    // before that sweep is written: a poll that fails, or a future dropped, after the
    // sweep is persisted must not leave the tail of an older sweep behind it — the retry
    // would search from the new position with the old tail, and a writer between the two
    // would wait for the reconciliation. Taken earlier than the write it can only cover
    // more: a retry from the old position re-reads what this tail already covers.
    progress.late_writes = std::mem::take(&mut late.state);

    let drained: Result<usize, replay::Error> = async {
        // The sweep has read this stretch of log whatever the streams in it turn out to
        // owe, and a stream left unfinished is remembered rather than re-swept for.
        //
        // Written before it is taken in memory, for the reason the rotation is: a write
        // that fails, or a future dropped waiting on it, must leave this runner searching
        // from where the database says it got to. Advancing in memory first would step
        // this runner over a stretch nothing recorded, and the streams that stretch
        // nominated would be nominated again by nothing but the reconciliation.
        if discovered.swept_through > progress.swept_through {
            write_sweep(pool, &name, discovered.swept_through).await?;
            progress.swept_through = discovered.swept_through;
        }

        if plan.streams().is_empty() {
            // Nothing was nominated, so the page was empty — a source with anything to
            // offer always wins a slot. The poll is settled all the same, which is what
            // wraps the rotation: an empty page is the end of a pass, and a cursor that
            // has reached the last stream id queries past the end for ever until
            // something records that (funkode-io/replay#231 review).
            //
            // Narrated below rather than here: "caught up" is a statement about a poll
            // that finished, and this one still has its rotation to write.
            exhausted = true;
            return Ok(0);
        }

        let places = places_of(pool, &name, plan.streams()).await?;

        // The window is work, before any of it is done: a first reaction that takes
        // minutes must run inside the bracket rather than before it.
        reporting.tell(&name, Poll::Found { at: started });

        let mut executed = 0;
        let mut events_since_checkpoint = 0u32;
        // What the poll observed each place to be, which is what its checkpoints are
        // written against: a place that has moved underneath this poll belongs to an
        // operator or to another runner, and this one's arithmetic about it is stale.
        let mut observed = places.clone();

        // `read_batch_size` is a budget for the drain, not for each stream: the plan hands
        // out what is left of it a stream at a time, and stops when it is spent. What the
        // budget does not reach is carried, not lost.
        while let Some(turn) = plan.turn() {
            let stream_id = &turn.stream_id;
            let place = places.get(stream_id).copied().unwrap_or_default().seq;
            let events = read_stream(pool, filter.clone(), stream_id, place, turn.budget).await?;
            plan.read(&turn, events.len() as u32);

            let mut reached = place;
            // The position of the event at `reached`, once the poll has read one.
            let mut reached_position = 0;
            let mut superseded = false;
            for event in events {
                if let Some(raw) = event.delivered {
                    let depth = event_causation_depth(&raw);
                    if depth >= max_depth {
                        // Circuit breaker: the event's causation chain is too deep.
                        // Skip reactions but keep advancing so the policy is not wedged.
                        let (_, limit_source) = resolve_max_depth_with_source(policy.settings());
                        tracing::warn!(
                            policy        = %name,
                            event_id      = %raw.id,
                            stream_id     = %raw.stream_id,
                            global_position = event.global_position,
                            stream_seq    = event.stream_seq,
                            depth,
                            max_depth,
                            limit_source,
                            causation_chain = ?parse_causation_info(&raw),
                            "causation depth limit reached; skipping reaction to prevent runaway cascade"
                        );
                    } else {
                        // Real event within depth budget: deliver to the policy with
                        // the full resilience policy (BRV advance, retry, dead-letter),
                        // and with a panic in the reaction contained to this event.
                        executed += delivery
                            .react_to_event(policy, event.global_position, &raw)
                            .await?;
                    }
                }
                // Always track in-memory place.
                reached = event.stream_seq;
                reached_position = event.global_position;
                events_since_checkpoint += 1;
                // Told as the Policy moves rather than when the poll returns: one poll's
                // batch is dispatched event by event, each bounded only by the dispatch
                // timeout and its retries, so a poll can outlast the progress cadence
                // several times over.
                reporting.tell(
                    &name,
                    Poll::Advanced {
                        events: 1,
                        at: Instant::now(),
                    },
                );
                // Write the persistent places every `checkpoint_size` events so that
                // a crash re-processes at most `checkpoint_size - 1` events rather
                // than the full drain batch (skip-safety: a place only advances past
                // events whose reactions are already durably committed).
                if events_since_checkpoint >= checkpoint_size {
                    // Flushed out of `advanced` rather than taken from it: a checkpoint
                    // that fails leaves these places where the poll's failure path can
                    // find them, which is the only record that they moved at all.
                    advanced.push(Reached {
                        stream_id: stream_id.clone(),
                        seq: reached,
                        global_position: reached_position,
                    });
                    let kept = checkpoint_places(pool, &name, &advanced, &observed).await?;
                    for Reached { stream_id: stream, seq, .. } in &advanced {
                        if let Some(written_by) = kept.get(stream) {
                            observed.insert(
                                stream.clone(),
                                Place {
                                    seq: *seq,
                                    written_by: Some(*written_by),
                                },
                            );
                        }
                    }
                    advanced.clear();
                    events_since_checkpoint = 0;
                    if !kept.contains_key(stream_id) {
                        superseded = true;
                        break;
                    }
                }
            }

            // A stream whose place moved under the poll is left where its new owner put
            // it: nothing is written for it, and it is not carried, because the next poll
            // reads the place afresh and resumes from there.
            if superseded {
                tracing::info!(
                    policy    = %name,
                    stream_id = %stream_id,
                    "policy place moved underneath this poll; abandoning the stream and \
                     resuming from the place that is stored"
                );
                plan.abandoned(&turn);
                continue;
            }

            plan.delivered(&turn);
            if reached > place {
                advanced.push(Reached {
                    stream_id: turn.stream_id,
                    seq: reached,
                    global_position: reached_position,
                });
            }
        }

        // Final checkpoint: flush any stream advanced since the last periodic save.
        checkpoint_places(pool, &name, &advanced, &observed).await?;

        Ok(executed)
    }
    .await;

    let settled = plan.settle();

    // A poll that failed hands on the places it had moved and not written, and hands them
    // on *first*: those events were delivered, their places are in memory only, and the
    // sweep has passed the positions that would nominate those streams again. Anything
    // the cap has to drop should be a stream that costs a re-read, not one that costs a
    // redelivery.
    let carrying = if drained.is_err() {
        recovering(
            advanced.into_iter().map(|reached| reached.stream_id),
            settled.carried,
            read_batch,
        )
    } else {
        settled.carried
    };

    // The queue the next poll starts from, on every path out of this one — the failing
    // one included. `progress` has held the copy this poll planned from all along, so
    // this is the only place the queue changes: what a poll that got somewhere says is
    // still owed, replacing what it was given.
    progress.unfinished = carrying;

    // A poll that stopped on an error has not finished reading, so the cadence is not
    // stamped and the rotation is not moved: the next poll reconciles again, over a page
    // that no longer holds whatever this one did manage to read.
    let executed = drained?;

    // One call site for the rotation, taken on every path a poll finishes by — the one
    // that read nothing included, which is exactly the one a finished pass ends on
    // (funkode-io/replay#231 review).
    if settled.reconciled {
        // Written first, and taken in memory only once it is written: a runner whose
        // rotation had moved past a page the database still has it before would examine
        // that page again only after a restart.
        let rotation = settled
            .rotation
            .unwrap_or_else(|| progress.reconciled_through.clone());
        write_reconciled(pool, &name, &rotation).await?;
        progress.reconciled_through = rotation;
        progress.full_reconciliation = false;
        progress.reconciled();
    }

    if exhausted {
        reporting.tell(&name, Poll::Exhausted);
    }

    Ok(Polled {
        executed,
        // What the poll could not get to is carried, and a sweep that filled its page
        // stopped short of the log's end: either way the next poll has work waiting.
        behind: !progress.unfinished.is_empty() || sweep.full,
    })
}

/// What one poll did, and whether it knows the Policy is still behind.
struct Polled {
    /// The commands its reactions executed.
    executed: usize,
    /// Whether the poll left work it knows about: streams carried for the next poll, or
    /// log past where its sweep stopped. A worker that is behind polls again rather than
    /// waiting out its interval (funkode-io/replay#322).
    behind: bool,
}

/// The runner's machinery for delivering events to **one** policy: the
/// execution path, the tables, and the time each dispatch is allowed.
///
/// One value because the per-event path threads all of it unchanged through
/// three layers (containment → retry → one dispatch), and because
/// [`PolicyRunner::retry_dead_letter`] must reproduce it to re-run a parked row
/// the way the drain ran it.
struct Delivery<'a> {
    cqrs: &'a Cqrs<PostgresEventStore>,
    pool: &'a Pool<Postgres>,
    executors: &'a HashMap<TypeId, Arc<dyn AggregateExecutor>>,
    policy_name: &'a str,
    /// How long one dispatch may run before it is abandoned
    /// ([`resolve_dispatch_timeout`]).
    dispatch_timeout: Duration,
    /// What calls off a hold on a busy command.
    stand_down: &'a StandDown,
}

impl Delivery<'_> {
    /// Deliver one event to a policy — the runner's **per-event containment
    /// boundary**.
    ///
    /// [`Self::execute_event_reactions`] absorbs every *returned* failure; this
    /// absorbs the one failure it cannot see. A reaction is arbitrary user code
    /// called on the worker's own task, so a panic in it unwinds the worker: the
    /// policy would stop reacting for the rest of the process's life, silently.
    /// Catching here — at the event rather than at the worker — is what stops one
    /// bad event from consuming a worker's restart budget.
    ///
    /// A panic is classified **permanent on first occurrence** and parked
    /// immediately, never retried: re-running a reaction that panicked
    /// deterministically panics again. The parked row records
    /// [`PANIC_ERROR_KIND`] so an operator can tell a defect in the reaction from
    /// a command the domain refused.
    ///
    /// **Not contained**: a panic inside a task the reaction spawns itself (or
    /// hands to a blocking pool). It unwinds in its own task, outside this
    /// boundary and outside the worker, so nothing parks a dead letter for it.
    /// Nor is anything contained in a binary built with `panic = "abort"`, where
    /// a panic ends the process before any catch runs.
    ///
    /// [`AssertUnwindSafe`] is the honest claim here: what survives the catch is
    /// the database and the runner's own bookkeeping (both untouched by the
    /// unwind) plus the policy object itself, whose interior state — if it has
    /// any — is the reaction's own to keep consistent.
    async fn react_to_event(
        &self,
        policy: &RegisteredPolicy,
        global_position: i64,
        raw: &PersistedEvent<Value>,
    ) -> Result<usize, replay::Error> {
        let policy_name = self.policy_name;
        let pending = PendingFailures::default();
        let reactions = self.execute_event_reactions(policy, global_position, raw, &pending);

        match AssertUnwindSafe(reactions).catch_unwind().await {
            Ok(result) => result,
            Err(payload) => {
                let message = panic_message(&*payload);
                tracing::error!(
                    policy          = %policy_name,
                    event_id        = %raw.id,
                    stream_id       = %raw.stream_id,
                    global_position,
                    panic           = %message,
                    "policy reaction panicked; writing dead-letter and advancing cursor"
                );
                // A panic settles the delivery, so the dispatches that had
                // already failed in this attempt are parked with it: the unwind
                // crossed the buffer rather than carrying it off.
                let attempt = pending.take();
                // A hold the unwind came out of is over: it gets its closing
                // record here, as the attempt loop would have written it.
                if let Some(since) = attempt.held_since {
                    tracing::info!(
                        policy          = %policy_name,
                        event_id        = %raw.id,
                        global_position,
                        held_ms         = since.elapsed().as_millis(),
                        hold            = "left",
                        "policy reaction panicked while holding a busy command; the hold is over"
                    );
                }
                // The dispatch the unwind came out of, when it came out of one:
                // a panic in `react` itself has none, and its row says so with
                // null identity columns rather than with a guess.
                let in_flight = attempt.in_flight.clone();
                self.park(global_position, raw, attempt).await?;
                let parked = write_dead_letter(
                    self.pool,
                    DeadLetterWrite {
                        policy_name,
                        global_position,
                        event_id: raw.id,
                        identity: in_flight.as_ref(),
                        error_kind: PANIC_ERROR_KIND,
                        error_message: &message,
                        parking: Parking::Delivery,
                    },
                )
                .await?;
                if parked.is_none() {
                    parked_nothing(policy_name, raw);
                }
                Ok(0)
            }
        }
    }

    /// Execute all reactions for one event, applying the resilience policy:
    ///
    /// | Outcome                             | Action                                |
    /// |-------------------------------------|---------------------------------------|
    /// | `Ok`                                | count as executed, continue           |
    /// | `BusinessRuleViolation`             | log + advance (aggregate said no)     |
    /// | `Busy`                              | hold: back-off + retry, indefinitely, outside the budget |
    /// | Retryable (`Unavailable`, `Conflict`, `RateLimited`, or a timeout) within retry budget | back-off + retry |
    /// | Permanent or retries exhausted      | write `policy_dead_letters`, advance  |
    ///
    /// The function always returns `Ok`; failures are absorbed here so the caller's
    /// cursor always advances (a circuit-breaker, never a poison pill). A reaction
    /// that *panics* is absorbed one level out, in [`Self::react_to_event`], which
    /// is the only failure this function cannot observe.
    ///
    /// Parking happens once the delivery settles, not as each attempt produces a
    /// failure: a retryable command forces another attempt for its siblings too,
    /// and a permanently failing sibling would otherwise be parked once per
    /// attempt (funkode-io/replay#209). What is parked is the settling attempt's outcome.
    /// The attempt's failures are buffered in `pending`, which belongs to
    /// [`Self::react_to_event`]: a panic in a later dispatch settles the delivery
    /// from out there, and the failures before it are parked rather than lost to
    /// the unwind.
    ///
    /// Each dispatch is awaited for at most [`Delivery::dispatch_timeout`], so
    /// an event costs at most one timeout per dispatch per attempt.
    ///
    /// **Holding** (ADR-0036): a dispatch that fails with `Busy` keeps the Policy on
    /// this event. The reaction is tried again after a backoff that doubles up to
    /// [`HOLD_MAX_BACKOFF`], for as long as it stays busy; busy attempts spend nothing
    /// of the retry budget and park nothing. The first attempt that is anything else
    /// ends the hold and is settled by the rows above with a fresh budget; a sibling
    /// that fails retryably before the held command is reached leaves the hold open.
    /// The hold is narrated as an edge, once on entering and once on leaving. Only
    /// the worker being asked to stop leading cuts it short ([`StandDown`]), at any
    /// point of it — a backoff or a dispatch in flight: the delivery then fails,
    /// nothing is parked or advanced, and the next leader delivers the event again.
    ///
    /// **Re-react safety**: on retry the policy's `react` is called again for the
    /// same event.  `react` is pure, and the same event yields the same dispatches —
    /// including the idempotency key the command carries — so a target that absorbs a
    /// repeated key sees an earlier successful dispatch as a no-op (ADR-0027).
    async fn execute_event_reactions(
        &self,
        policy: &RegisteredPolicy,
        global_position: i64,
        raw: &PersistedEvent<Value>,
        pending: &PendingFailures,
    ) -> Result<usize, replay::Error> {
        let policy_name = self.policy_name;
        let mut attempt = 0;
        let mut hold: Option<Hold> = None;
        loop {
            pending.begin(attempt);
            let dispatches = policy.react_erased(raw);
            let mut dispatches = dispatches.into_iter();
            let mut ordinal = 0;
            let mut sessions = ReactionSessions::default();
            let mut executed = 0usize;
            let mut need_retry = false;
            let mut busy = None;
            // Whether the dispatch the hold is on came back with anything but busy.
            let mut held_dispatch_answered = false;
            // Whether the held command's first answer out of busy was a transient
            // failure, which starts the retry budget afresh from there.
            let mut budget_starts_now = false;

            while let Some(dispatch) = dispatches.next() {
                let identity = DispatchIdentity::of(ordinal, &dispatch);
                pending.dispatching(identity.clone());
                let target = DispatchTarget::of(&dispatch).into_owned();
                // Scan the existing reaction buffer to avoid a second, unbounded target index.
                let share_load = sessions.position(&target).is_some()
                    || dispatches
                        .as_slice()
                        .iter()
                        .any(|next| target.as_borrowed() == DispatchTarget::of(next));
                let running = self.execute_dispatch_within(
                    global_position,
                    raw,
                    dispatch,
                    share_load.then_some(SharedDispatch {
                        sessions: &mut sessions,
                        target,
                        policy,
                        ordinal,
                    }),
                );
                ordinal += 1;
                // Inside a hold, a dispatch is raced against the worker standing down
                // as the backoff is: a stand-down that waited for the dispatch could
                // still advance the event, or park it, for a worker no longer leading.
                // Cutting the dispatch loose is what its timeout already does
                // (ADR-0018).
                let outcome = match &hold {
                    Some(held) => tokio::select! {
                        outcome = running => outcome,
                        _ = self.stand_down.signalled() => {
                            return Err(self.abandon_hold(raw, global_position, held));
                        }
                    },
                    None => running.await,
                };
                pending.returned();

                let answers_the_hold = !matches!(&outcome, Err(failure) if failure.busy())
                    && hold
                        .as_ref()
                        .is_some_and(|held| held.dispatch.is(&identity));
                held_dispatch_answered |= answers_the_hold;

                match outcome {
                    Ok(()) => {
                        executed += 1;
                    }
                    Err(failure) if failure.busy() => {
                        busy = Some((identity, failure));
                        break; // the reaction is tried again whole, like a retry
                    }
                    // Out of busy into a transient failure: the budget is the held
                    // command's from here, whatever its siblings spent of it while it
                    // was held — they ran every attempt, and it was reached only on
                    // the ones they left it (ADR-0036: a fresh budget once it answers
                    // anything else).
                    Err(failure) if answers_the_hold && failure.retryable() => {
                        tracing::warn!(
                            policy          = %policy_name,
                            event_id        = %raw.id,
                            global_position,
                            attempt,
                            aggregate       = identity.aggregate_name,
                            target          = %identity.target_stream_id,
                            error           = %failure,
                            "held policy dispatch is no longer busy but failed with a retryable \
                             error; backing off before retry with a fresh budget"
                        );
                        need_retry = true;
                        budget_starts_now = true;
                        break;
                    }
                    Err(failure) if failure.declined() => {
                        tracing::info!(
                            policy          = %policy_name,
                            event_id        = %raw.id,
                            global_position,
                            aggregate       = identity.aggregate_name,
                            target          = %identity.target_stream_id,
                            error           = %failure,
                            "policy dispatch declined by aggregate business rule; advancing cursor"
                        );
                    }
                    Err(failure) if failure.retryable() && attempt < MAX_DISPATCH_RETRIES => {
                        tracing::warn!(
                            policy          = %policy_name,
                            event_id        = %raw.id,
                            global_position,
                            attempt,
                            aggregate       = identity.aggregate_name,
                            target          = %identity.target_stream_id,
                            error           = %failure,
                            "policy dispatch failed with retryable error; backing off before retry"
                        );
                        need_retry = true;
                        break; // skip remaining dispatches for this attempt
                    }
                    Err(failure) => {
                        // Permanent error, or retryable (including a timeout) but
                        // retries exhausted.
                        pending.push(identity, failure);
                    }
                }
            }

            drop(sessions);

            if let Some((identity, failure)) = busy {
                // Whatever this attempt buffered is dropped with it when the next one
                // begins: the reaction runs again whole, and the attempt that settles
                // it is the one that parks.
                let held = hold.get_or_insert_with(|| {
                    tracing::info!(
                        policy          = %policy_name,
                        event_id        = %raw.id,
                        stream_id       = %raw.stream_id,
                        global_position,
                        aggregate       = identity.aggregate_name,
                        target          = %identity.target_stream_id,
                        command         = identity.command_name,
                        reason          = %failure,
                        hold            = "entered",
                        "policy dispatch is busy; holding on this event until it runs"
                    );
                    let since = Instant::now();
                    pending.hold_opened(since);
                    Hold {
                        since,
                        busy_attempts: 0,
                        dispatch: identity.clone(),
                    }
                });
                // The hold follows whichever command is busy now: one held command
                // running and the next one turning busy is still the same hold, with
                // its start and its backoff, and it ends when this one answers.
                held.dispatch = identity;
                let backoff = hold_backoff(held.busy_attempts);
                held.busy_attempts = held.busy_attempts.saturating_add(1);
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = self.stand_down.signalled() => {
                        return Err(self.abandon_hold(raw, global_position, held));
                    }
                }
                // A fresh budget for whatever the reaction meets once it runs.
                attempt = 0;
                continue;
            }

            // The hold is over when the command it is on answers, or when the delivery
            // settles without reaching it again. A sibling that fails retryably before
            // the held command is reached leaves the hold open: closing it there would
            // reopen it on the next busy answer, narrating a hold that never ended and
            // restarting its backoff.
            if held_dispatch_answered || !need_retry {
                if let Some(held) = hold.take() {
                    pending.hold_closed();
                    tracing::info!(
                        policy          = %policy_name,
                        event_id        = %raw.id,
                        global_position,
                        busy_attempts   = held.busy_attempts,
                        held_ms         = held.since.elapsed().as_millis(),
                        hold            = "left",
                        "policy dispatch is no longer busy; the hold is over"
                    );
                }
            }

            if !need_retry {
                self.park(global_position, raw, pending.take()).await?;
                return Ok(executed);
            }

            if budget_starts_now {
                attempt = 0;
            }

            // Exponential back-off: 100 ms, 200 ms, 400 ms, …
            let backoff = Duration::from_millis(100 * (1u64 << attempt.min(5)));
            match &hold {
                Some(held) => tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = self.stand_down.signalled() => {
                        return Err(self.abandon_hold(raw, global_position, held));
                    }
                },
                None => tokio::time::sleep(backoff).await,
            }
            attempt += 1;
        }
    }

    /// Let go of a hold because the worker is to stop leading, saying so, and return
    /// the error that ends the poll: nothing is parked or advanced, and whoever leads
    /// next delivers the event again.
    fn abandon_hold(
        &self,
        raw: &PersistedEvent<Value>,
        global_position: i64,
        held: &Hold,
    ) -> replay::Error {
        tracing::info!(
            policy          = %self.policy_name,
            event_id        = %raw.id,
            global_position,
            busy_attempts   = held.busy_attempts,
            held_ms         = held.since.elapsed().as_millis(),
            hold            = "abandoned",
            "policy stopped leading while holding a busy command; \
             the event is delivered again by whoever leads next"
        );
        replay::Error::unavailable("policy stopped leading while holding a busy command")
            .with_operation("policy_drain")
            .with_context("policy", self.policy_name)
    }

    /// Write a dead letter for everything an attempt failed on, each row naming
    /// the dispatch it is about.
    async fn park(
        &self,
        global_position: i64,
        raw: &PersistedEvent<Value>,
        attempt: Attempt,
    ) -> Result<(), replay::Error> {
        let Attempt {
            number, failures, ..
        } = attempt;
        for FailedDispatch { identity, failure } in failures {
            tracing::error!(
                policy          = %self.policy_name,
                event_id        = %raw.id,
                global_position,
                attempt         = number,
                aggregate       = identity.aggregate_name,
                target          = %identity.target_stream_id,
                command         = identity.command_name,
                error           = %failure,
                "policy dispatch failed permanently; writing dead-letter and advancing cursor"
            );
            let parked = write_dead_letter(
                self.pool,
                DeadLetterWrite {
                    policy_name: self.policy_name,
                    global_position,
                    event_id: raw.id,
                    identity: Some(&identity),
                    error_kind: &failure.error_kind(),
                    error_message: &failure.to_string(),
                    parking: Parking::Delivery,
                },
            )
            .await?;
            if parked.is_none() {
                parked_nothing(self.policy_name, raw);
            }
        }
        Ok(())
    }

    async fn execute_dispatch<'a>(
        &'a self,
        global_position: i64,
        raw: &PersistedEvent<Value>,
        dispatch: Dispatch,
        shared: Option<SharedDispatch<'a, '_>>,
    ) -> Result<(), replay::Error> {
        let policy_name = self.policy_name;
        let executor = self.executors.get(&dispatch.target()).ok_or_else(|| {
            replay::Error::invalid_input(
                "no services registered for the aggregate targeted by a policy dispatch",
            )
            .with_operation("policy_drain")
            .with_context("policy", policy_name)
            .with_context("aggregate", dispatch.aggregate_name())
        })?;

        let metadata = merge_dispatch_metadata(
            causation_metadata(policy_name, global_position, raw),
            dispatch.metadata().cloned(),
        )
        .map_err(|err| {
            err.with_operation("policy_drain")
                .with_context("policy", policy_name)
                .with_context("aggregate", dispatch.aggregate_name())
        })?;

        let Some(SharedDispatch {
            sessions,
            target,
            policy,
            ordinal,
        }) = shared
        else {
            return executor.execute(self.cqrs, dispatch, metadata).await;
        };

        let previous = sessions.take(&target);
        let mut session = previous.unwrap_or_else(|| executor.session(self.cqrs));
        session
            .execute(
                dispatch,
                metadata,
                Box::new(|| policy.react_erased(raw).into_iter().nth(ordinal)),
            )
            .await?;
        sessions.keep(target, session);
        Ok(())
    }

    /// Cancelling the future is all a timeout can do: work the reaction moved
    /// onto another task keeps running, unobserved (ADR-0018).
    async fn execute_dispatch_within<'a>(
        &'a self,
        global_position: i64,
        raw: &PersistedEvent<Value>,
        dispatch: Dispatch,
        shared: Option<SharedDispatch<'a, '_>>,
    ) -> Result<(), DispatchFailure> {
        let policy_name = self.policy_name;
        let limit = self.dispatch_timeout;
        // Read before the dispatch is moved into the call; on a timeout it is the
        // only thing that names what the worker was waiting for.
        let aggregate = dispatch.aggregate_name();
        let started = Instant::now();

        match tokio::time::timeout(
            limit,
            self.execute_dispatch(global_position, raw, dispatch, shared),
        )
        .await
        {
            Ok(Ok(())) => {
                // The only per-dispatch record, and the reason the edge-triggered
                // lines above can stay two per burst: an operator who needs to see
                // every command a Policy sent turns this on for as long as they are
                // looking. A ten-thousand-row import fans out to six figures of
                // these, which is why it is never on by default.
                tracing::debug!(
                    policy          = %policy_name,
                    event_id        = %raw.id,
                    stream_id       = %raw.stream_id,
                    global_position,
                    aggregate,
                    elapsed_ms      = started.elapsed().as_millis(),
                    "policy dispatch committed"
                );
                Ok(())
            }
            Ok(Err(error)) => Err(DispatchFailure::Returned(error)),
            Err(_) => {
                tracing::warn!(
                    policy          = %policy_name,
                    event_id        = %raw.id,
                    stream_id       = %raw.stream_id,
                    global_position,
                    aggregate,
                    timeout_ms      = limit.as_millis(),
                    elapsed_ms      = started.elapsed().as_millis(),
                    "policy dispatch exceeded its dispatch timeout; abandoning it"
                );
                Err(DispatchFailure::TimedOut { limit })
            }
        }
    }
}

/// Say why a delivery that failed left no dead letter: its event was deleted with its
/// stream while the reaction ran (ADR-0033), and a row for it could never be retried.
fn parked_nothing(policy_name: &str, raw: &PersistedEvent<Value>) {
    tracing::info!(
        policy    = %policy_name,
        event_id  = %raw.id,
        stream_id = %raw.stream_id,
        "the triggering event has been deleted with its stream; parking nothing for it"
    );
}

/// Read the message out of a caught panic's payload.
///
/// `panic!` carries a `&'static str` when its argument is a literal and a
/// `String` when it is formatted; anything else reached `panic_any` and has no
/// message to report.
fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "reaction panicked with a payload that is neither &str nor String".to_string()
    }
}

/// One parked command, as [`write_dead_letter`] writes it: which reaction, which
/// dispatch of it, and what that dispatch failed with.
struct DeadLetterWrite<'a> {
    policy_name: &'a str,
    global_position: i64,
    event_id: uuid::Uuid,
    /// The dispatch the row names. `None` only where there is none to name: a
    /// panic in `react` itself, which fails before it has built one.
    identity: Option<&'a DispatchIdentity>,
    error_kind: &'a str,
    error_message: &'a str,
    parking: Parking,
}

/// Why a row is being parked: which of the two writers is at the keyboard.
///
/// Both go through [`write_dead_letter`], and both may find the row already
/// there — but only one of them is a delivery of the event. A retry that parks a
/// command the reaction had not parked is racing another retry of the same
/// reaction, not watching the event arrive again, and must not say it was
/// delivered again (funkode-io/replay#227).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Parking {
    /// The drain parked it, for the delivery it is settling.
    Delivery,
    /// A retry parked it, for a command the reaction had not parked before.
    Retry,
}

/// Write a dead-letter record for a reaction that could not be completed.
///
/// `error_kind` is the [`replay::ErrorKind`] of a returned error, or
/// [`PANIC_ERROR_KIND`] when the reaction panicked.
///
/// `identity` names the dispatch that failed. `None` only where there is no
/// dispatch to name — a panic in `react` itself, which fails before it has built
/// one — and the row's identity columns stay null.
///
/// **One row per parked command per reaction.** The park is written before the
/// batched cursor checkpoint, so a crash in between — or an operator rewinding
/// the cursor — delivers the event again and parks the same command again. The
/// `ON CONFLICT` refreshes the row that command already has with the error this
/// delivery produced rather than leaving a second generation of rows behind
/// (ADR-0024). It does **not** touch `created_at` (when the command first
/// failed) or the retry bookkeeping: a redelivery is not a [`retry_dead_letter`]
/// — nobody invoked the control surface.
///
/// Only a [`Parking::Delivery`] writes anything to a row that already exists. A
/// [`Parking::Retry`] parks a command the reaction had not parked, so a row
/// under that key means another writer got there first — a delivery of the
/// event, or another retry of the same reaction (ADR-0021) — and this retry's
/// error is not newer than theirs. It leaves the row untouched and says so in
/// [`Parked::conflicted`], which the caller reports as
/// [`DeadLetterRetry::Superseded`]. The failure is not lost either way: the row
/// is a row for that command, parked and active.
///
/// `clock_timestamp()`, not `now()`, and never backwards: `now()` is fixed at
/// transaction start, and a retry parks inside one, so a settlement that began
/// earlier can commit later and would otherwise stamp the recency signal a live
/// delivery has already moved.
///
/// **Nothing is parked for an event that is gone.** The row is written only while the
/// triggering event is still in the log, held by a key-share lock until the write commits,
/// and `None` says it was not. A deletion of the event's stream (ADR-0033) locks every
/// event of it before it deletes the stream's dead letters, so it either waits for this
/// write and deletes the row with the rest, or has already taken the event — and a row
/// parked after it would be one no retry could ever settle.
///
/// [`retry_dead_letter`]: PolicyRunner::retry_dead_letter
async fn write_dead_letter(
    executor: impl sqlx::PgExecutor<'_>,
    park: DeadLetterWrite<'_>,
) -> Result<Option<Parked>, replay::Error> {
    let DeadLetterWrite {
        policy_name,
        global_position,
        event_id,
        identity,
        error_kind,
        error_message,
        parking,
    } = park;
    let row = sqlx::query(
        "INSERT INTO policy_dead_letters \
         (policy_name, global_position, event_id, error_kind, error_message, \
          aggregate_name, target_stream_id, command_name, dispatch_ordinal, \
          last_parked_at) \
         SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, clock_timestamp() \
           FROM events WHERE id = $3 FOR KEY SHARE \
         ON CONFLICT (policy_name, event_id, aggregate_name, target_stream_id, \
                      command_name, dispatch_ordinal) \
         DO UPDATE SET error_kind = CASE WHEN $10 THEN EXCLUDED.error_kind \
                           ELSE policy_dead_letters.error_kind END, \
                       error_message = CASE WHEN $10 THEN EXCLUDED.error_message \
                           ELSE policy_dead_letters.error_message END, \
                       deliveries = policy_dead_letters.deliveries \
                           + CASE WHEN $10 THEN 1 ELSE 0 END, \
                       last_parked_at = CASE WHEN $10 \
                           THEN GREATEST(policy_dead_letters.last_parked_at, \
                                         clock_timestamp()) \
                           ELSE policy_dead_letters.last_parked_at END \
         RETURNING id, xmax <> 0 AS conflicted",
    )
    .bind(policy_name)
    .bind(global_position)
    .bind(event_id)
    .bind(error_kind)
    .bind(error_message)
    .bind(identity.map(|i| i.aggregate_name))
    .bind(identity.map(|i| i.target_stream_id.as_str()))
    .bind(identity.map(|i| i.command_name))
    .bind(identity.map(|i| i.ordinal))
    .bind(parking == Parking::Delivery)
    .fetch_optional(executor)
    .await
    .map_err(crate::db_error)?;

    Ok(row.map(|row| Parked {
        id: row.get("id"),
        conflicted: row.get("conflicted"),
    }))
}

/// What a park wrote.
///
/// `conflicted` is read off `xmax`, which an `ON CONFLICT` insert leaves at 0 on
/// the row it inserted and at the updating transaction's id on a row it found:
/// the one thing `RETURNING` can say about which of the two happened.
struct Parked {
    id: i64,
    conflicted: bool,
}

/// Update a parked dead letter in place with the failure a retry just produced,
/// so a row that keeps failing is never duplicated — and stamp what has been
/// tried on it.
///
/// The row stays **retryable**: what makes another retry worth making is a
/// change outside the library, which the library cannot observe.
/// [`PolicyRunner::discard_dead_letter`] is what takes a row out of play.
///
/// Returns whether a row was still there to re-park. Under the group's locks
/// (see [`GroupDigest`]) that is always true; a `false` would mean a row left a
/// locked group, which is reported rather than assumed away.
async fn re_park_dead_letter(
    executor: impl sqlx::PgExecutor<'_>,
    id: i64,
    error_kind: &str,
    error_message: &str,
) -> Result<bool, replay::Error> {
    let result = sqlx::query(
        "UPDATE policy_dead_letters \
         SET error_kind = $2, error_message = $3, \
             retry_count = retry_count + 1, last_retried_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(error_kind)
    .bind(error_message)
    .execute(executor)
    .await
    .map_err(crate::db_error)?;
    Ok(result.rows_affected() > 0)
}

/// What a settlement that matched no row means: the row is gone (a concurrent
/// discard), or it is still parked but is no longer the row the replay read (a
/// delivery re-parked its command, or another retry settled it).
///
/// Asked only on that path, so a settlement that lands stays one statement.
async fn unsettled(
    executor: impl sqlx::PgExecutor<'_>,
    id: i64,
) -> Result<DeadLetterRetry, replay::Error> {
    let still_parked: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM policy_dead_letters WHERE id = $1)")
            .bind(id)
            .fetch_one(executor)
            .await
            .map_err(crate::db_error)?;

    Ok(if still_parked {
        DeadLetterRetry::Superseded
    } else {
        DeadLetterRetry::NotFound
    })
}

/// One page of the reactions a policy has parked, in the order they happened,
/// starting after `after` and stopping at `backlog`.
///
/// Bounded by [`RETRY_PAGE_SIZE`]. An outage parks one reaction per event it
/// refused, so the set this walks is the size of the outage: reading it whole
/// would hold a backlog's worth of rows for as long as the bulk retry runs,
/// which is the shape that OOM-killed a consumer in funkode-io/replay#146.
async fn load_parked_reactions(
    pool: &Pool<Postgres>,
    policy_name: &str,
    after: ReactionKeyset,
    backlog: i64,
) -> Result<Vec<ParkedReaction>, replay::Error> {
    let rows = sqlx::query(
        "SELECT global_position, event_id \
         FROM policy_dead_letters \
         WHERE policy_name = $1 AND (global_position, event_id) > ($2, $3) \
           AND global_position <= $4 \
         GROUP BY global_position, event_id \
         ORDER BY global_position ASC, event_id ASC \
         LIMIT $5",
    )
    .bind(policy_name)
    .bind(after.global_position)
    .bind(after.event_id)
    .bind(backlog)
    .bind(RETRY_PAGE_SIZE)
    .fetch_all(pool)
    .await
    .map_err(crate::db_error)?;

    Ok(rows
        .into_iter()
        .map(|row| ParkedReaction {
            policy_name: policy_name.to_string(),
            global_position: row.get("global_position"),
            event_id: row.get("event_id"),
        })
        .collect())
}

/// The furthest position this policy has parked a reaction at, or `None` when it
/// has parked none.
///
/// What a bulk retry treats as the backlog it was asked to drain. A worker drains
/// the feed forward, so anything it parks while the retry runs is at a greater
/// position and is this call's business no more than an event that has not
/// happened yet.
async fn last_parked_position(
    pool: &Pool<Postgres>,
    policy_name: &str,
) -> Result<Option<i64>, replay::Error> {
    sqlx::query_scalar(
        "SELECT MAX(global_position) FROM policy_dead_letters WHERE policy_name = $1",
    )
    .bind(policy_name)
    .fetch_one(pool)
    .await
    .map_err(crate::db_error)
}

/// What a reaction's group adds up to right now, read without locking anything.
///
/// Taken before the replay, and compared with [`lock_group`]'s reading after it:
/// the group's stand-in for a per-row version ([`GroupDigest`]).
///
/// Bounded by its shape: one row of four scalars, whatever the group holds.
///
/// `global_position` is redundant with `event_id` — one event has one position —
/// and is in the filter to make it a prefix match on
/// `idx_dead_letters_policy_reaction`.
async fn group_digest(
    executor: impl sqlx::PgExecutor<'_>,
    reaction: &ParkedReaction,
) -> Result<GroupDigest, replay::Error> {
    let row = sqlx::query(
        "SELECT count(*) AS rows, \
                coalesce(sum(deliveries), 0) AS deliveries, \
                coalesce(sum(retry_count), 0) AS retries, \
                max(last_parked_at) AS last_parked_at \
         FROM policy_dead_letters \
         WHERE policy_name = $1 AND global_position = $2 AND event_id = $3",
    )
    .bind(&reaction.policy_name)
    .bind(reaction.global_position)
    .bind(reaction.event_id)
    .fetch_one(executor)
    .await
    .map_err(crate::db_error)?;

    Ok(GroupDigest::of(&row))
}

/// The same four aggregates, over a group every row of which is locked until the
/// transaction ends.
///
/// The lock is what makes the comparison decisive rather than advisory: a writer
/// that had already moved a row shows up in the numbers, and one that has not yet
/// cannot move it behind the settlement's back — it waits, and applies its
/// fresher failure on top of what this retry concluded.
///
/// The aggregates sit outside the locking sub-select because `FOR UPDATE` and
/// aggregation cannot share a query level; the rows it locks are read but never
/// returned, so this stays one row of four scalars however large the group is.
async fn lock_group(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    reaction: &ParkedReaction,
) -> Result<GroupDigest, replay::Error> {
    let row = sqlx::query(
        "SELECT count(*) AS rows, \
                coalesce(sum(deliveries), 0) AS deliveries, \
                coalesce(sum(retry_count), 0) AS retries, \
                max(last_parked_at) AS last_parked_at \
         FROM (SELECT deliveries, retry_count, last_parked_at \
               FROM policy_dead_letters \
               WHERE policy_name = $1 AND global_position = $2 AND event_id = $3 \
               ORDER BY id ASC \
               FOR UPDATE) g",
    )
    .bind(&reaction.policy_name)
    .bind(reaction.global_position)
    .bind(reaction.event_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::db_error)?;

    Ok(GroupDigest::of(&row))
}

/// Open the transaction a settlement runs in: one snapshot for every page it will
/// read, every row of the group locked, and the digest that says whether this is
/// still the group the replay ran against.
///
/// The snapshot is the half of the guard the locks cannot give. A command parked
/// while the settlement walks the group is a row nobody could have locked, and
/// under the default READ COMMITTED every page takes a fresh snapshot — so a
/// later page would read that row and settle it from a replay that ran before it
/// existed, which is the chunked-rebuild problem
/// (`PostgresEventStoreBuilder::build`) in another table. Postgres requires the
/// isolation level before the transaction's first query.
///
/// The triggering event is locked before the group, the order a deletion of its
/// stream takes them in (ADR-0033): events, then the dead letters it deletes.
/// Locked the other way round, a settlement that parks a command it had not parked
/// — which locks the event — would deadlock a deletion waiting on the group. An
/// event that is already gone locks nothing, and its group has gone with it.
async fn begin_settlement<'a>(
    pool: &'a Pool<Postgres>,
    reaction: &ParkedReaction,
) -> Result<(sqlx::Transaction<'a, Postgres>, GroupDigest), replay::Error> {
    let mut tx = pool.begin().await.map_err(crate::db_error)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;

    sqlx::query("SELECT 1 FROM events WHERE id = $1 FOR KEY SHARE")
        .bind(reaction.event_id)
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;
    let digest = lock_group(&mut tx, reaction).await?;
    Ok((tx, digest))
}

/// One page of a reaction's rows, oldest first, from one half of the group.
///
/// Bounded by [`RETRY_ROW_PAGE_SIZE`]. A reaction's rows are one per command the
/// current code dispatches — plus the tail an older version of the policy parked
/// and the dedupe could not prove duplicate, which is the old code's commands
/// times the deliveries it saw and is a number nothing in the code bounds
/// (funkode-io/replay#228). Reading the group whole therefore held a table's
/// worth of strings for a reaction an upgrade had inherited.
///
/// Filter and order are the index's own (`idx_dead_letters_policy_reaction`, on
/// `(policy_name, global_position, event_id, id)`), so a page is a range scan
/// that resumes where the last one stopped rather than a sort of the group: a
/// walk over a long tail stays linear in it.
///
/// `global_position` is redundant with `event_id` — one event has one position —
/// and is in the filter to make that prefix match.
async fn load_parked_page(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    reaction: &ParkedReaction,
    phase: GroupPhase,
    after: i64,
) -> Result<Vec<ParkedRow>, replay::Error> {
    let rows = sqlx::query(phase.page())
        .bind(&reaction.policy_name)
        .bind(reaction.global_position)
        .bind(reaction.event_id)
        .bind(after)
        .bind(RETRY_ROW_PAGE_SIZE)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::db_error)?;

    Ok(rows
        .into_iter()
        .map(|row| {
            let aggregate_name: Option<String> = row.get("aggregate_name");
            let target_stream_id: Option<String> = row.get("target_stream_id");
            let command_name: Option<String> = row.get("command_name");
            ParkedRow {
                id: row.get("id"),
                identity: match (aggregate_name, target_stream_id, command_name) {
                    (Some(aggregate_name), Some(target_stream_id), Some(command_name)) => {
                        Some(ParkedIdentity {
                            aggregate_name,
                            target_stream_id,
                            command_name,
                        })
                    }
                    _ => None,
                },
            }
        })
        .collect())
}

/// How many rows of the group name each dispatch this replay ran.
///
/// Whether a row is settled in production order or shares a verdict with its
/// indistinguishable siblings is a question about the whole reaction
/// ([`Replay::settlement_for`]), so the count cannot be taken over a page. It is
/// taken **once**, before the walk, and only for the identities the replay
/// produced: a row naming a command this replay did not run is settled by
/// [`Replay::unmatched`], which never asks.
///
/// One index range scan over the group, where counting per page cost one for
/// each page — quadratic in the tail this change exists to make readable.
///
/// The arrays it binds borrow from `dispatched`, the vector `react_erased`
/// already materialised, and the rows it reads back are one per distinct
/// identity among them: bounded by what one reaction dispatches, never by the
/// group it counts. Duplicates are left in rather than deduplicated into a
/// fourth buffer — `IN` does not care.
async fn count_rows_naming(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    reaction: &ParkedReaction,
    dispatched: &[ReplayedDispatch],
) -> Result<Vec<(ParkedIdentity, usize)>, replay::Error> {
    if dispatched.is_empty() {
        return Ok(Vec::new());
    }

    let aggregates: Vec<&str> = dispatched
        .iter()
        .map(|it| it.identity.aggregate_name)
        .collect();
    let targets: Vec<&str> = dispatched
        .iter()
        .map(|it| it.identity.target_stream_id.as_str())
        .collect();
    let commands: Vec<&str> = dispatched
        .iter()
        .map(|it| it.identity.command_name)
        .collect();

    let rows = sqlx::query(
        "SELECT aggregate_name, target_stream_id, command_name, count(*) AS naming \
         FROM policy_dead_letters \
         WHERE policy_name = $1 AND global_position = $2 AND event_id = $3 \
           AND (aggregate_name, target_stream_id, command_name) \
               IN (SELECT * FROM unnest($4::text[], $5::text[], $6::text[])) \
         GROUP BY aggregate_name, target_stream_id, command_name",
    )
    .bind(&reaction.policy_name)
    .bind(reaction.global_position)
    .bind(reaction.event_id)
    .bind(&aggregates)
    .bind(&targets)
    .bind(&commands)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::db_error)?;

    Ok(rows
        .into_iter()
        .map(|row| {
            let naming: i64 = row.get("naming");
            (
                ParkedIdentity {
                    aggregate_name: row.get("aggregate_name"),
                    target_stream_id: row.get("target_stream_id"),
                    command_name: row.get("command_name"),
                },
                naming as usize,
            )
        })
        .collect())
}

/// Move a dead letter out of the active `policy_dead_letters` table into the
/// `discarded_dead_letters` archive in a single statement, recording why it
/// left (`reason`: `retried`, `discarded`).
///
/// The `DELETE ... RETURNING` feeds the `INSERT` so the row is removed from the
/// active set and preserved for audit atomically. Returns `true` when a row was
/// moved, `false` when no active row matched.
///
/// What keeps a retry from archiving a row a delivery re-parked while the replay
/// ran is the group's lock and digest ([`GroupDigest`]), taken before any row of
/// it is settled — so this statement matches on `id` and nothing else, and a
/// discard, which re-runs nothing and holds no group, uses the same one.
///
/// A move with reason `retried` is a retry settling the row, so it stamps the
/// retry bookkeeping the same way [`re_park_dead_letter`] does; a discard
/// re-runs nothing and stamps nothing.
async fn move_dead_letter_to_archive(
    executor: impl sqlx::PgExecutor<'_>,
    id: i64,
    reason: &str,
) -> Result<bool, replay::Error> {
    let result = sqlx::query(
        "WITH moved AS ( \
             DELETE FROM policy_dead_letters \
             WHERE id = $1 \
             RETURNING id, policy_name, global_position, event_id, error_kind, \
                       error_message, created_at, aggregate_name, target_stream_id, \
                       command_name, retry_count, last_retried_at, dispatch_ordinal, \
                       deliveries, last_parked_at \
         ) \
         INSERT INTO discarded_dead_letters \
             (dead_letter_id, policy_name, global_position, event_id, error_kind, \
              error_message, created_at, reason, aggregate_name, target_stream_id, \
              command_name, retry_count, last_retried_at, dispatch_ordinal, \
              deliveries, last_parked_at) \
         SELECT id, policy_name, global_position, event_id, error_kind, \
                error_message, created_at, $2, aggregate_name, target_stream_id, \
                command_name, \
                retry_count + (CASE WHEN $2 = 'retried' THEN 1 ELSE 0 END), \
                CASE WHEN $2 = 'retried' THEN now() ELSE last_retried_at END, \
                dispatch_ordinal, deliveries, last_parked_at \
         FROM moved",
    )
    .bind(id)
    .bind(reason)
    .execute(executor)
    .await
    .map_err(crate::db_error)?;

    Ok(result.rows_affected() > 0)
}

/// Load a single event by its primary key, shaped exactly like [`read_stream`] delivers
/// one, so it can be fed back into a policy's erased reaction during retry.
async fn load_event_by_id(
    pool: &Pool<Postgres>,
    event_id: uuid::Uuid,
) -> Result<Option<PersistedEvent<Value>>, replay::Error> {
    let row = sqlx::query(
        "SELECT id, data, metadata, stream_id, type, version, created, aggregate_version, \
         global_position, compacted_snapshot FROM events WHERE id = $1",
    )
    .bind(event_id)
    .fetch_optional(pool)
    .await
    .map_err(crate::db_error)?;

    match row {
        Some(row) => Ok(Some(PersistedEvent::<Value>::try_from(row)?)),
        None => Ok(None),
    }
}

/// Sweep the log past `from` for streams with new events.
///
/// Two columns and an indexed range scan, bounded by `limit`: this runs on every poll, so
/// it is the query the design is paid for. It reads no cursors and waits for no position
/// to fill — a missing `global_position` names no stream, so there is nothing to stop at.
///
/// Online-lane rows only, through `idx_events_online_global_position`: a bulk append's
/// rows are not in the index this walks, so however large it is the sweep neither reads
/// it nor names its streams (ADR-0034). A stream that holds bulk events is still read
/// when an online event, or the reconciliation, nominates it — and [`read_stream`] steps
/// over them.
async fn sweep_for_streams(
    pool: &Pool<Postgres>,
    from: i64,
    limit: u32,
) -> Result<Sweep, replay::Error> {
    let rows = sqlx::query(
        "WITH current_snapshot AS MATERIALIZED ( \
             SELECT pg_current_snapshot() AS snapshot \
         ), active_ids AS MATERIALIZED ( \
             SELECT txid::text AS id \
               FROM current_snapshot, \
                    LATERAL pg_snapshot_xip(current_snapshot.snapshot) AS active(txid) \
              LIMIT $3 \
         ), active AS ( \
             SELECT COALESCE(array_agg(id), ARRAY[]::text[]) AS ids FROM active_ids \
         ), swept AS MATERIALIZED ( \
             SELECT global_position, stream_id FROM events \
              WHERE global_position > $1 AND lane = 'online' \
              ORDER BY global_position ASC LIMIT $2 \
         ) \
         SELECT NULL::bigint AS global_position, NULL::text AS stream_id, \
                pg_snapshot_xmax(current_snapshot.snapshot)::text AS xmax, active.ids \
           FROM current_snapshot, active \
         UNION ALL \
         SELECT global_position, stream_id, NULL, NULL FROM swept",
    )
    .bind(from)
    .bind(limit as i64)
    .bind((UNSEEN_TRANSACTION_CAP + 1) as i64)
    .fetch_all(pool)
    .await
    .map_err(crate::db_error)?;

    // One row carries the snapshot and every other row one swept event, so the result is
    // at most `limit + 1` rows and the in-progress ids — at most
    // `UNSEEN_TRANSACTION_CAP + 1` — are held once, not once per swept row.
    let snapshot = rows
        .iter()
        .find(|row| row.get::<Option<String>, _>("xmax").is_some())
        .expect("the snapshot row is returned even when the sweep is empty");
    let xmax = parse_txid(snapshot.get("xmax"))?;
    let in_progress: Vec<u64> = snapshot
        .get::<Vec<String>, _>("ids")
        .into_iter()
        .map(parse_txid)
        .collect::<Result<_, _>>()?;
    // Every row but the snapshot's is one swept position.
    let full = rows.len() > limit as usize;
    let discovered = discovered_from_sweep(
        from,
        rows.into_iter()
            .filter_map(|row| {
                Some((
                    row.get::<Option<i64>, _>("global_position")?,
                    row.get::<Option<String>, _>("stream_id")?,
                ))
            })
            .collect(),
    );

    Ok(Sweep {
        discovered,
        full,
        xmax,
        in_progress,
    })
}

/// Parse an `xid8` rendered as text. SQLx does not decode the PostgreSQL type directly.
fn parse_txid(value: String) -> Result<u64, replay::Error> {
    value.parse().map_err(|error| {
        replay::Error::internal("PostgreSQL returned an invalid transaction id")
            .with_operation("policy_sweep")
            .with_context("txid", value)
            .with_context("cause", error)
    })
}

/// Keep the snapshot's open ids even if a later query or delivery in this poll fails.
fn remember_open_transactions(state: &mut LateWriteState, active: &[u64]) -> bool {
    let active: BTreeSet<u64> = active.iter().copied().collect();
    let ended: Vec<u64> = state.unseen.difference(&active).copied().collect();
    for txid in ended {
        state.pending.entry(txid).or_insert(None);
    }

    if active.len() > UNSEEN_TRANSACTION_CAP
        || active.len().saturating_add(state.pending.len()) > UNSEEN_TRANSACTION_CAP
    {
        *state = LateWriteState::overflowed();
        return true;
    }

    state.unseen = active;
    false
}

/// Find ended transactions the sweep could not see, retaining a bounded keyset cursor for
/// any page that did not fit in this poll.
async fn lookup_late_writes(
    pool: &Pool<Postgres>,
    prior: &LateWriteState,
    sweep: &Sweep,
    swept_through: i64,
    read_batch: u32,
) -> Result<LatePoll, replay::Error> {
    let active: HashSet<u64> = sweep.in_progress.iter().copied().collect();
    let mut state = prior.clone();
    // Bounded by `read_batch`: every stream pushed comes from a row of a page, and the
    // pages of one poll share that budget.
    let mut streams = Vec::new();
    let mut rows_read = 0u32;
    let mut force_comparison = false;

    if remember_open_transactions(&mut state, &sweep.in_progress) {
        return Ok(LatePoll {
            streams,
            state,
            force_comparison: true,
        });
    }

    let counter_moved_backwards = state
        .tail
        .as_ref()
        .is_some_and(|tail| sweep.xmax < tail.seen_xmax);
    if counter_moved_backwards || state.needs_reconciliation {
        state = LateWriteState {
            tail: Some(Tail::at(sweep, swept_through)),
            unseen: active.iter().copied().collect(),
            needs_reconciliation: active.len() > UNSEEN_TRANSACTION_CAP,
            ..LateWriteState::default()
        };
        force_comparison = true;
    } else {
        // The tail and the ended transactions share the batch, and take turns leading it:
        // were the tail always first, traffic that keeps its page full would leave an
        // ended transaction to the reconciliation.
        state.pending_first = !state.pending_first;
        let order = if state.pending_first {
            [LookupPart::Pending, LookupPart::Tail]
        } else {
            [LookupPart::Tail, LookupPart::Pending]
        };
        for part in order {
            match part {
                LookupPart::Tail => {
                    let Some(tail) = state.tail.as_mut() else {
                        state.tail = Some(Tail::at(sweep, swept_through));
                        continue;
                    };
                    let page = if rows_read < read_batch {
                        Some(late_tail_page(pool, tail, sweep, read_batch - rows_read).await?)
                    } else {
                        None
                    };
                    match page {
                        Some(page) if page.complete => {
                            rows_read += page.rows.len() as u32;
                            nominate(&mut streams, page.rows);
                            *tail = Tail::at(sweep, swept_through);
                        }
                        page => {
                            // The walk resumes from its cursor, but now also owes the ids
                            // assigned since this sweep — invisible to it, possibly at
                            // positions it passed. Raising the position bound to this sweep
                            // covers them; the rows it adds below the cursor's id are ones
                            // this sweep could see, so it only re-nominates, within the
                            // same batch.
                            if let Some(page) = page {
                                rows_read += page.rows.len() as u32;
                                nominate(&mut streams, page.rows);
                                tail.after = page.after;
                            }
                            tail.swept_through = swept_through;
                            tail.seen_xmax = sweep.xmax;
                        }
                    }
                }
                LookupPart::Pending => {
                    if rows_read >= read_batch {
                        continue;
                    }
                    // Bounded by `UNSEEN_TRANSACTION_CAP`, which `remember_open_transactions`
                    // holds `pending` under.
                    let mut ids: Vec<u64> = state.pending.keys().copied().collect();
                    if let Some(after) = state.unseen_after {
                        let split = ids.partition_point(|txid| *txid <= after);
                        ids.rotate_left(split);
                    }
                    let mut last_seen = None;
                    for txid in ids {
                        last_seen = Some(txid);
                        if active.contains(&txid) {
                            continue;
                        }
                        let cursor = state.pending.get(&txid).copied().flatten();
                        // What is left of the batch now, not when the loop began: every
                        // page of this poll shares the one budget.
                        let remaining = read_batch - rows_read;
                        let page = ended_transaction_page(pool, txid, cursor, remaining).await?;
                        rows_read += page.rows.len() as u32;
                        nominate(&mut streams, page.rows);
                        match page.after {
                            Some(after) if !page.complete => {
                                state.pending.insert(txid, Some(after.1));
                            }
                            _ => {
                                state.pending.remove(&txid);
                            }
                        }
                        if rows_read >= read_batch {
                            break;
                        }
                    }
                    if let Some(last_seen) = last_seen {
                        state.unseen_after = Some(last_seen);
                    }
                }
            }
        }

        if state.unseen.len().saturating_add(state.pending.len()) > UNSEEN_TRANSACTION_CAP {
            state = LateWriteState::overflowed();
            streams.clear();
            force_comparison = true;
        }
    }

    Ok(LatePoll {
        streams,
        state,
        force_comparison,
    })
}

/// Add each row's stream to `streams` once.
fn nominate(streams: &mut Vec<String>, rows: Vec<LateRow>) {
    for row in rows {
        if !streams.contains(&row.stream_id) {
            streams.push(row.stream_id);
        }
    }
}

struct LatePage {
    rows: Vec<LateRow>,
    after: Option<(u64, i64)>,
    complete: bool,
}

struct LateRow {
    stream_id: String,
    txid: u64,
    position: i64,
}

impl LatePage {
    /// A page of at most `limit` rows, which is complete when it came back short.
    fn of(rows: Vec<LateRow>, limit: u32) -> Self {
        Self {
            after: rows.last().map(|row| (row.txid, row.position)),
            complete: rows.len() < limit as usize,
            rows,
        }
    }
}

/// A page of ended ids assigned above the previous snapshot's xmax. Its position bound is
/// the last sweep that shared that snapshot. Online-lane rows only, as the sweep:
/// `idx_events_online_commit_txid_position` holds no bulk transaction (ADR-0034).
async fn late_tail_page(
    pool: &Pool<Postgres>,
    tail: &Tail,
    sweep: &Sweep,
    limit: u32,
) -> Result<LatePage, replay::Error> {
    let active: Vec<String> = sweep.in_progress.iter().map(u64::to_string).collect();
    let rows = sqlx::query(
        "SELECT stream_id, commit_txid::text AS txid, global_position \
           FROM events \
          WHERE commit_txid >= $1::xid8 AND commit_txid < $2::xid8 \
            AND lane = 'online' \
            AND global_position <= $3 \
            AND commit_txid::text <> ALL($4::text[]) \
            AND ($5::text IS NULL OR (commit_txid, global_position) > \
                 ($5::text::xid8, $6::bigint)) \
          ORDER BY commit_txid, global_position LIMIT $7",
    )
    .bind(tail.xmax.to_string())
    .bind(sweep.xmax.to_string())
    .bind(tail.swept_through)
    .bind(active)
    .bind(tail.after.map(|(txid, _)| txid.to_string()))
    .bind(tail.after.map(|(_, position)| position))
    .bind(limit as i64)
    .fetch_all(pool)
    .await
    .map_err(crate::db_error)?;

    let rows = rows
        .into_iter()
        .map(|row| {
            Ok(LateRow {
                stream_id: row.get("stream_id"),
                txid: parse_txid(row.get("txid"))?,
                position: row.get("global_position"),
            })
        })
        .collect::<Result<_, replay::Error>>()?;
    Ok(LatePage::of(rows, limit))
}

/// A page of one ended transaction's online-lane events. The index and LIMIT bound every
/// result; a bulk segment's transaction has no row in the index, so it nominates nothing.
async fn ended_transaction_page(
    pool: &Pool<Postgres>,
    txid: u64,
    after: Option<i64>,
    limit: u32,
) -> Result<LatePage, replay::Error> {
    let rows = sqlx::query(
        "SELECT stream_id, global_position \
           FROM events \
          WHERE commit_txid = $1::xid8 AND lane = 'online' \
            AND ($2::bigint IS NULL OR global_position > $2) \
          ORDER BY global_position LIMIT $3",
    )
    .bind(txid.to_string())
    .bind(after)
    .bind(limit as i64)
    .fetch_all(pool)
    .await
    .map_err(crate::db_error)?;

    let rows = rows
        .into_iter()
        .map(|row| LateRow {
            stream_id: row.get("stream_id"),
            txid,
            position: row.get("global_position"),
        })
        .collect();
    Ok(LatePage::of(rows, limit))
}

/// The streams a Policy **tracks** — compares, reads and keeps a place for — which its
/// filter decides ([ADR-0031](https://github.com/funkode-io/replay/blob/main/docs/adr/0031-a-policy-filtered-by-stream-type-tracks-only-those-types.md)).
///
/// Every stream, unless the Policy's whole filter is [`StreamFilter::ForStreamTypes`].
/// Everything that depends on the answer asks this type, so what "every stream" looks like
/// in SQL is decided here: a `NULL` where a statement binds the types, and a statement of
/// its own where the plan depends on it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TrackedStreams {
    /// Every stream: the Policy's filter is anything but a top-level `ForStreamTypes`.
    Every,
    /// The streams whose `streams.type` is one of these.
    OfTypes(Vec<String>),
}

impl TrackedStreams {
    /// What a Policy under `filter` tracks. Only a top-level
    /// [`StreamFilter::ForStreamTypes`] narrows it: one nested in a combinator still
    /// decides delivery, but the Policy tracks every stream.
    fn of(filter: &StreamFilter) -> Self {
        match filter {
            StreamFilter::ForStreamTypes(types) => TrackedStreams::OfTypes(types.clone()),
            _ => TrackedStreams::Every,
        }
    }

    /// The types, as `policy_cursors.tracked_stream_types` and the statements that bind
    /// them hold them: `None`, SQL `NULL`, is every stream.
    fn as_column(&self) -> Option<&[String]> {
        match self {
            TrackedStreams::Every => None,
            TrackedStreams::OfTypes(types) => Some(types),
        }
    }

    /// Of `nominated`, the streams this Policy tracks, in the order given.
    ///
    /// No statement when it tracks every stream. Otherwise one indexed lookup per
    /// nominated stream, and the nominations are a sweep's — at most one per row it read —
    /// or a poll's carried queue, which `PollPlan::plan` caps at the read batch: either way
    /// the poll's `LIMIT` bounds this too.
    async fn keep_tracked(
        &self,
        pool: &Pool<Postgres>,
        nominated: Vec<String>,
    ) -> Result<Vec<String>, replay::Error> {
        let TrackedStreams::OfTypes(types) = self else {
            return Ok(nominated);
        };
        if nominated.is_empty() {
            return Ok(nominated);
        }

        let tracked: HashSet<String> =
            sqlx::query_scalar("SELECT id FROM streams WHERE id = ANY($1) AND type = ANY($2)")
                .bind(&nominated)
                .bind(types)
                .fetch_all(pool)
                .await
                .map_err(crate::db_error)?
                .into_iter()
                .collect();

        Ok(nominated
            .into_iter()
            .filter(|stream| tracked.contains(stream))
            .collect())
    }
}

/// Cadences compare one window; startup and forced comparisons wrap once, stopping at a
/// candidate batch. A caught-up full pass costs roughly `ceil(tracked / window)` statements
/// (plus boundary probes); delivery waits for that pass to finish.
async fn reconciliation_page(
    pool: &Pool<Postgres>,
    name: &str,
    tracked: &TrackedStreams,
    after: &str,
    scan_limit: u32,
    candidate_limit: u32,
    full_scan: bool,
) -> Result<ReconciliationPage, replay::Error> {
    if scan_limit == 0 || (full_scan && candidate_limit == 0) {
        return Ok(ReconciliationPage::default());
    }

    let mut cursor = after.to_string();
    let mut wrapped = false;
    // Bounded by candidate_limit in full mode, scan_limit otherwise.
    let mut behind = Vec::new();

    loop {
        // Two statements rather than one `$4 IS NULL OR type = ANY($4)`: the planner
        // would have to pick one plan for both, and the one that serves every stream
        // reads every row of every type.
        let query = match tracked {
            TrackedStreams::Every => sqlx::query(RECONCILIATION_PAGE)
                .bind(name)
                .bind(&cursor)
                .bind(scan_limit as i64)
                .bind(after),
            TrackedStreams::OfTypes(types) => sqlx::query(RECONCILIATION_PAGE_OF_TYPES)
                .bind(name)
                .bind(&cursor)
                .bind(scan_limit as i64)
                .bind(types)
                .bind(after),
        };
        let rows = query.fetch_all(pool).await.map_err(crate::db_error)?;
        let mut scanned = Vec::with_capacity(rows.len());

        let page_len = rows.len();
        let mut reached_start = false;
        for row in rows {
            let id: String = row.get("id");
            if wrapped && row.get("past_start") {
                reached_start = true;
                break;
            }
            if row.get("behind") {
                behind.push(id.clone());
            }
            scanned.push(id);

            if full_scan && behind.len() as u32 == candidate_limit {
                return Ok(ReconciliationPage {
                    scanned: behind.clone(),
                    behind,
                    rotation_limit: candidate_limit,
                });
            }
        }

        if !full_scan {
            return Ok(ReconciliationPage {
                scanned,
                behind,
                rotation_limit: scan_limit,
            });
        }
        if reached_start || page_len < scan_limit as usize {
            if !wrapped && !after.is_empty() {
                cursor.clear();
                wrapped = true;
                continue;
            }
            return Ok(ReconciliationPage {
                scanned: behind.clone(),
                behind,
                rotation_limit: candidate_limit,
            });
        }

        cursor = scanned
            .last()
            .cloned()
            .expect("a full scan page is non-empty when it reaches the scan limit");
    }
}

/// The maximum stream rows compared by one reconciliation statement.
const DEFAULT_RECONCILE_WINDOW: NonZeroU32 = NonZeroU32::new(10_000).unwrap();

/// A join let PostgreSQL scan every cursor for the policy (#299). The scalar subquery
/// keeps cursor reads to one primary-key probe per window row.
const RECONCILIATION_PAGE: &str =
    "SELECT s.id, s.id > $4 AS past_start, s.stream_seq > COALESCE((SELECT c.stream_seq \
       FROM policy_stream_cursors c WHERE c.policy = $1 AND c.stream_id = s.id), 0) AS behind \
     FROM (SELECT id, stream_seq FROM streams WHERE id > $2 ORDER BY id LIMIT $3) s \
     ORDER BY s.id";

/// [`reconciliation_page`] for a Policy that tracks the stream types in `$4`: one bounded walk
/// of `idx_streams_type_id` per tracked type, then the first `$3` rows of the merged walks
/// in id order, compared with the Policy's places.
///
/// The plan is type-first by construction, not by the planner's choice
/// (funkode-io/replay#277). Ordered by `id` alone, the per-type walk is also served by
/// `streams_pkey` filtered by type, which PostgreSQL prefers when the heap lies in id
/// order and it guesses the `LIMIT` stops the walk early — and a caught-up Policy then
/// walks every stream of every type. Ordered by `(type, id)` and bounded as a range of
/// that index, with no `type = …` equality to collapse the `type` out of the ordering,
/// the walk has one index that serves it without a sort.
///
/// The window reads at most `types × $3` stream rows before the outer `LIMIT`; cursor
/// lookups happen only for the resulting `$3` rows. `DISTINCT` keeps a type listed twice
/// from returning its streams twice.
const RECONCILIATION_PAGE_OF_TYPES: &str =
    "SELECT x.id, x.id > $5 AS past_start, x.stream_seq > COALESCE((SELECT c.stream_seq \
       FROM policy_stream_cursors c WHERE c.policy = $1 AND c.stream_id = x.id), 0) AS behind \
     FROM (SELECT s.id, s.stream_seq \
       FROM (SELECT DISTINCT type FROM unnest($4::text[]) AS u(type)) t \
       CROSS JOIN LATERAL (SELECT s.id, s.stream_seq FROM streams s \
         WHERE (s.type, s.id) > (t.type, $2) AND s.type <= t.type \
         ORDER BY s.type, s.id LIMIT $3) s \
       ORDER BY s.id LIMIT $3) x \
     ORDER BY x.id";

/// The bounded stream window compared by a Policy's reconciliation.
#[derive(Default)]
struct ReconciliationPage {
    /// Rotation order: the cadence window, or a full comparison's retained candidates.
    /// Full mode omits caught-up ids so memory stays bounded across pages.
    scanned: Vec<String>,
    /// The streams in `scanned` whose head is beyond the Policy's place.
    behind: Vec<String>,
    /// The limit that distinguishes a complete page from a pass-ending short page.
    rotation_limit: u32,
}

/// A place a poll has moved a stream to and not yet written, and the event it reached it
/// at.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Reached {
    stream_id: String,
    seq: i64,
    /// The position of the event at `seq`: what a checkpoint creating the stream's first
    /// place holds on to, so a place is never written for an event a deletion has taken
    /// ([`checkpoint_places`]).
    global_position: i64,
}

/// A Policy's place in one stream, as a poll read it.
///
/// `written_by` is the transaction that last wrote the row — PostgreSQL's `xmin`, which
/// every write to the row bumps whoever issues it. It is what a checkpoint compares, so
/// that "nobody has written this since I read it" is a different fact from "somebody wrote
/// it and it holds the value I read" (funkode-io/replay#234). `None` means the poll found
/// no row, which is a stream at the beginning of itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Place {
    seq: i64,
    written_by: Option<i64>,
}

/// Where the Policy has got to in each of `streams`, and the row version it read that
/// from. A stream with no row is at 0.
async fn places_of(
    pool: &Pool<Postgres>,
    name: &str,
    streams: &[String],
) -> Result<HashMap<String, Place>, replay::Error> {
    // `xid` is 32 bits unsigned and has no `sqlx` decoding of its own, so it is read as
    // the number it is. Nothing is done with the value but compare it for equality.
    let rows = sqlx::query(
        "SELECT stream_id, stream_seq, xmin::text::bigint AS written_by \
           FROM policy_stream_cursors \
          WHERE policy = $1 AND stream_id = ANY($2)",
    )
    .bind(name)
    .bind(streams)
    .fetch_all(pool)
    .await
    .map_err(crate::db_error)?;

    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.get("stream_id"),
                Place {
                    seq: row.get("stream_seq"),
                    written_by: Some(row.get("written_by")),
                },
            )
        })
        .collect())
}

/// One stream's events past `place`, in the order they were written to it.
///
/// No contiguity to check: appends to a stream serialise on its row, so its places arrive
/// in order and a missing one cannot be an append in flight — it is the operator's doing.
/// The filter decides delivery only; an excluded row advances the place like a compaction
/// snapshot does (ADR-0013, ADR-0004). A bulk-lane row is excluded the same way, whatever
/// the filter: the place passes it and nothing fires (ADR-0034).
async fn read_stream(
    pool: &Pool<Postgres>,
    filter: StreamFilter,
    stream_id: &str,
    place: i64,
    limit: u32,
) -> Result<Vec<StreamEvent>, replay::Error> {
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT id, data, metadata, stream_id, type, version, created, aggregate_version, \
         global_position, stream_seq, compacted_snapshot, lane = 'online' AND COALESCE((",
    );
    // As a predicate NULL means no match; read as a value it must be collapsed. A
    // bulk-lane row matches no online Policy's filter, whatever the filter says: the bulk
    // lane reaches Policies through its own queue, never through this feed (ADR-0034).
    PostgresEventStore::add_filters(&mut qb, filter);
    qb.push("), FALSE) AS matches_filter FROM events WHERE stream_id = ");
    qb.push_bind(stream_id.to_string());
    qb.push(" AND stream_seq > ");
    qb.push_bind(place);
    qb.push(" ORDER BY stream_seq ASC LIMIT ");
    qb.push_bind(limit as i64);

    let rows = qb.build().fetch_all(pool).await.map_err(crate::db_error)?;

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let stream_seq: i64 = row.get("stream_seq");
        let global_position: i64 = row.get("global_position");
        let is_snapshot: bool = row.get("compacted_snapshot");
        let matches_filter: bool = row.get("matches_filter");

        // Only delivered rows are parsed; a skipped row's bytes are still fetched.
        let delivered = if is_snapshot || !matches_filter {
            None
        } else {
            Some(PersistedEvent::<Value>::try_from(row)?)
        };

        events.push(StreamEvent {
            stream_seq,
            global_position,
            delivered,
        });
    }

    Ok(events)
}

/// One event of one stream, and whether this Policy reacts to it.
struct StreamEvent {
    stream_seq: i64,
    /// Carried for the causation the runner stamps and for what an operator reads in a
    /// trace: the Policy's order does not use it.
    global_position: i64,
    delivered: Option<PersistedEvent<Value>>,
}

/// Record how far the Policy has got in each stream it advanced, and report back which
/// of those writes the Policy still owned — and at what row version, so the poll can go
/// on checkpointing the streams it kept.
///
/// One statement for the batch, and a compare-and-set per stream: a place is written only
/// where the row is still the one this poll read, compared by the transaction that wrote
/// it rather than by the place it holds. Comparing the place would not do, and
/// monotonicity would do even less:
///
/// - the write to refuse is *lower* than the one this poll carries — an operator rewinding
///   a stream to force a redelivery (ADR-0012) against a poll that is mid-batch, whose
///   higher place would otherwise reinstate itself and undo the rewind silently;
/// - and it may hold the very value this poll read, when the operator rewinds to just
///   before the event being delivered right now. A compared place cannot see that one at
///   all (funkode-io/replay#234); a compared row version can, because PostgreSQL bumps
///   `xmin` on every write whether or not the value changes, and whether or not the writer
///   knew it had to.
///
/// The same set-and-check tells a runner that has lost its leadership that it has, which
/// is the only signal it gets.
///
/// Deleting the row is the other half of that control surface, and what protects it is
/// that a place the poll read is only ever *updated*: an update matches nothing where the
/// row has gone. What decides which half a stream is in is whether the poll saw a *row*,
/// which a place of 0 does not tell you — a stream at the beginning and a stream with no
/// row are the same number and different things (funkode-io/replay#231), and only the
/// second may be created here. An upsert would not do, even guarded on the row existing,
/// because the guard reads the snapshot the statement opened on: against a delete that
/// had not committed when the statement started, the guard sees the row, the insert waits
/// on the primary key, and once the delete commits there is nothing left to conflict
/// with, so the operator's delete is undone by an insert (funkode-io/replay#236 review).
/// A place the poll found no row for is only ever inserted, and loses to whoever created
/// one in the meantime.
///
/// And only while the event it was reached at is still in the log, held by a key-share
/// lock until the insert commits. A deletion of the stream (ADR-0033) locks every event
/// of it before it deletes the stream's places, so it either waits for this insert and
/// then deletes the place with the rest, or has already taken the event and this inserts
/// nothing. Without that, a poll that read the stream before the deletion would write it
/// a place after it — a place in the stream recreated under that id, whose events start
/// again at 1 and would be skipped up to it. The event is named by its position, which no
/// event of a recreated stream can share. The row a poll saw needs none of this: its
/// update matches nothing once a deletion has taken it.
///
/// The events are locked before any place, and in position order — the order a deletion
/// takes them in, events first and places after — so a checkpoint and a deletion queue
/// rather than deadlock. Every row both halves of the statement read comes through
/// `incoming`, which cannot produce one until `still_logged` has taken its locks: its
/// filter is an uncorrelated subquery, which PostgreSQL runs once, before the first row,
/// so an update of one stream's place cannot get ahead of a wait for another stream's
/// event. That rests on how the executor runs such a filter rather than on anything the
/// SQL promises, so `a_checkpoint_of_two_streams_racing_their_deletion_does_not_deadlock`
/// pins it.
async fn checkpoint_places(
    pool: &Pool<Postgres>,
    name: &str,
    places: &[Reached],
    observed: &HashMap<String, Place>,
) -> Result<HashMap<String, i64>, replay::Error> {
    if places.is_empty() {
        return Ok(HashMap::new());
    }

    let streams: Vec<String> = places.iter().map(|r| r.stream_id.clone()).collect();
    let seqs: Vec<i64> = places.iter().map(|r| r.seq).collect();
    let positions: Vec<i64> = places.iter().map(|r| r.global_position).collect();
    // A row the poll saw carries the version it saw; a stream it found no row for carries
    // nothing, which is what puts it in the half of the statement that may create one. A
    // place of 0 does not tell you which — a stream at the beginning and a stream with no
    // row are both 0 (funkode-io/replay#231).
    let from: Vec<Option<i64>> = places
        .iter()
        .map(|r| {
            observed
                .get(&r.stream_id)
                .and_then(|place| place.written_by)
        })
        .collect();

    let kept = sqlx::query(
        "WITH given AS ( \
             SELECT * FROM UNNEST($2::text[], $3::bigint[], $4::bigint[], $5::bigint[]) \
                       AS g(stream_id, stream_seq, observed, global_position)), \
         still_logged AS MATERIALIZED ( \
             SELECT e.global_position FROM events e \
               JOIN given g ON e.global_position = g.global_position \
                           AND e.stream_id = g.stream_id \
              WHERE g.observed IS NULL \
              ORDER BY e.global_position \
                FOR KEY SHARE OF e), \
         incoming AS MATERIALIZED ( \
             SELECT * FROM given WHERE (SELECT count(*) FROM still_logged) >= 0), \
         advanced AS ( \
             UPDATE policy_stream_cursors c \
                SET stream_seq = i.stream_seq, updated_at = now() \
               FROM incoming i \
              WHERE c.policy = $1 AND c.stream_id = i.stream_id \
                AND i.observed IS NOT NULL \
                AND c.xmin::text::bigint = i.observed \
          RETURNING c.stream_id, c.xmin::text::bigint AS written_by), \
         created AS ( \
             INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) \
             SELECT $1, i.stream_id, i.stream_seq FROM incoming i \
               JOIN still_logged l ON l.global_position = i.global_position \
             ON CONFLICT (policy, stream_id) DO NOTHING \
          RETURNING stream_id, xmin::text::bigint AS written_by) \
         SELECT stream_id, written_by FROM advanced \
          UNION ALL \
         SELECT stream_id, written_by FROM created",
    )
    .bind(name)
    .bind(&streams)
    .bind(&seqs)
    .bind(&from)
    .bind(&positions)
    .fetch_all(pool)
    .await
    .map_err(crate::db_error)?;

    // The version this statement has just left on each row it kept: what the poll must
    // compare against next time, since its own write moved the row on.
    let kept: HashMap<String, i64> = kept
        .into_iter()
        .map(|row| (row.get("stream_id"), row.get("written_by")))
        .collect();

    // What `PolicyStatus::last_checkpoint_at` is measured from: the Policy processed
    // something, whichever stream it was. A batch whose every write lost its
    // compare-and-set processed nothing that stands, so it leaves the stamp alone rather
    // than reporting an outage as fresh progress.
    if !kept.is_empty() {
        sqlx::query("UPDATE policy_cursors SET updated_at = now() WHERE name = $1")
            .bind(name)
            .execute(pool)
            .await
            .map_err(crate::db_error)?;
    }

    Ok(kept)
}

/// Where a Policy is: a place per stream, and how far discovery has swept the log.
///
/// The per-stream places are the progress. The sweep position is a hint that says where
/// to look next — never what has been delivered — so losing it, resetting it or running
/// past an uncommitted write costs a search, not an event
/// ([ADR-0026](../../docs/adr/0026-a-policy-tracks-its-position-per-stream.md)).
///
/// The places are not held in memory between polls. A poll loads places only for the
/// streams it is about to read, while reconciliation holds one fixed-size scan window;
/// an operator editing `policy_stream_cursors` is adopted on the next compared window,
/// with no extra in-memory cursor state (ADR-0012).
struct PolicyProgress {
    /// The position discovery has swept to, as last written to `policy_cursors`.
    swept_through: i64,
    /// Streams this Policy is behind on that the last poll could not finish, so the next
    /// one looks at them whatever the sweep finds. Bounded by the poll's stream limit.
    unfinished: Vec<String>,
    /// Which source takes the first slot of the next poll. Rotating it is what keeps a
    /// batch too small to divide between the three sources from shutting one out.
    share_from: usize,
    /// The stream id the last reconciliation safely passed, so the next one resumes after
    /// it. Persisted, because a runner that restarts often would otherwise rotate from the
    /// start every time and never reach the end of the sort order.
    reconciled_through: String,
    /// A newly loaded or explicitly forced reconciliation scans bounded keyset pages
    /// until it finds one candidate batch or reaches the end of the tracked streams.
    full_reconciliation: bool,
    reconcile_window: NonZeroU32,
    /// When the frontier is next compared with the places.
    reconcile: ReconcileSchedule,
    /// The streams this Policy tracks, as this worker last recorded them in
    /// `policy_cursors.tracked_stream_types`. Held so that a poll writes the column, and
    /// re-checks its carried queue, only when the filter it asked for has changed
    /// ([ADR-0031](https://github.com/funkode-io/replay/blob/main/docs/adr/0031-a-policy-filtered-by-stream-type-tracks-only-those-types.md)).
    tracked: TrackedStreams,
    /// Transaction ids and per-transaction position cursors the sweep has not yet looked
    /// up. Bounded by [`UNSEEN_TRANSACTION_CAP`].
    late_writes: LateWriteState,
}

/// The most recent sweep's transaction snapshot and the events still to look up.
///
/// This state is deliberately leader-local. Losing it costs a full comparison at the next
/// leadership start, never a delivery.
#[derive(Clone, Default)]
struct LateWriteState {
    unseen: BTreeSet<u64>,
    pending: BTreeMap<u64, Option<i64>>,
    tail: Option<Tail>,
    unseen_after: Option<u64>,
    needs_reconciliation: bool,
    /// Whether the ended transactions lead this poll's batch rather than the tail.
    pending_first: bool,
}

/// The two halves of the late-write lookup, which take turns leading a poll's batch.
#[derive(Clone, Copy)]
enum LookupPart {
    Tail,
    Pending,
}

impl LateWriteState {
    /// The state after it could no longer be trusted — over the cap, or the transaction
    /// counter moved backwards: empty, and asking for the reconciliation.
    fn overflowed() -> Self {
        Self {
            needs_reconciliation: true,
            ..Self::default()
        }
    }
}

/// A bounded keyset walk over transaction ids that were at or above the previous
/// snapshot's `xmax`.
#[derive(Clone)]
struct Tail {
    /// The walk's lower bound: the `xmax` of the sweep it began after.
    xmax: u64,
    /// The newest `xmax` any sweep has shown it, which a later one may not fall below. An
    /// unfinished walk keeps its lower bound while the counter moves on, so that bound
    /// alone would miss a reset to anywhere above it.
    seen_xmax: u64,
    swept_through: i64,
    after: Option<(u64, i64)>,
}

impl Tail {
    /// The walk the next poll owes after `sweep`, which read through `swept_through`.
    fn at(sweep: &Sweep, swept_through: i64) -> Self {
        Self {
            xmax: sweep.xmax,
            seen_xmax: sweep.xmax,
            swept_through,
            after: None,
        }
    }
}

/// One statement's sweep rows and the transaction snapshot they were read under.
struct Sweep {
    discovered: Discovered,
    /// Whether the sweep read as many positions as it was allowed: the log may go on past
    /// where it stopped.
    full: bool,
    xmax: u64,
    in_progress: Vec<u64>,
}

/// The late-write candidates and state changes a successfully settled poll may adopt.
struct LatePoll {
    streams: Vec<String>,
    state: LateWriteState,
    force_comparison: bool,
}

/// A snapshot's in-progress set is capped in code, including the overflow sentinel.
const UNSEEN_TRANSACTION_CAP: usize = 4_096;

impl PolicyProgress {
    /// Load the Policy's sweep position, creating its row the first time it runs, and
    /// record which stream types it tracks.
    ///
    /// The record is what [`crate::PolicyStatusStore`] reads to compute lag over the
    /// streams this Policy tracks: the status store has no Policy to ask. Checked on
    /// every load rather than only at bootstrap, so a filter changed between two
    /// deployments is recorded by the first worker to lead under the new one; the
    /// [`write_tracked`] that does it writes the row only if the record differs.
    async fn load(
        pool: &Pool<Postgres>,
        name: &str,
        start_at: StartAt,
        tracked: TrackedStreams,
    ) -> Result<Self, replay::Error> {
        let (swept_through, reconciled_through) = match read_sweep(pool, name).await? {
            Some(progress) => progress,
            None => bootstrap(pool, name, start_at, &tracked).await?,
        };
        write_tracked(pool, name, &tracked).await?;

        Ok(Self {
            swept_through,
            unfinished: Vec::new(),
            share_from: 0,
            reconciled_through,
            reconcile: ReconcileSchedule::after_load(resolve_reconcile_cadence()),
            full_reconciliation: true,
            reconcile_window: DEFAULT_RECONCILE_WINDOW,
            tracked,
            late_writes: LateWriteState::default(),
        })
    }

    /// Adopt the streams a poll was asked to track, if they are not what was last
    /// recorded. The filter is asked once per poll, so this does not assume it is the
    /// one the worker loaded with; it almost never changes, and then this is a comparison
    /// and no statement.
    ///
    /// A change re-checks the carried queue, the one source no other check sees: a stream
    /// left unfinished under the old filter that the new one does not track must not be
    /// read, or it gets a place. The queue is filtered before the record is written, so a
    /// failure between the two leaves the change unadopted and the next poll repeats both.
    async fn track(
        &mut self,
        pool: &Pool<Postgres>,
        name: &str,
        tracked: &TrackedStreams,
    ) -> Result<(), replay::Error> {
        if self.tracked != *tracked {
            self.unfinished = tracked.keep_tracked(pool, self.unfinished.clone()).await?;
            write_tracked(pool, name, tracked).await?;
            self.tracked = tracked.clone();
        }
        Ok(())
    }

    /// Move the first comparison after a load to the Policy's phase into the start-up
    /// window of a runner polling every `poll_interval`.
    fn spread_first_reconciliation(&mut self, name: &str, poll_interval: Duration) {
        self.reconcile
            .spread(name, startup_window(poll_interval), Instant::now());
    }

    /// This progress, comparing once every `cadence`.
    fn reconciling_every(mut self, cadence: Duration) -> Self {
        self.reconcile.every = cadence;
        self
    }

    fn with_reconcile_window(mut self, window: NonZeroU32) -> Self {
        self.reconcile_window = window;
        self
    }

    /// Make the next poll compare a full keyset walk, whatever the cadence says.
    fn reconcile_fully_now(&mut self) {
        self.full_reconciliation = true;
        self.reconcile.force();
    }

    /// Whether this poll pays for the frontier scan.
    fn reconcile_is_due(&self) -> bool {
        self.reconcile.is_due(Instant::now())
    }

    /// Record that this poll compared the frontier with the places.
    fn reconciled(&mut self) {
        self.reconcile.reconciled(Instant::now());
    }
}

/// When a Policy next compares the frontier with its places.
///
/// A loaded Policy is due on its next poll. The daemon then [spreads](Self::spread) a
/// worker's first comparison after a start or an election to the Policy's
/// [`reconcile_phase`] into the [`startup_window`], so a new leader reconciles within a
/// few polls — not within the cadence, which may be minutes: that comparison is how a
/// failover finds the writes that were in flight
/// ([ADR-0030](../../docs/adr/0030-a-late-write-is-found-by-its-commit-stamp.md)). Every
/// later comparison is due one cadence after the one before. A manual drain
/// [forces](Self::force) one regardless.
///
/// Pure over the `now` it is handed, so the decision is tested without a clock.
struct ReconcileSchedule {
    /// The moment the next comparison is due. `None` when one is due whatever the
    /// cadence says: a manual drain has asked for it.
    due_at: Option<Instant>,
    /// How long the sweep is trusted on its own. This is the whole exposure of the
    /// design: a write that commits below the sweep is delivered within a bounded number
    /// of these, which
    /// [ADR-0026](../../docs/adr/0026-a-policy-tracks-its-position-per-stream.md) states
    /// and this is the unit of.
    every: Duration,
}

impl ReconcileSchedule {
    /// The schedule of a Policy just loaded: due on its next poll.
    fn after_load(every: Duration) -> Self {
        Self {
            due_at: None,
            every,
        }
    }

    /// Make the next comparison due at the phase of `name` into `window`, counted from
    /// `now`. A window wider than the cadence is cut to the cadence: spreading must never
    /// make a first comparison later than an ordinary one.
    fn spread(&mut self, name: &str, window: Duration, now: Instant) {
        self.due_at = Some(now + reconcile_phase(name, window.min(self.every)));
    }

    /// Make the next comparison due on the next poll, whatever the phase or cadence.
    fn force(&mut self) {
        self.due_at = None;
    }

    /// Record a comparison made at `now`: the next one is a cadence later.
    fn reconciled(&mut self, now: Instant) {
        self.due_at = Some(now + self.every);
    }

    /// Whether a poll at `now` pays for the comparison.
    fn is_due(&self, now: Instant) -> bool {
        self.due_at.is_none_or(|due_at| now >= due_at)
    }
}

/// Built-in default for [`resolve_reconcile_cadence`].
///
/// Five minutes is a safety net, not the delivery bound: a late write is found on the
/// first poll after its transaction ends
/// ([ADR-0030](../../docs/adr/0030-a-late-write-is-found-by-its-commit-stamp.md)). What
/// is left to the comparison is what that lookup cannot see — a place moved by hand, the
/// late-write state lost to an overflow — so this bounds those. Lower it for a deployment
/// that moves places often; raise it for one with millions of streams.
const DEFAULT_RECONCILE_CADENCE: Duration = Duration::from_secs(300);

/// Environment variable overriding the built-in cadence, in seconds.
const RECONCILE_CADENCE_ENV_VAR: &str = "REPLAY_POLICY_RECONCILE_SECS";

/// How often a Policy compares every stream's head with its own place.
///
/// Precedence: `REPLAY_POLICY_RECONCILE_SECS` → 300s. `0` and unparseable values fall back
/// to the default rather than turning every poll into a full scan.
fn resolve_reconcile_cadence() -> Duration {
    std::env::var(RECONCILE_CADENCE_ENV_VAR)
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .map_or(DEFAULT_RECONCILE_CADENCE, Duration::from_secs)
}

/// Polls a new leader's first reconciliations are spread over.
///
/// Three: wide enough that the Policies of one runner do not all scan on the same tick,
/// narrow enough that a failover finds the writes that were in flight in seconds.
const STARTUP_SPREAD_POLLS: u32 = 3;

/// The window a new leader's first reconciliations are spread over: a few polls of a
/// runner polling every `poll_interval`.
fn startup_window(poll_interval: Duration) -> Duration {
    poll_interval.saturating_mul(STARTUP_SPREAD_POLLS)
}

/// How far into its start-up window a Policy's first reconciliation is due: its *phase*,
/// always within `[0, span)`.
///
/// Were the first reconciliation due on the first poll, every Policy would compare the
/// frontier with its places in the same moment after a start or an election, and — each
/// next one being a cadence after the last — keep doing so in lockstep
/// (funkode-io/replay#269). The phase staggers those first reconciliations across the
/// window instead.
///
/// What is guaranteed is the first one only: it is due at load plus the phase, and runs
/// on the first poll at or after that moment. Later ones are due a cadence after the
/// previous one *finished* — the time is taken after the scan — and run on a poll tick,
/// so the phases drift and Policies may draw together again over a long leadership. They
/// do not all start together, which is the burst this exists to break up.
///
/// Derived from the name, not drawn at random: a Policy keeps its phase across polls,
/// processes and runs, and the hash is FNV-1a written here rather than `DefaultHasher`,
/// whose output a Rust release is free to change.
fn reconcile_phase(name: &str, span: Duration) -> Duration {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

    let hash = name.bytes().fold(FNV_OFFSET_BASIS, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(FNV_PRIME)
    });

    let span = span.as_nanos();
    if span == 0 {
        return Duration::ZERO;
    }
    let nanos = u128::from(hash) % span;
    Duration::from_nanos(
        u64::try_from(nanos).expect("a remainder of a u64 hash is no larger than the hash"),
    )
}

/// Read how far a Policy has swept and where its rotation left off, or `None` when it has
/// no row yet.
async fn read_sweep(
    pool: &Pool<Postgres>,
    name: &str,
) -> Result<Option<(i64, String)>, replay::Error> {
    let row = sqlx::query(
        "SELECT discovered_through, reconciled_through FROM policy_cursors WHERE name = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(crate::db_error)?;

    Ok(row.map(|row| (row.get("discovered_through"), row.get("reconciled_through"))))
}

/// Create a Policy's row, and for [`StartAt::Now`] the places that mean "from here".
///
/// `Now` is the one case that writes a place per existing stream: every stream is at its
/// current head, so nothing already written is delivered. It is a single statement and it
/// happens once in a Policy's life, but it is one row per stream, which is worth knowing
/// before pointing a new Policy at a database with a million of them.
///
/// A stream created *after* this has no row and starts at 0 — correct without a special
/// case, because everything in it was written after the Policy started.
///
/// A write in flight while this runs is not counted, so its events are delivered when it
/// commits. That is the at-least-once side of the trade: a `Now` Policy may see an event
/// from just before it started, and never misses one from just after.
///
/// A stream deleted (ADR-0033) under the snapshot this reads fails it as a conflict rather
/// than seeding a place for the stream later recreated under that id, which would skip the
/// new stream's events up to the old head. The claim rolls back with it, so the retry —
/// the daemon's, after an initialization error, or the next manual drain — bootstraps
/// afresh.
///
/// The two reads it takes — where the log ends, and where each stream ends — have to be
/// one snapshot, which is why this runs in a `REPEATABLE READ` transaction. Read
/// separately, a write committing between them is seeded as processed while sitting above
/// the position the search starts from: nominated by no sweep, owed by no place, and lost
/// for good.
///
/// The policy's row is claimed *before* anything is seeded, and a runner that loses the
/// claim seeds nothing. Seeding first would let two runners bootstrapping at once combine
/// one's sweep position with the other's places: the loser's seed for a stream created
/// after the winner's snapshot conflicts with nothing, so it stands, and says a stream was
/// processed through an event above where the winner's search starts
/// (funkode-io/replay#231 review).
async fn bootstrap(
    pool: &Pool<Postgres>,
    name: &str,
    start_at: StartAt,
    tracked: &TrackedStreams,
) -> Result<(i64, String), replay::Error> {
    let mut tx = pool.begin().await.map_err(crate::db_error)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;

    // The claim, and the snapshot everything below is read in. A concurrent bootstrap
    // queues here on the primary key and comes back empty-handed.
    let claimed = sqlx::query(
        "INSERT INTO policy_cursors (name, discovered_through, updated_at) \
         VALUES ($1, 0, now()) ON CONFLICT (name) DO NOTHING RETURNING name",
    )
    .bind(name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::db_error)?;

    if claimed.is_none() {
        tx.rollback().await.map_err(crate::db_error)?;

        // Both halves come from the row, which is the Policy's and not this process's
        // opinion of it. The rotation of a row that has just been claimed is empty, so
        // reading it rather than assuming it changes nothing today — but a value that is
        // right because of when it is read is one edit from being wrong
        // (funkode-io/replay#231 review).
        return Ok(read_sweep(pool, name).await?.unwrap_or_default());
    }

    let swept_through = match start_at {
        StartAt::Beginning => 0,
        StartAt::Now => {
            sqlx::query_scalar::<_, Option<i64>>("SELECT MAX(global_position) FROM events")
                .fetch_one(&mut *tx)
                .await
                .map_err(crate::db_error)?
                .unwrap_or_default()
        }
    };

    // Only the streams the Policy tracks: a row for any other would be one it never reads
    // or writes again (ADR-0031). A NULL type array is every stream, in both statements:
    // unlike the reconciliation, this runs once in a Policy's life.
    //
    // Each seeded place is held to the head event it was read at until it commits, every
    // head locked before any place is written, in position order — the order a deletion
    // and a checkpoint lock events in. A deletion then either waits and deletes the seeded
    // place, or has deleted the head since this snapshot, which the server refuses as a
    // serialization failure. Locking the heads rather than the streams leaves an append
    // free to move a head meanwhile. Archived events count: an empty compaction archives
    // the head this snapshot saw without writing a new one. One key-share lock per tracked
    // stream, once in the Policy's life.
    if matches!(start_at, StartAt::Now) {
        sqlx::query(
            "SELECT count(*) FROM ( \
                 SELECT e.id FROM streams s \
                   JOIN events e ON e.stream_id = s.id AND e.stream_seq = s.stream_seq \
                  WHERE s.stream_seq > 0 AND ($1::text[] IS NULL OR s.type = ANY($1)) \
                  ORDER BY e.global_position FOR KEY SHARE OF e \
             ) heads",
        )
        .bind(tracked.as_column())
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;

        sqlx::query(
            "INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) \
             SELECT $1, s.id, s.stream_seq FROM streams s \
              WHERE s.stream_seq > 0 AND ($2::text[] IS NULL OR s.type = ANY($2)) \
             ON CONFLICT DO NOTHING",
        )
        .bind(name)
        .bind(tracked.as_column())
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;
    }

    // The claim went in at 0 so that it could be made before the log was read; nobody has
    // seen it yet, because it is this transaction's own uncommitted row.
    sqlx::query("UPDATE policy_cursors SET discovered_through = $2 WHERE name = $1")
        .bind(name)
        .bind(swept_through)
        .execute(&mut *tx)
        .await
        .map_err(crate::db_error)?;

    tx.commit().await.map_err(crate::db_error)?;

    // The rotation starts at the beginning of the stream ids, which is what the row this
    // transaction just inserted carries.
    Ok((swept_through, String::new()))
}

/// Record which streams a Policy tracks where [`crate::PolicyStatusStore`] can read it.
///
/// Conditional on the record differing, so a load under an unchanged filter — every load
/// but the first after a change — updates no row and leaves `policy_cursors` unwritten.
async fn write_tracked(
    pool: &Pool<Postgres>,
    name: &str,
    tracked: &TrackedStreams,
) -> Result<(), replay::Error> {
    sqlx::query(
        "UPDATE policy_cursors SET tracked_stream_types = $2 \
         WHERE name = $1 AND tracked_stream_types IS DISTINCT FROM $2",
    )
    .bind(name)
    .bind(tracked.as_column())
    .execute(pool)
    .await
    .map_err(crate::db_error)?;
    Ok(())
}

/// Record how far discovery has swept.
///
/// Monotonic and unconditional: two runners for one Policy cannot make this wrong, since
/// the worst a stale value does is sweep a stretch of log again. `updated_at` is left
/// alone — it records when the Policy last *processed* something, which a search does not.
async fn write_sweep(
    pool: &Pool<Postgres>,
    name: &str,
    swept_through: i64,
) -> Result<(), replay::Error> {
    sqlx::query(
        "UPDATE policy_cursors SET discovered_through = $2 \
         WHERE name = $1 AND discovered_through < $2",
    )
    .bind(name)
    .bind(swept_through)
    .execute(pool)
    .await
    .map_err(crate::db_error)?;
    Ok(())
}

/// Record where the rotation left off, so a restart resumes the pass rather than
/// restarting it. Unconditional, unlike the sweep: the rotation wraps, so "backwards" is
/// where it is meant to go once per pass.
async fn write_reconciled(
    pool: &Pool<Postgres>,
    name: &str,
    reconciled_through: &str,
) -> Result<(), replay::Error> {
    sqlx::query("UPDATE policy_cursors SET reconciled_through = $2 WHERE name = $1")
        .bind(name)
        .bind(reconciled_through)
        .execute(pool)
        .await
        .map_err(crate::db_error)?;
    Ok(())
}

/// Causation metadata stamped on every command a policy issues.
///
/// Records which policy reacted and which event triggered it, and increments the
/// causation depth so the runner can detect runaway event→command→event cascades.
/// Written and read through one type, [`Causation`], so the two cannot drift apart.
fn causation_metadata(
    policy_name: &str,
    global_position: i64,
    raw: &PersistedEvent<Value>,
) -> Metadata {
    Causation {
        policy: policy_name.to_string(),
        event_id: raw.id.to_string(),
        stream_id: raw.stream_id.to_string(),
        global_position,
        depth: event_causation_depth(raw) + 1,
    }
    .into_metadata()
}

/// Extract the causation depth from an event's metadata.
///
/// Events written by normal `append` calls carry no `causation` block and are
/// treated as depth 0 (the root of a potential chain).  Events emitted by policy
/// reactions carry the depth stamped in [`causation_metadata`].
fn event_causation_depth(raw: &PersistedEvent<Value>) -> u32 {
    parse_causation_info(raw).map(|c| c.depth).unwrap_or(0)
}

/// Deserialize the `causation` block from an event's metadata, if present.
fn parse_causation_info(raw: &PersistedEvent<Value>) -> Option<Causation> {
    Causation::from_metadata(&raw.metadata)
}

/// Built-in default maximum causation depth (circuit-breaker for loops).
const DEFAULT_MAX_CAUSATION_DEPTH: u32 = 10;

/// Environment variable that overrides the built-in depth limit.
const CAUSATION_DEPTH_ENV_VAR: &str = "REPLAY_MAX_CAUSATION_DEPTH";

/// Built-in default for the number of events fetched per drain call.
const DEFAULT_READ_BATCH_SIZE: u32 = 100;

/// Built-in default for the number of events between cursor persistence writes.
const DEFAULT_CHECKPOINT_BATCH_SIZE: u32 = 100;

/// Reactions read per page by [`PolicyRunner::retry_policy_dead_letters`].
///
/// Not a tunable: it bounds a buffer, and the buffer is two scalars per entry.
/// Raising it would buy nothing an operator can measure, and the round trip it
/// saves is dwarfed by the replays each page performs.
const RETRY_PAGE_SIZE: i64 = 100;

/// Rows of one reaction's group read per page while it is settled.
///
/// Not a tunable either, and the same shape of bound as [`RETRY_PAGE_SIZE`]: it
/// caps what a settlement holds, which is a row's identity strings. A retry
/// settles every row of the reaction whatever this is (ADR-0025); the number
/// only decides how many round trips that takes.
const RETRY_ROW_PAGE_SIZE: i64 = 100;

/// Environment variable that overrides the read-batch default.
const READ_BATCH_SIZE_ENV_VAR: &str = "REPLAY_READ_BATCH_SIZE";

/// Environment variable that overrides the checkpoint-batch default.
const CHECKPOINT_BATCH_SIZE_ENV_VAR: &str = "REPLAY_CHECKPOINT_BATCH_SIZE";

/// Built-in default for how long one dispatch may run before it is abandoned.
///
/// Generous on purpose: it exists to cut loose a reaction that has *stopped*,
/// not to enforce a latency budget, so it must not park a reaction that is
/// merely slow. A reaction with a legitimately longer ceiling raises it with
/// [`PolicySettings::with_dispatch_timeout`].
const DEFAULT_DISPATCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Environment variable that overrides the dispatch-timeout default, in
/// milliseconds.
const DISPATCH_TIMEOUT_ENV_VAR: &str = "REPLAY_DISPATCH_TIMEOUT_MS";

/// Resolve the effective causation depth limit for a policy.
///
/// Precedence (most-specific wins):
///   1. Per-policy override via [`PolicySettings::with_max_causation_depth`]
///   2. `REPLAY_MAX_CAUSATION_DEPTH` environment variable
///   3. Built-in default (10)
fn resolve_max_depth(settings: &PolicySettings) -> u32 {
    resolve_max_depth_with_source(settings).0
}

/// Like [`resolve_max_depth`] but also returns the source for diagnostic logging.
fn resolve_max_depth_with_source(settings: &PolicySettings) -> (u32, &'static str) {
    if let Some(d) = settings.max_causation_depth() {
        return (d, "policy override");
    }
    if let Ok(s) = std::env::var(CAUSATION_DEPTH_ENV_VAR) {
        if let Ok(d) = s.parse::<u32>() {
            return (d, CAUSATION_DEPTH_ENV_VAR);
        }
    }
    (DEFAULT_MAX_CAUSATION_DEPTH, "built-in default")
}

/// Resolve the effective checkpoint batch size (events between cursor saves).
///
/// Precedence: per-policy override → `REPLAY_CHECKPOINT_BATCH_SIZE` env var → default 100.
fn resolve_checkpoint_batch_size(settings: &PolicySettings) -> u32 {
    if let Some(n) = settings.checkpoint_batch_size() {
        return n.max(1);
    }
    if let Ok(s) = std::env::var(CHECKPOINT_BATCH_SIZE_ENV_VAR) {
        if let Ok(n) = s.parse::<u32>() {
            return n.max(1);
        }
    }
    DEFAULT_CHECKPOINT_BATCH_SIZE
}

/// Resolve the effective read-batch size: the most one poll reads of any one stream, and
/// the most streams one poll looks at.
///
/// Precedence: per-policy override → `REPLAY_READ_BATCH_SIZE` env var → default 100.
/// Enforces the invariant `read_batch_size ≥ checkpoint_batch_size`.
fn resolve_read_batch_size(settings: &PolicySettings, checkpoint_size: u32) -> u32 {
    let raw = if let Some(n) = settings.read_batch_size() {
        n.max(1)
    } else if let Ok(s) = std::env::var(READ_BATCH_SIZE_ENV_VAR) {
        s.parse::<u32>().unwrap_or(DEFAULT_READ_BATCH_SIZE).max(1)
    } else {
        DEFAULT_READ_BATCH_SIZE
    };
    // Invariant: read_batch_size ≥ checkpoint_batch_size.
    raw.max(checkpoint_size)
}

/// Resolve the effective dispatch timeout (how long one dispatch may run).
///
/// Precedence: per-policy override → `REPLAY_DISPATCH_TIMEOUT_MS` env var →
/// default 30s. `0` and unparseable values fall back to the default rather than
/// abandoning every dispatch the moment it starts.
fn resolve_dispatch_timeout(settings: &PolicySettings) -> Duration {
    dispatch_timeout_or_default(
        settings.dispatch_timeout(),
        std::env::var(DISPATCH_TIMEOUT_ENV_VAR).ok(),
    )
}

/// The precedence itself, over values rather than the process environment, so it
/// is testable without mutating global state.
fn dispatch_timeout_or_default(declared: Option<Duration>, env: Option<String>) -> Duration {
    if let Some(timeout) = declared {
        if !timeout.is_zero() {
            return timeout;
        }
    }
    env.and_then(|raw| raw.parse::<u64>().ok())
        .filter(|millis| *millis > 0)
        .map_or(DEFAULT_DISPATCH_TIMEOUT, Duration::from_millis)
}

fn merge_dispatch_metadata(
    causation: Metadata,
    dispatch: Option<Metadata>,
) -> Result<Metadata, replay::Error> {
    let Some(dispatch) = dispatch else {
        return Ok(causation);
    };

    let Value::Object(mut merged) = causation.to_json() else {
        return Err(replay::Error::internal(
            "policy causation metadata must be a JSON object",
        ));
    };

    let Value::Object(extra) = dispatch.to_json() else {
        return Err(replay::Error::invalid_input(
            "policy dispatch metadata must be a JSON object",
        ));
    };

    merge_no_collisions(&mut merged, extra)?;
    Ok(Metadata::from_json(Value::Object(merged)))
}

fn merge_no_collisions(
    destination: &mut Map<String, Value>,
    source: Map<String, Value>,
) -> Result<(), replay::Error> {
    for (key, value) in source {
        if destination.contains_key(&key) {
            return Err(replay::Error::invalid_input(
                "policy dispatch metadata contains a key that collides with causation metadata",
            )
            .with_context("key", key));
        }
        destination.insert(key, value);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use replay::Metadata;
    use serde_json::json;

    use super::{
        dispatch_timeout_or_default, hold_backoff, merge_dispatch_metadata, panic_message,
        DispatchFailure, DEFAULT_DISPATCH_TIMEOUT, HOLD_INITIAL_BACKOFF, HOLD_MAX_BACKOFF,
        TIMEOUT_ERROR_KIND,
    };

    #[test]
    fn a_policy_that_declares_a_timeout_gets_it() {
        let declared = Duration::from_millis(250);

        assert_eq!(
            dispatch_timeout_or_default(Some(declared), Some("900".into())),
            declared,
            "a declared override beats the environment"
        );
    }

    #[test]
    fn the_env_var_is_read_when_no_policy_declares_a_timeout() {
        assert_eq!(
            dispatch_timeout_or_default(None, Some("900".into())),
            Duration::from_millis(900)
        );
    }

    /// A zero timeout would abandon every dispatch the moment it started, so it
    /// is read as "unset" rather than obeyed — from either source.
    #[test]
    fn a_zero_timeout_is_not_a_timeout() {
        assert_eq!(
            dispatch_timeout_or_default(Some(Duration::ZERO), None),
            DEFAULT_DISPATCH_TIMEOUT
        );
        assert_eq!(
            dispatch_timeout_or_default(None, Some("0".into())),
            DEFAULT_DISPATCH_TIMEOUT
        );
    }

    #[test]
    fn an_unparseable_env_var_falls_back_to_the_default() {
        assert_eq!(
            dispatch_timeout_or_default(None, Some("30s".into())),
            DEFAULT_DISPATCH_TIMEOUT
        );
        assert_eq!(
            dispatch_timeout_or_default(None, None),
            DEFAULT_DISPATCH_TIMEOUT
        );
    }

    /// A timeout is parked under its own kind, and says what it exceeded: the
    /// hung command returned nothing to describe itself with.
    #[test]
    fn a_timed_out_dispatch_parks_as_a_timeout() {
        let failure = DispatchFailure::TimedOut {
            limit: Duration::from_millis(1_500),
        };

        assert_eq!(failure.error_kind(), TIMEOUT_ERROR_KIND);
        assert!(failure.retryable(), "a hang may still be a passing outage");
        assert!(!failure.declined());
        assert!(
            failure.to_string().contains("1500 ms"),
            "the parked message must name the limit it blew, got {failure}"
        );
    }

    /// The classification a returned error carries is untouched by the timeout.
    #[test]
    fn a_returned_error_keeps_its_own_kind() {
        let declined = DispatchFailure::Returned(replay::Error::business_rule_violation(
            "the account is frozen",
        ));
        let transient = DispatchFailure::Returned(replay::Error::unavailable("the ledger is down"));
        let permanent = DispatchFailure::Returned(replay::Error::invalid_input("no such account"));

        assert!(declined.declined());
        assert!(transient.retryable());
        assert!(!permanent.retryable());
        assert_eq!(
            permanent.error_kind(),
            replay::ErrorKind::InvalidInput.to_string()
        );
    }

    /// Busy is told apart from every other failure: not a refusal to advance past,
    /// and not a transient error to spend the retry budget on (ADR-0036).
    #[test]
    fn a_busy_dispatch_is_neither_declined_nor_retryable() {
        let busy = DispatchFailure::Returned(replay::Error::busy("maintenance in progress"));
        let timed_out = DispatchFailure::TimedOut {
            limit: Duration::from_millis(10),
        };

        assert!(busy.busy());
        assert!(!busy.declined());
        assert!(!busy.retryable());
        assert!(!timed_out.busy(), "a timeout says nothing about being busy");
    }

    /// A hold backs off the way the restart supervision does: doubling from the
    /// first wait, and level at the ceiling for as long as it lasts — however long
    /// that is, without overflowing.
    #[test]
    fn a_hold_backs_off_doubling_up_to_its_ceiling() {
        let waits: Vec<Duration> = (0..4).map(hold_backoff).collect();
        assert_eq!(
            waits,
            vec![
                HOLD_INITIAL_BACKOFF,
                HOLD_INITIAL_BACKOFF * 2,
                HOLD_INITIAL_BACKOFF * 4,
                HOLD_INITIAL_BACKOFF * 8,
            ]
        );
        assert_eq!(hold_backoff(10), HOLD_MAX_BACKOFF);
        assert_eq!(hold_backoff(u32::MAX), HOLD_MAX_BACKOFF);
    }

    #[test]
    fn reads_the_message_of_a_literal_panic() {
        let payload = std::panic::catch_unwind(|| panic!("reaction exploded"))
            .expect_err("must have panicked");

        assert_eq!(panic_message(&*payload), "reaction exploded");
    }

    #[test]
    fn reads_the_message_of_a_formatted_panic() {
        let event = "evt-7";
        let payload = std::panic::catch_unwind(|| panic!("reaction exploded on {event}"))
            .expect_err("must have panicked");

        assert_eq!(panic_message(&*payload), "reaction exploded on evt-7");
    }

    #[test]
    fn reports_a_panic_payload_that_carries_no_message() {
        let payload = std::panic::catch_unwind(|| std::panic::panic_any(42u8))
            .expect_err("must have panicked");

        assert_eq!(
            panic_message(&*payload),
            "reaction panicked with a payload that is neither &str nor String"
        );
    }

    #[test]
    fn merges_dispatch_metadata_without_collisions() {
        let causation = Metadata::new(json!({
            "causation": { "policy": "p", "global_position": 1 }
        }));
        let dispatch = Metadata::new(json!({
            "user_id": "u-1",
            "related_aggregate_id": "urn:catalog:1"
        }));

        let merged = merge_dispatch_metadata(causation, Some(dispatch)).expect("must merge");
        let value = merged.to_json();

        assert_eq!(value["causation"]["policy"], "p");
        assert_eq!(value["user_id"], "u-1");
        assert_eq!(value["related_aggregate_id"], "urn:catalog:1");
    }

    #[test]
    fn errors_on_metadata_key_collision() {
        let causation = Metadata::new(json!({ "causation": { "policy": "p" } }));
        let dispatch = Metadata::new(json!({ "causation": { "override": true } }));

        let err = merge_dispatch_metadata(causation, Some(dispatch)).expect_err("must fail");

        assert_eq!(err.kind(), replay::ErrorKind::InvalidInput);
        assert!(err
            .to_string()
            .contains("policy dispatch metadata contains a key that collides"));
    }
}

#[cfg(test)]
mod restart_budget_tests {
    use std::time::{Duration, Instant};

    use super::{RestartBudget, RestartDecision, WorkerSupervision};

    /// Three restarts a minute, 100 ms doubling to a 400 ms ceiling.
    fn supervision() -> WorkerSupervision {
        WorkerSupervision::default()
            .max_restarts(3)
            .restart_window(Duration::from_secs(60))
            .initial_backoff(Duration::from_millis(100))
            .max_backoff(Duration::from_millis(400))
    }

    fn restart(decision: RestartDecision) -> (Duration, u32) {
        match decision {
            RestartDecision::Restart { backoff, restarts } => (backoff, restarts),
            RestartDecision::Exhausted { restarts } => {
                panic!("expected a restart, got exhaustion after {restarts}")
            }
        }
    }

    /// A worker failing against a struggling database must not spin: each
    /// restart in the window waits twice as long as the one before it.
    #[test]
    fn each_restart_in_a_window_waits_twice_as_long() {
        let now = Instant::now();
        let mut budget = RestartBudget::new(supervision());

        assert_eq!(
            restart(budget.record_death(now)),
            (Duration::from_millis(100), 1)
        );
        assert_eq!(
            restart(budget.record_death(now + Duration::from_millis(1))),
            (Duration::from_millis(200), 2)
        );
        assert_eq!(
            restart(budget.record_death(now + Duration::from_millis(2))),
            (Duration::from_millis(400), 3)
        );
    }

    /// The doubling stops at the configured ceiling rather than growing until a
    /// restart is indistinguishable from never happening.
    #[test]
    fn the_backoff_stops_doubling_at_the_ceiling() {
        let supervision = supervision().max_restarts(10);
        let now = Instant::now();
        let mut budget = RestartBudget::new(supervision);

        let backoffs: Vec<Duration> = (0..6)
            .map(|nth| restart(budget.record_death(now + Duration::from_millis(nth))).0)
            .collect();

        assert_eq!(
            backoffs,
            vec![
                Duration::from_millis(100),
                Duration::from_millis(200),
                Duration::from_millis(400),
                Duration::from_millis(400),
                Duration::from_millis(400),
                Duration::from_millis(400),
            ]
        );
    }

    /// "Restarting forever" must never pass for "running": once the window's
    /// restarts are spent the worker stays down.
    #[test]
    fn a_fourth_death_inside_the_window_exhausts_a_budget_of_three() {
        let now = Instant::now();
        let mut budget = RestartBudget::new(supervision());

        for nth in 0..3 {
            restart(budget.record_death(now + Duration::from_millis(nth)));
        }

        assert_eq!(
            budget.record_death(now + Duration::from_secs(59)),
            RestartDecision::Exhausted { restarts: 3 }
        );
    }

    /// The budget is a window, not a lifetime total: a worker that dies once a
    /// day is restarted every day.
    #[test]
    fn a_death_past_the_window_restarts_with_a_fresh_budget() {
        let now = Instant::now();
        let mut budget = RestartBudget::new(supervision());

        for nth in 0..3 {
            restart(budget.record_death(now + Duration::from_millis(nth)));
        }

        // Far enough out that every earlier restart has aged out of the window.
        let later = now + Duration::from_secs(61);
        assert_eq!(
            restart(budget.record_death(later)),
            (Duration::from_millis(100), 1),
            "the first restart of a new window backs off from the start again"
        );
    }

    /// A budget of zero is how a consumer says "never restart this": the first
    /// death is terminal, and nothing waits for a backoff that will not be used.
    #[test]
    fn a_budget_of_zero_makes_the_first_death_terminal() {
        let mut budget = RestartBudget::new(supervision().max_restarts(0));

        assert_eq!(
            budget.record_death(Instant::now()),
            RestartDecision::Exhausted { restarts: 0 }
        );
    }

    /// A zero-length window is "no window", not "everything has already expired":
    /// the budget still bounds the restarts.
    #[test]
    fn a_window_of_zero_still_bounds_the_restarts() {
        let now = Instant::now();
        let mut budget = RestartBudget::new(supervision().restart_window(Duration::ZERO));

        for nth in 0..3 {
            restart(budget.record_death(now + Duration::from_millis(nth)));
        }

        assert_eq!(
            budget.record_death(now + Duration::from_secs(3_600)),
            RestartDecision::Exhausted { restarts: 3 },
            "no age makes a restart stop counting against a zero window"
        );
    }

    /// The bookkeeping is bounded by the budget, not by how long the process has
    /// been up or by how often the worker has died in it.
    #[test]
    fn the_recorded_deaths_never_outgrow_the_budget() {
        let now = Instant::now();
        let mut budget = RestartBudget::new(supervision());

        for nth in 0..1_000 {
            let _ = budget.record_death(now + Duration::from_millis(nth));
        }

        assert!(
            budget.spent.len() <= 3,
            "the window holds at most the budget, got {}",
            budget.spent.len()
        );
    }
}

#[cfg(test)]
mod supervisor_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::sync::watch;
    use tracing_test::traced_test;

    use super::{
        supervise, Escalation, EscalationReason, LivenessRegistry, RevokeLeadership, Stop,
        StoppedWorkers, SupervisedTask, WorkerSupervision,
    };
    use crate::Liveness;

    /// Backoffs short enough that a test waits on outcomes rather than on time.
    fn supervision() -> WorkerSupervision {
        WorkerSupervision::default()
            .max_restarts(2)
            .initial_backoff(Duration::from_millis(1))
            .max_backoff(Duration::from_millis(2))
    }

    /// An escalation hook that records rather than exits — the only kind a test
    /// can install, since the default one ends the test process.
    #[derive(Clone, Default)]
    struct Escalations(Arc<Mutex<Vec<Escalation>>>);

    impl Escalations {
        fn hook(&self) -> impl Fn(&Escalation) + Send + Sync + 'static {
            let recorded = Arc::clone(&self.0);
            move |escalation: &Escalation| recorded.lock().unwrap().push(escalation.clone())
        }

        fn recorded(&self) -> Vec<Escalation> {
            self.0.lock().unwrap().clone()
        }
    }

    fn a_policy_worker(stopped: &StoppedWorkers, escalations: &Escalations) -> SupervisedTask {
        a_policy_worker_reporting(stopped, escalations, &LivenessRegistry::default())
    }

    /// The same, with its liveness published where a test can read it.
    fn a_policy_worker_reporting(
        stopped: &StoppedWorkers,
        escalations: &Escalations,
        liveness: &LivenessRegistry,
    ) -> SupervisedTask {
        SupervisedTask {
            kind: "policy worker",
            policy: Some("supervised".to_string()),
            stopped: stopped.clone(),
            liveness: Some(liveness.register("supervised")),
            on_escalation: Arc::new(escalations.hook()),
        }
    }

    /// A task that stops because it was asked to is not a fault: it is not
    /// restarted, and nothing is reported.
    #[tokio::test]
    async fn a_task_that_shuts_down_is_not_restarted() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();
        let attempts = Arc::new(AtomicUsize::new(0));

        let spawned = Arc::clone(&attempts);
        supervise(
            a_policy_worker(&stopped, &escalations),
            supervision(),
            shutdown_rx,
            move || {
                spawned.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async { Stop::Shutdown })
            },
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert!(stopped.snapshot().is_empty());
        assert!(escalations.recorded().is_empty());
    }

    /// A task that keeps dying is restarted its budget's worth of times and then
    /// reported, rather than restarted forever or dropped in silence.
    ///
    /// The `warn` is asserted here because it is what an operator sees first: it
    /// has to name the policy and how many restarts the window has seen
    /// (funkode-io/replay#185).
    #[tokio::test]
    #[traced_test]
    async fn a_task_that_keeps_dying_is_restarted_then_reported() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();
        let attempts = Arc::new(AtomicUsize::new(0));

        let spawned = Arc::clone(&attempts);
        supervise(
            a_policy_worker(&stopped, &escalations),
            supervision(),
            shutdown_rx,
            move || {
                spawned.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async { panic!("died in the night") })
            },
        )
        .await;

        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "the first run plus two restarts"
        );
        let stopped = stopped.snapshot();
        assert_eq!(stopped.len(), 1);
        assert_eq!(stopped[0].policy, "supervised");
        assert_eq!(stopped[0].restarts, 2);

        assert_eq!(
            escalations.recorded(),
            vec![Escalation {
                policy: "supervised".to_string(),
                reason: EscalationReason::BudgetExhausted {
                    restarts: 2,
                    cause: "died in the night".to_string(),
                },
            }],
            "the hook fires once, naming the policy and why it is down"
        );

        logs_assert(|lines| {
            let restarts: Vec<_> = lines
                .iter()
                .filter(|line| line.contains("restarting after backoff"))
                .collect();
            if restarts.len() != 2 {
                return Err(format!("one line per restart, got {}", restarts.len()));
            }
            for (nth, line) in restarts.iter().enumerate() {
                for field in [
                    "WARN",
                    "policy=\"supervised\"",
                    &format!("restarts={}", nth + 1),
                ] {
                    if !line.contains(field) {
                        return Err(format!("the restart warning lacks {field}: {line}"));
                    }
                }
            }
            Ok(())
        });
    }

    /// A worker whose lock manager is gone cannot be helped by restarting it, so
    /// it is reported straight away instead of burning a budget first.
    #[tokio::test]
    async fn an_abandoned_task_is_reported_without_being_restarted() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();
        let liveness = LivenessRegistry::default();
        let attempts = Arc::new(AtomicUsize::new(0));

        let spawned = Arc::clone(&attempts);
        supervise(
            a_policy_worker_reporting(&stopped, &escalations, &liveness),
            supervision(),
            shutdown_rx,
            move || {
                spawned.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async { Stop::Abandoned })
            },
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(stopped.snapshot()[0].policy, "supervised");
        assert_eq!(
            liveness.snapshot()[0].liveness,
            Liveness::Stopped,
            "a worker nothing can elect again reads as stopped, not standing by"
        );
        assert_eq!(
            escalations.recorded(),
            vec![Escalation {
                policy: "supervised".to_string(),
                reason: EscalationReason::Abandoned,
            }],
            "a worker nothing can elect again is as absent as one that spent its budget"
        );
    }

    /// The two states supervision owns, in the order it produces them: a worker
    /// waiting out its backoff is restarting — down now, back shortly — and one
    /// whose budget then runs out is stopped.
    #[tokio::test]
    async fn a_worker_reports_restarting_inside_its_backoff_and_stopped_after_it() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();
        let liveness = LivenessRegistry::default();

        // One restart, and a backoff long enough to be observed rather than
        // raced past.
        let supervision = supervision()
            .max_restarts(1)
            .initial_backoff(Duration::from_millis(200))
            .max_backoff(Duration::from_millis(200));

        let supervising = tokio::spawn(supervise(
            a_policy_worker_reporting(&stopped, &escalations, &liveness),
            supervision,
            shutdown_rx,
            || tokio::spawn(async { panic!("died in the night") }),
        ));

        await_liveness(&liveness, Liveness::Restarting).await;
        supervising.await.expect("supervision must end cleanly");

        assert_eq!(liveness.snapshot()[0].liveness, Liveness::Stopped);
        assert_eq!(stopped.snapshot()[0].restarts, 1);
    }

    /// Wait for the supervised worker to publish `expected`, failing rather than
    /// hanging if it never does.
    async fn await_liveness(liveness: &LivenessRegistry, expected: Liveness) {
        let published = tokio::time::timeout(Duration::from_secs(5), async {
            while liveness.snapshot()[0].liveness != expected {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;

        assert!(
            published.is_ok(),
            "the worker never reported {expected}; it reported {}",
            liveness.snapshot()[0].liveness
        );
    }

    /// A hook that returns has declined to end the process. The library's own
    /// obligation is unchanged: the worker is recorded as stopped, so the policy
    /// is never silently absent.
    #[tokio::test]
    async fn a_hook_that_returns_leaves_the_worker_recorded_as_stopped() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();

        supervise(
            a_policy_worker(&stopped, &escalations),
            supervision().max_restarts(0),
            shutdown_rx,
            || tokio::spawn(async { panic!("died once") }),
        )
        .await;

        assert_eq!(escalations.recorded().len(), 1);
        assert_eq!(stopped.snapshot()[0].policy, "supervised");

        // A budget of zero makes the first death terminal, so no restart was ever
        // made and the reason must not read as though one had been.
        assert_eq!(
            escalations.recorded()[0].reason,
            EscalationReason::BudgetExhausted {
                restarts: 0,
                cause: "died once".to_string(),
            }
        );
    }

    /// `restarts` counts restarts made, not deaths suffered — the death being
    /// escalated is the one no restart was left for, and the text an operator
    /// reads must not turn the two into each other.
    #[test]
    fn the_reason_reads_as_restarts_spent_not_deaths_counted() {
        let spent = EscalationReason::BudgetExhausted {
            restarts: 2,
            cause: "died in the night".to_string(),
        }
        .to_string();
        assert!(
            spent.contains("restart budget spent (2 used in the window)"),
            "a worker restarted twice and dead a third time reads: {spent}"
        );

        let never_restarted = EscalationReason::BudgetExhausted {
            restarts: 0,
            cause: "died once".to_string(),
        }
        .to_string();
        assert!(
            !never_restarted.contains("0 times"),
            "a budget of zero must not report zero deaths: {never_restarted}"
        );
    }

    /// A defective hook is the consumer's problem and must not become the
    /// library's: the worker is recorded stopped before the hook runs, so a hook
    /// that panics costs the process nothing it was not already losing.
    #[tokio::test]
    async fn a_panicking_hook_does_not_take_the_report_with_it() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();

        supervise(
            SupervisedTask {
                kind: "policy worker",
                policy: Some("supervised".to_string()),
                stopped: stopped.clone(),
                liveness: None,
                on_escalation: Arc::new(|_| panic!("the consumer's hook is defective")),
            },
            supervision().max_restarts(0),
            shutdown_rx,
            || tokio::spawn(async { panic!("died once") }),
        )
        .await;

        assert_eq!(stopped.snapshot()[0].policy, "supervised");
    }

    /// A worker that stops while the daemon is shutting down has not failed at    /// anything: escalating there would exit a process that is already on its way
    /// out, and would do it on every clean shutdown.
    #[tokio::test]
    async fn a_stop_during_shutdown_escalates_nothing() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();

        let shutting_down = shutdown_tx.clone();
        supervise(
            a_policy_worker(&stopped, &escalations),
            supervision(),
            shutdown_rx,
            move || {
                // The daemon is shutting down; a worker racing the lock manager's
                // dropped leadership channel reads it as abandonment.
                let _ = shutting_down.send(true);
                tokio::spawn(async { Stop::Abandoned })
            },
        )
        .await;

        assert!(escalations.recorded().is_empty());
        assert!(
            stopped.snapshot().is_empty(),
            "a shutdown is not a worker the runner gave up on"
        );
    }

    /// A shared task names no policy, so its stop is left to the policies it
    /// abandons to report — `stopped_workers` stays a list of policies, and no
    /// escalation fires for plumbing that owns no policy.
    #[tokio::test]
    async fn a_shared_task_that_stops_reports_no_policy() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();

        supervise(
            SupervisedTask {
                kind: "lock manager",
                policy: None,
                stopped: stopped.clone(),
                liveness: None,
                on_escalation: Arc::new(escalations.hook()),
            },
            supervision(),
            shutdown_rx,
            || tokio::spawn(async { panic!("the lock manager died") }),
        )
        .await;

        assert!(stopped.snapshot().is_empty());
        assert!(escalations.recorded().is_empty());
    }

    /// Shutdown during a backoff ends supervision there and then: a daemon
    /// shutting down never waits out a restart it is not going to make.
    #[tokio::test]
    async fn shutdown_during_a_backoff_ends_supervision() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let stopped = StoppedWorkers::default();
        let escalations = Escalations::default();
        let attempts = Arc::new(AtomicUsize::new(0));

        let spawned = Arc::clone(&attempts);
        let supervisor = tokio::spawn(supervise(
            a_policy_worker(&stopped, &escalations),
            // A backoff no test would wait out on purpose.
            supervision().initial_backoff(Duration::from_secs(30)),
            shutdown_rx,
            move || {
                spawned.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async { panic!("died once") })
            },
        ));

        // Let the first death happen, then shut down mid-backoff.
        while attempts.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let _ = shutdown_tx.send(true);

        tokio::time::timeout(Duration::from_secs(5), supervisor)
            .await
            .expect("supervision must end with the shutdown, not with the backoff")
            .expect("the supervisor task must not panic");

        assert_eq!(attempts.load(Ordering::SeqCst), 1, "no restart was made");
        assert!(stopped.snapshot().is_empty());
    }

    /// A lock manager that dies while leading releases its advisory locks with
    /// its session, so a standby may take them at once. Leadership must therefore
    /// be revoked on the unwind, not when the next attempt starts a backoff
    /// later, or this process's workers would drain a policy it no longer leads.
    #[tokio::test]
    async fn leadership_is_revoked_as_a_dying_manager_unwinds() {
        let (leader_tx, leader_rx) = watch::channel(false);
        let leadership = Arc::new(vec![("led".to_string(), leader_tx)]);

        let manager = tokio::spawn({
            let leadership = Arc::clone(&leadership);
            async move {
                let _revoke_on_exit = RevokeLeadership(Arc::clone(&leadership));
                let _ = leadership[0].1.send(true);
                panic!("died while leading");
            }
        });

        assert!(manager.await.is_err(), "the manager must have panicked");
        assert!(
            !*leader_rx.borrow(),
            "leadership must be false the moment the manager's task is gone"
        );
    }
}

#[cfg(test)]
mod pinned_session_tests {
    use std::time::{Duration, Instant};

    use sqlx::postgres::PgPoolOptions;
    use testcontainers_modules::postgres;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;

    use super::PinnedSession;

    /// Try to take `key` on `session`, reporting whether it was free.
    async fn try_lock(session: &mut sqlx::PgConnection, key: i64) -> bool {
        sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
            .bind(key)
            .fetch_one(session)
            .await
            .expect("the lock attempt must reach the server")
    }

    /// How long the server is given to release the locks of a session that is on
    /// its way out: the close is sqlx's to schedule, so the release is awaited
    /// rather than assumed to have landed by the next statement.
    const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

    /// Postgres releases a session advisory lock when the *session* ends, and
    /// sqlx returns a dropped pool connection to the idle queue with its locks
    /// intact. The whole fix rests on `close_on_drop` ending the session
    /// instead; if that ever stops holding, it fails here rather than as a
    /// Policy nobody in the fleet can lead (funkode-io/replay#185).
    ///
    /// Deliberately not pinned to the suite's image tag: a session-scoped
    /// advisory lock has been released at session end on every PostgreSQL this
    /// crate supports, so the version is not what this test is about.
    #[tokio::test]
    async fn a_dropped_pinned_session_releases_its_advisory_locks_postgres_test() {
        let container = postgres::Postgres::default()
            .start()
            .await
            .expect("failed to start the postgres container");
        let host = container
            .get_host()
            .await
            .expect("failed to read the container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("failed to read the container port");
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("failed to create the postgres pool");

        // The observer is its own session, never the pool's: a pooled
        // connection handed back after the drop may be the very session that
        // took the lock, and a session can always re-take a lock it holds.
        let mut observer = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .expect("failed to connect the observing session");
        let key: i64 = 0x5eed;

        {
            let mut pinned = PinnedSession::pin(
                pool.acquire()
                    .await
                    .expect("failed to acquire the connection"),
            );
            sqlx::query("SELECT pg_advisory_lock($1)")
                .bind(key)
                .execute(&mut *pinned)
                .await
                .expect("the pinned session must take the lock");

            assert!(
                !try_lock(&mut observer, key).await,
                "nobody else can take a lock the pinned session holds"
            );
        }

        let deadline = Instant::now() + RELEASE_TIMEOUT;
        loop {
            if try_lock(&mut observer, key).await {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "a dropped PinnedSession must end its session and release its \
                 locks; after {RELEASE_TIMEOUT:?} the lock was still held by a \
                 connection nobody is using"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// What a Policy's places are, before a worker is anywhere near them
/// (funkode-io/replay#195).
///
/// These drive the progress machinery against a real database rather than through a
/// daemon: bootstrapping and checkpointing are statements a test can reason about
/// directly, and one that has to catch a running worker between them is a test that fails
/// on a busy machine.
#[cfg(test)]
mod progress_tests {
    use std::collections::HashMap;

    use sqlx::postgres::PgPoolOptions;
    use sqlx::PgPool;
    use testcontainers_modules::postgres;
    use testcontainers_modules::testcontainers::{runners::AsyncRunner, ContainerAsync, ImageExt};

    use crate::infrastructure::stream_deletion as deletion;
    use crate::policy_frontier::rotation_after;

    use super::{
        bootstrap, checkpoint_places, late_tail_page, lookup_late_writes, places_of,
        reconciliation_page, sweep_for_streams, write_reconciled, Discovered, LateWriteState,
        Place, PolicyProgress, Reached, StartAt, Sweep, Tail, TrackedStreams, RECONCILIATION_PAGE,
        RECONCILIATION_PAGE_OF_TYPES, UNSEEN_TRANSACTION_CAP,
    };

    pub(super) async fn streams_behind(
        pool: &PgPool,
        name: &str,
        tracked: &TrackedStreams,
        after: &str,
        limit: u32,
    ) -> Result<Vec<String>, replay::Error> {
        Ok(
            reconciliation_page(pool, name, tracked, after, limit, limit, false)
                .await?
                .behind,
        )
    }

    /// Move the rotation the way a poll that compared `page` and read `read` of it would,
    /// without a poll: these tests are about what the next `streams_behind` returns from
    /// where the rotation lands.
    fn rotate(progress: &mut PolicyProgress, page: &[String], read: usize, limit: u32) {
        if let Some(through) = rotation_after(page, read, limit) {
            progress.reconciled_through = through;
        }
    }

    const POLICY: &str = "progress_under_test";

    // The server the suite is verified against. Shared with
    // `tests/common/postgres_image.rs`, which this module cannot import, rather than
    // copied: the copy drifted two majors behind the floor (funkode-io/replay#226).
    include!("infrastructure/postgres_tag.rs");

    pub(super) async fn start_postgres() -> (PgPool, ContainerAsync<postgres::Postgres>) {
        let container = postgres::Postgres::default()
            .with_tag(POSTGRES_TAG)
            .start()
            .await
            .expect("failed to start the postgres container");
        let host = container
            .get_host()
            .await
            .expect("failed to read the container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("failed to read the container port");
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(&format!(
                "postgres://postgres:postgres@{host}:{port}/postgres"
            ))
            .await
            .expect("failed to create the postgres pool");

        // A migration that fails here says which database it was talking to and
        // what both sides held. The failure this is for: a branch adding a
        // migration while another branch adds one under the same number, which
        // only the merge sees — the set embeds both, the second insert takes a
        // 23505 on `_sqlx_migrations`, and "migrations must succeed" alone sends
        // the reader looking for a broken migration rather than a collision.
        if let Err(error) = sqlx::migrate!("./tests/migrations").run(&pool).await {
            // `string_agg` rather than a `fetch_all`: `tests/bounded_queries.rs`
            // reviews every `fetch_all` call site in this file, and a diagnostic
            // is not worth an entry in that review.
            let applied: Option<String> = sqlx::query_scalar(
                "SELECT string_agg(version::text, ', ' ORDER BY version) FROM _sqlx_migrations",
            )
            .fetch_one(&pool)
            .await
            .unwrap_or_default();
            let database: String = sqlx::query_scalar("SELECT current_database()")
                .fetch_one(&pool)
                .await
                .unwrap_or_else(|_| "?".to_string());
            let embedded: Vec<String> = sqlx::migrate!("./tests/migrations")
                .iter()
                .map(|migration| format!("{}:{}", migration.version, migration.description))
                .collect();
            panic!(
                "migrations must succeed: {error}\n  port: {port}\n  database: {database}\n  \
                 applied: {}\n  embedded: {embedded:?}",
                applied.unwrap_or_else(|| "none".to_string())
            );
        }

        (pool, container)
    }

    /// Append `count` events to `stream` through the store's own writer. No runner is
    /// involved: these tests are about what a Policy makes of the log, not how it got
    /// there.
    async fn append_events(pool: &PgPool, stream: &str, count: usize) {
        for _ in 0..count {
            sqlx::query(
                "SELECT append_event(gen_random_uuid(), '{}'::jsonb, '{}'::jsonb, \
                 'Appended', $1, 'Probe', NULL)",
            )
            .bind(stream)
            .execute(pool)
            .await
            .expect("appending must succeed");
        }
    }

    #[tokio::test]
    async fn the_sweep_rows_and_transaction_snapshot_share_one_statement_snapshot_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut held = pool.begin().await.expect("starting the held writer");
        let held_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Held', \
                 'urn:probe:held', 'Probe', NULL, FALSE)",
        )
        .bind(held_id)
        .fetch_one(&mut *held)
        .await
        .expect("the held event must be written");
        let held_position: i64 =
            sqlx::query_scalar("SELECT global_position FROM events WHERE id = $1")
                .bind(held_id)
                .fetch_one(&mut *held)
                .await
                .expect("the held event must have its position");
        let held_txid: u64 =
            sqlx::query_scalar::<_, String>("SELECT commit_txid::text FROM events WHERE id = $1")
                .bind(held_id)
                .fetch_one(&mut *held)
                .await
                .expect("the held event must have its transaction id")
                .parse()
                .expect("a transaction id is an unsigned 64-bit value");

        let overtaking_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Overtaking', \
                 'urn:probe:overtaking', 'Probe', NULL, FALSE)",
        )
        .bind(overtaking_id)
        .fetch_one(&pool)
        .await
        .expect("the overtaking event must commit");
        let overtaking_position: i64 =
            sqlx::query_scalar("SELECT global_position FROM events WHERE id = $1")
                .bind(overtaking_id)
                .fetch_one(&pool)
                .await
                .expect("the overtaking event must have its position");

        let sweep = sweep_for_streams(&pool, 0, 10)
            .await
            .expect("the sweep must return its snapshot");

        assert!(sweep.in_progress.contains(&held_txid));
        assert!(held_position < overtaking_position);
        assert!(sweep.discovered.swept_through >= overtaking_position);
        assert!(
            !sweep
                .discovered
                .streams
                .contains(&"urn:probe:held".to_string()),
            "the row is invisible in the same snapshot that reports its writer in progress"
        );
        assert!(sweep
            .discovered
            .streams
            .contains(&"urn:probe:overtaking".to_string()));

        held.rollback().await.expect("aborting the held writer");
    }

    #[tokio::test]
    async fn an_open_transaction_is_retained_and_looked_up_after_it_ends_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut held = pool.begin().await.expect("starting the held writer");
        let event_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Held', \
                 'urn:probe:held-many-polls', 'Probe', NULL, FALSE)",
        )
        .bind(event_id)
        .fetch_one(&mut *held)
        .await
        .expect("the held event must be written");
        let txid: u64 =
            sqlx::query_scalar::<_, String>("SELECT commit_txid::text FROM events WHERE id = $1")
                .bind(event_id)
                .fetch_one(&mut *held)
                .await
                .expect("the held event must have a transaction id")
                .parse()
                .expect("a transaction id is an unsigned 64-bit value");
        let position: i64 = sqlx::query_scalar("SELECT global_position FROM events WHERE id = $1")
            .bind(event_id)
            .fetch_one(&mut *held)
            .await
            .expect("the held event must have a position");
        append_events(&pool, "urn:probe:advance-xmax", 1).await;
        let mut state = LateWriteState::default();

        for _ in 0..4 {
            let sweep = sweep_for_streams(&pool, position, 10)
                .await
                .expect("a poll must read the held transaction snapshot");
            assert!(
                sweep.in_progress.contains(&txid),
                "transaction {txid} is absent from {:?} at xmax {}",
                sweep.in_progress,
                sweep.xmax
            );
            let late = lookup_late_writes(&pool, &state, &sweep, position, 10)
                .await
                .expect("an open transaction must not be looked up");
            assert!(late.streams.is_empty());
            assert_eq!(late.state.unseen.len(), 1);
            assert!(late.state.unseen.contains(&txid));
            state = late.state;
        }

        held.commit().await.expect("committing the held writer");
        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("the next poll must read the ended transaction");
        let late = lookup_late_writes(&pool, &state, &sweep, position, 10)
            .await
            .expect("the ended transaction must be read");
        assert_eq!(late.streams, vec!["urn:probe:held-many-polls"]);
        assert!(!late.state.unseen.contains(&txid));
        assert!(!late.state.pending.contains_key(&txid));

        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("a following poll must continue normally");
        let after = lookup_late_writes(&pool, &late.state, &sweep, position, 10)
            .await
            .expect("the completed transaction must be forgotten");
        assert!(after.streams.is_empty());
        assert!(after.state.unseen.is_empty());
    }

    #[tokio::test]
    async fn the_tail_finds_an_id_at_the_previous_xmax_below_the_sweep_position_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let event_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Tail', \
                 'urn:probe:tail', 'Probe', NULL, FALSE)",
        )
        .bind(event_id)
        .fetch_one(&pool)
        .await
        .expect("the event must commit");
        let txid: u64 =
            sqlx::query_scalar::<_, String>("SELECT commit_txid::text FROM events WHERE id = $1")
                .bind(event_id)
                .fetch_one(&pool)
                .await
                .expect("the event must have a transaction id")
                .parse()
                .expect("a transaction id is an unsigned 64-bit value");
        let position: i64 = sqlx::query_scalar("SELECT global_position FROM events WHERE id = $1")
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .expect("the event must have a position");

        let page = late_tail_page(
            &pool,
            &Tail {
                xmax: txid,
                seen_xmax: txid,
                swept_through: position,
                after: None,
            },
            &Sweep {
                full: false,
                discovered: Discovered {
                    streams: Vec::new(),
                    swept_through: position,
                },
                xmax: txid + 1,
                in_progress: Vec::new(),
            },
            10,
        )
        .await
        .expect("the tail query must succeed");

        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0].stream_id, "urn:probe:tail");
        assert_eq!(page.rows[0].position, position);
    }

    #[tokio::test]
    async fn invalid_late_write_state_is_cleared_and_requests_a_full_comparison_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut prior = LateWriteState::default();
        prior.unseen.insert(8);
        prior.tail = Some(Tail {
            xmax: 10,
            seen_xmax: 10,
            swept_through: 50,
            after: Some((9, 45)),
        });
        let reset = lookup_late_writes(
            &pool,
            &prior,
            &Sweep {
                full: false,
                discovered: Discovered {
                    streams: Vec::new(),
                    swept_through: 60,
                },
                xmax: 9,
                in_progress: Vec::new(),
            },
            60,
            10,
        )
        .await
        .expect("a backward counter should not query the old range");

        assert!(reset.force_comparison);
        assert!(reset.state.unseen.is_empty());
        assert_eq!(reset.state.tail.as_ref().map(|tail| tail.xmax), Some(9));

        let overflow = lookup_late_writes(
            &pool,
            &LateWriteState::default(),
            &Sweep {
                full: false,
                discovered: Discovered {
                    streams: Vec::new(),
                    swept_through: 0,
                },
                xmax: 20,
                in_progress: (0..=UNSEEN_TRANSACTION_CAP as u64).collect(),
            },
            0,
            10,
        )
        .await
        .expect("an over-cap snapshot should not query transaction rows");

        assert!(overflow.force_comparison);
        assert!(overflow.state.unseen.is_empty());
        assert!(overflow.state.tail.is_none());
        assert!(overflow.state.needs_reconciliation);
    }

    /// A counter reset during an unfinished walk is caught against the newest `xmax` the
    /// walk has seen, not its lower bound: a walk from 10 that has seen 100, then a sweep at
    /// 90, clears the state and asks for the comparison.
    #[tokio::test]
    async fn a_counter_reset_during_an_unfinished_walk_requests_a_comparison_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let prior = LateWriteState {
            tail: Some(Tail {
                xmax: 10,
                seen_xmax: 100,
                swept_through: 50,
                after: Some((95, 45)),
            }),
            ..LateWriteState::default()
        };

        let reset = lookup_late_writes(
            &pool,
            &prior,
            &Sweep {
                full: false,
                discovered: Discovered {
                    streams: Vec::new(),
                    swept_through: 60,
                },
                xmax: 90,
                in_progress: Vec::new(),
            },
            60,
            10,
        )
        .await
        .expect("a reset should not query the old range");

        assert!(reset.force_comparison);
        assert_eq!(reset.state.tail.as_ref().map(|tail| tail.xmax), Some(90));
        assert!(reset
            .state
            .tail
            .as_ref()
            .is_some_and(|tail| tail.after.is_none()));
    }

    /// Write one event from `writer`, leaving its transaction as the caller holds it, and
    /// return its commit stamp and position.
    async fn write_in(writer: &mut sqlx::PgConnection, stream: &str) -> (u64, i64) {
        let event_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Probe', $2, 'Probe', \
             NULL, FALSE)",
        )
        .bind(event_id)
        .bind(stream)
        .fetch_one(&mut *writer)
        .await
        .expect("the event must be written");
        let (txid, position): (String, i64) =
            sqlx::query_as("SELECT commit_txid::text, global_position FROM events WHERE id = $1")
                .bind(event_id)
                .fetch_one(&mut *writer)
                .await
                .expect("the event must have its stamp and position");
        (
            txid.parse()
                .expect("a transaction id is an unsigned 64-bit value"),
            position,
        )
    }

    /// Several ended transactions in one poll share the one batch: their pages together
    /// never read more rows than it allows.
    #[tokio::test]
    async fn ended_transactions_share_one_batch_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut first = pool.begin().await.expect("starting the first writer");
        let mut second = pool.begin().await.expect("starting the second writer");
        let mut position = i64::MAX;
        for n in 0..3 {
            let (_, at) = write_in(&mut first, &format!("urn:probe:first-{n}")).await;
            position = position.min(at);
            let (_, at) = write_in(&mut second, &format!("urn:probe:second-{n}")).await;
            position = position.min(at);
        }
        append_events(&pool, "urn:probe:advance-xmax", 1).await;
        let sweep = sweep_for_streams(&pool, position - 1, 10)
            .await
            .expect("the sweep must read its snapshot");
        let open = lookup_late_writes(&pool, &LateWriteState::default(), &sweep, position, 4)
            .await
            .expect("both transactions are remembered");
        first.commit().await.expect("committing the first writer");
        second.commit().await.expect("committing the second writer");

        let sweep = sweep_for_streams(&pool, sweep.discovered.swept_through, 10)
            .await
            .expect("the next sweep must read its snapshot");
        let late = lookup_late_writes(&pool, &open.state, &sweep, position, 4)
            .await
            .expect("the ended transactions are looked up");

        assert_eq!(
            late.streams.len(),
            4,
            "six rows owed, a batch of four read: {:?}",
            late.streams
        );
    }

    /// The sweep's rows and its snapshot come from one statement, under writers committing
    /// throughout. Each sweep's rows must be exactly the writes its own snapshot calls
    /// ended. Were they two statements, a commit landing between them would show a row
    /// the snapshot calls in progress, or hide one it calls ended.
    #[tokio::test]
    async fn under_concurrent_commits_every_sweep_matches_its_own_snapshot_postgres_test() {
        const WRITERS: usize = 3;
        const WRITES: usize = 60;
        let (pool, _container) = start_postgres().await;
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    for n in 0..WRITES {
                        let mut tx = pool.begin().await.expect("starting a writer");
                        write_in(&mut tx, &format!("urn:probe:stress-{writer}-{n}")).await;
                        tokio::task::yield_now().await;
                        tx.commit().await.expect("committing a writer");
                    }
                })
            })
            .collect();

        let mut sweeps = 0;
        while writers.iter().any(|writer| !writer.is_finished()) {
            let sweep = sweep_for_streams(&pool, 0, 10_000)
                .await
                .expect("a sweep must read its snapshot");
            let in_progress: Vec<String> = sweep.in_progress.iter().map(u64::to_string).collect();
            // Every committed stress write, checked against this sweep's snapshot: ended
            // (below xmax, not in progress) exactly when the sweep returned its stream.
            let mismatched: Option<String> = sqlx::query_scalar(
                "SELECT string_agg(stream_id || '@' || commit_txid::text, ', ') FROM events \
                  WHERE stream_id LIKE 'urn:probe:stress-%' \
                    AND (commit_txid < $1::xid8 AND commit_txid::text <> ALL($2::text[])) \
                        <> (stream_id = ANY($3::text[]))",
            )
            .bind(sweep.xmax.to_string())
            .bind(&in_progress)
            .bind(&sweep.discovered.streams)
            .fetch_one(&pool)
            .await
            .expect("checking the sweep against its snapshot");
            assert_eq!(
                mismatched, None,
                "sweep {sweeps} disagrees with its own snapshot (xmax {}, in progress {:?})",
                sweep.xmax, sweep.in_progress
            );
            sweeps += 1;
        }
        for writer in writers {
            writer.await.expect("a writer finished");
        }

        assert!(
            sweeps > 10,
            "the sweeps ran while writers committed: {sweeps}"
        );
    }

    /// The tail and the ended transactions take turns leading the batch: a tail that
    /// traffic keeps full, with a batch of one, still leaves an ended transaction its turn.
    #[tokio::test]
    async fn a_full_tail_does_not_starve_an_ended_transaction_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut first = None;
        let mut through = 0;
        for n in 0..5 {
            let mut tx = pool.begin().await.expect("starting a traffic writer");
            let (txid, position) = write_in(&mut tx, &format!("urn:probe:traffic-{n}")).await;
            tx.commit().await.expect("committing a traffic writer");
            first.get_or_insert(txid);
            through = position;
        }
        let mut ended = pool.begin().await.expect("starting the ended writer");
        let (ended_txid, ended_position) = write_in(&mut ended, "urn:probe:ended").await;
        ended.commit().await.expect("committing the ended writer");

        let mut state = LateWriteState {
            tail: Some(Tail {
                xmax: first.expect("traffic was written"),
                seen_xmax: first.expect("traffic was written"),
                swept_through: through,
                after: None,
            }),
            pending: [(ended_txid, None)].into(),
            ..LateWriteState::default()
        };
        let mut found = Vec::new();
        for _ in 0..2 {
            let sweep = sweep_for_streams(&pool, ended_position, 10)
                .await
                .expect("a sweep");
            let late = lookup_late_writes(&pool, &state, &sweep, ended_position, 1)
                .await
                .expect("a lookup");
            found.extend(late.streams);
            state = late.state;
        }

        assert!(
            found.contains(&"urn:probe:ended".to_string()),
            "the ended transaction had its turn within two polls: {found:?}"
        );
    }

    /// ADR-0030's invariant: a transaction holding a position from `write_event` already
    /// has its id, so a concurrent snapshot reports it in progress (`xip`) or at or above
    /// its `xmax` — never as ended.
    #[tokio::test]
    async fn a_writer_holding_a_position_already_has_its_id_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut held = pool.begin().await.expect("starting the held writer");
        let before: Option<String> =
            sqlx::query_scalar("SELECT pg_current_xact_id_if_assigned()::text")
                .fetch_one(&mut *held)
                .await
                .expect("reading the writer's id");
        assert_eq!(before, None, "the writer has no id until it writes");

        let (stamp, _) = write_in(&mut held, "urn:probe:invariant").await;
        let assigned: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
            .fetch_one(&mut *held)
            .await
            .expect("reading the writer's id");
        assert_eq!(
            assigned.parse::<u64>().expect("a transaction id"),
            stamp,
            "the stamp is the writer's own top-level id"
        );

        let sweep = sweep_for_streams(&pool, 0, 10)
            .await
            .expect("a concurrent sweep must read its snapshot");
        assert!(
            sweep.in_progress.contains(&stamp) || stamp >= sweep.xmax,
            "a writer holding a position is invisible to the snapshot: {stamp} is neither \
             in {:?} nor at or above xmax {}",
            sweep.in_progress,
            sweep.xmax
        );

        held.rollback().await.expect("aborting the held writer");
    }

    /// The tail case, staged with real writers. The older transaction takes its id first
    /// and writes last: the sweep sees its row, while the younger writer — whose id is
    /// above every one that has ended — is at or above the snapshot's `xmax`, so not in
    /// its `xip`, and holds a position below the sweep. Only the tail finds it.
    #[tokio::test]
    async fn a_writer_above_the_sweeps_xmax_below_its_position_is_found_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut older = pool.begin().await.expect("starting the older writer");
        sqlx::query("SELECT pg_current_xact_id()")
            .execute(&mut *older)
            .await
            .expect("the older writer takes its id first");
        let mut younger = pool.begin().await.expect("starting the younger writer");
        let (younger_txid, younger_position) = write_in(&mut younger, "urn:probe:above").await;
        let (_, older_position) = write_in(&mut older, "urn:probe:below").await;
        older.commit().await.expect("committing the older writer");

        let sweep = sweep_for_streams(&pool, 0, 10)
            .await
            .expect("the sweep must read its snapshot");
        assert!(
            younger_txid >= sweep.xmax && !sweep.in_progress.contains(&younger_txid),
            "the younger writer {younger_txid} sits at or above xmax {}, outside {:?}",
            sweep.xmax,
            sweep.in_progress
        );
        assert!(younger_position < older_position);
        assert!(sweep.discovered.swept_through >= older_position);
        let first = lookup_late_writes(
            &pool,
            &LateWriteState::default(),
            &sweep,
            sweep.discovered.swept_through,
            10,
        )
        .await
        .expect("the first lookup only sets the tail");
        assert!(first.streams.is_empty());

        younger
            .commit()
            .await
            .expect("committing the younger writer");
        let next = sweep_for_streams(&pool, sweep.discovered.swept_through, 10)
            .await
            .expect("the next sweep must read its snapshot");
        assert!(
            !next
                .discovered
                .streams
                .contains(&"urn:probe:above".to_string()),
            "the sweep has passed the younger writer's position"
        );
        let late = lookup_late_writes(
            &pool,
            &first.state,
            &next,
            next.discovered.swept_through,
            10,
        )
        .await
        .expect("the tail lookup must succeed");

        assert_eq!(late.streams, vec!["urn:probe:above"]);
    }

    /// A tail page that does not finish keeps its cursor, and the walk it resumes also
    /// covers the ids assigned since: a writer above the *next* sweep's `xmax`, at a
    /// position that sweep passed, is found once the walk completes.
    #[tokio::test]
    async fn an_unfinished_tail_still_covers_the_ids_assigned_since_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut older = pool.begin().await.expect("starting the first older writer");
        sqlx::query("SELECT pg_current_xact_id()")
            .execute(&mut *older)
            .await
            .expect("the older writer takes its id first");
        let mut younger = pool
            .begin()
            .await
            .expect("starting the first younger writer");
        write_in(&mut younger, "urn:probe:first-a").await;
        write_in(&mut younger, "urn:probe:first-b").await;
        write_in(&mut older, "urn:probe:first-older").await;
        older
            .commit()
            .await
            .expect("committing the first older writer");
        let first_sweep = sweep_for_streams(&pool, 0, 10)
            .await
            .expect("the first sweep");
        let first = lookup_late_writes(
            &pool,
            &LateWriteState::default(),
            &first_sweep,
            first_sweep.discovered.swept_through,
            1,
        )
        .await
        .expect("the first lookup sets the tail");
        younger
            .commit()
            .await
            .expect("committing the first younger writer");

        // A second staging, so the second sweep has a writer above *its* xmax.
        let mut older = pool
            .begin()
            .await
            .expect("starting the second older writer");
        sqlx::query("SELECT pg_current_xact_id()")
            .execute(&mut *older)
            .await
            .expect("the older writer takes its id first");
        let mut younger = pool
            .begin()
            .await
            .expect("starting the second younger writer");
        let (second_txid, _) = write_in(&mut younger, "urn:probe:second").await;
        write_in(&mut older, "urn:probe:second-older").await;
        older
            .commit()
            .await
            .expect("committing the second older writer");
        let second_sweep = sweep_for_streams(&pool, first_sweep.discovered.swept_through, 10)
            .await
            .expect("the second sweep");
        assert!(second_txid >= second_sweep.xmax);
        // A batch of one: the tail holds two rows, so this page does not finish.
        let second = lookup_late_writes(
            &pool,
            &first.state,
            &second_sweep,
            second_sweep.discovered.swept_through,
            1,
        )
        .await
        .expect("the second lookup reads one tail row");
        assert_eq!(second.streams.len(), 1);
        younger
            .commit()
            .await
            .expect("committing the second younger writer");

        let mut state = second.state;
        let mut found = Vec::new();
        let mut from = second_sweep.discovered.swept_through;
        for _ in 0..4 {
            let sweep = sweep_for_streams(&pool, from, 10)
                .await
                .expect("a later sweep");
            from = sweep.discovered.swept_through;
            let late = lookup_late_writes(&pool, &state, &sweep, from, 1)
                .await
                .expect("a later lookup");
            found.extend(late.streams);
            state = late.state;
        }

        assert!(
            found.contains(&"urn:probe:second".to_string()),
            "the writer above the second sweep's xmax is found: {found:?}"
        );
    }

    /// An aborted transaction leaves Unseen once it ends, and nominates nothing: it left
    /// no rows to look up.
    #[tokio::test]
    async fn an_aborted_transaction_leaves_unseen_and_nominates_nothing_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut held = pool.begin().await.expect("starting the held writer");
        let (txid, position) = write_in(&mut held, "urn:probe:aborted").await;
        append_events(&pool, "urn:probe:advance-xmax", 1).await;

        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("the sweep must read its snapshot");
        let open = lookup_late_writes(&pool, &LateWriteState::default(), &sweep, position, 10)
            .await
            .expect("an open transaction is only remembered");
        assert!(open.state.unseen.contains(&txid));

        held.rollback().await.expect("aborting the held writer");
        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("the next sweep must read its snapshot");
        let ended = lookup_late_writes(&pool, &open.state, &sweep, position, 10)
            .await
            .expect("the ended transaction is looked up");

        assert!(ended.streams.is_empty(), "{:?}", ended.streams);
        assert!(!ended.state.unseen.contains(&txid));
        assert!(!ended.state.pending.contains_key(&txid));
    }

    /// A transaction open in another database on the same server shows in every snapshot
    /// — the counter is the server's — so it is held in Unseen. It nominates nothing, and a
    /// late write that ends meanwhile is found on the next poll regardless.
    #[tokio::test]
    async fn an_open_transaction_in_another_database_neither_nominates_nor_delays_postgres_test() {
        let (pool, container) = start_postgres().await;
        sqlx::query("CREATE DATABASE elsewhere")
            .execute(&pool)
            .await
            .expect("creating the other database");
        let host = container.get_host().await.expect("the container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("the container port");
        let elsewhere = PgPoolOptions::new()
            .max_connections(1)
            .connect(&format!(
                "postgres://postgres:postgres@{host}:{port}/elsewhere"
            ))
            .await
            .expect("connecting to the other database");
        let mut foreign = elsewhere
            .begin()
            .await
            .expect("starting the foreign transaction");
        let foreign_txid: u64 =
            sqlx::query_scalar::<_, String>("SELECT pg_current_xact_id()::text")
                .fetch_one(&mut *foreign)
                .await
                .expect("the foreign transaction takes an id")
                .parse()
                .expect("a transaction id");

        let mut held = pool.begin().await.expect("starting the held writer");
        let (_, position) = write_in(&mut held, "urn:probe:ended").await;
        append_events(&pool, "urn:probe:advance-xmax", 1).await;
        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("the sweep must read its snapshot");
        assert!(
            sweep.in_progress.contains(&foreign_txid),
            "the other database's transaction is in this database's snapshot"
        );
        let open = lookup_late_writes(&pool, &LateWriteState::default(), &sweep, position, 10)
            .await
            .expect("both transactions are remembered");

        held.commit().await.expect("committing the held writer");
        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("the next sweep must read its snapshot");
        let late = lookup_late_writes(&pool, &open.state, &sweep, position, 10)
            .await
            .expect("the ended transaction is looked up");

        assert_eq!(late.streams, vec!["urn:probe:ended"]);
        assert!(late.state.unseen.contains(&foreign_txid));
        assert!(!late.force_comparison);

        foreign
            .rollback()
            .await
            .expect("ending the foreign transaction");
    }

    /// What a poll reads before it delivers anything, and what its checkpoints are
    /// compared against.
    async fn observe(pool: &PgPool, streams: &[&str]) -> HashMap<String, Place> {
        let streams: Vec<String> = streams.iter().map(|s| (*s).to_string()).collect();
        places_of(pool, POLICY, &streams)
            .await
            .expect("reading the places must succeed")
    }

    /// The places, as a test asserts them: where each stream has got to, without the row
    /// version that only a checkpoint has any use for.
    async fn places(pool: &PgPool, streams: &[&str]) -> HashMap<String, i64> {
        observe(pool, streams)
            .await
            .into_iter()
            .map(|(stream, place)| (stream, place.seq))
            .collect()
    }

    /// A Policy that starts at the beginning owes every stream everything: it writes no
    /// places, because a stream with no place is at the beginning of itself.
    #[tokio::test]
    async fn a_policy_starting_at_the_beginning_is_owed_every_stream_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 2).await;
        append_events(&pool, "urn:probe:b", 1).await;

        let progress =
            PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
                .await
                .expect("loading must succeed");

        assert_eq!(progress.swept_through, 0, "it has searched nothing yet");
        assert_eq!(
            places(&pool, &["urn:probe:a", "urn:probe:b"]).await,
            HashMap::new(),
            "no place is stored, and no place means the start of the stream"
        );
        assert_eq!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:a".to_string(), "urn:probe:b".to_string()],
            "so both streams are behind"
        );
    }

    /// A Policy that starts now is owed nothing: every stream is recorded at its head, so
    /// the frontier finds nothing behind.
    #[tokio::test]
    async fn a_policy_starting_now_is_owed_nothing_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;

        let progress = PolicyProgress::load(&pool, POLICY, StartAt::Now, TrackedStreams::Every)
            .await
            .expect("loading must succeed");

        assert_eq!(
            progress.swept_through, 3,
            "its search starts at the head of the log"
        );
        assert_eq!(
            places(&pool, &["urn:probe:a"]).await,
            HashMap::from([("urn:probe:a".to_string(), 3)]),
            "and the stream is recorded where it already is"
        );
        assert!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap()
                .is_empty(),
            "nothing written before it started is owed to it"
        );
    }

    /// A stream created after a `Now` Policy started has no place, and a missing place is
    /// the beginning of the stream — which is where that Policy should start in it.
    #[tokio::test]
    async fn a_stream_born_after_a_now_policy_started_is_delivered_whole_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:before", 1).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Now, TrackedStreams::Every)
            .await
            .expect("loading must succeed");

        append_events(&pool, "urn:probe:after", 2).await;

        assert_eq!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:after".to_string()],
            "the new stream is behind; the one that predates the Policy is not"
        );
    }

    /// Checkpoint one stream, the way a poll that has just read it would: against what is
    /// stored right now.
    async fn checkpoint(pool: &PgPool, stream: &str, to: i64) -> HashMap<String, i64> {
        let observed = observe(pool, &[stream]).await;
        checkpoint_from(pool, &observed, stream, to).await
    }

    /// Checkpoint one stream against a view the caller took earlier — a poll that has been
    /// mid-batch for a while, which is where every contested write happens.
    async fn checkpoint_from(
        pool: &PgPool,
        observed: &HashMap<String, Place>,
        stream: &str,
        to: i64,
    ) -> HashMap<String, i64> {
        let reached = reached_at(pool, stream, to).await;
        checkpoint_places(pool, POLICY, &[reached], observed)
            .await
            .expect("checkpointing must succeed")
    }

    /// The place `to` in `stream`, as a poll that has just read the event there carries it.
    async fn reached_at(pool: &PgPool, stream: &str, to: i64) -> Reached {
        let global_position: i64 = sqlx::query_scalar(
            "SELECT global_position FROM events WHERE stream_id = $1 AND stream_seq = $2",
        )
        .bind(stream)
        .bind(to)
        .fetch_one(pool)
        .await
        .expect("a poll only reaches a place an event holds");
        Reached {
            stream_id: stream.to_string(),
            seq: to,
            global_position,
        }
    }

    /// A rotation that has reached the end wraps even on a poll that finds nothing.
    ///
    /// The cursor past the last stream id is the state every pass ends in, and the page
    /// it reads there is empty — which means no candidates, which means the poll returns
    /// before it does anything. Recording the reconciliation only on the path that reads
    /// a stream leaves the cursor there for ever, and a behind stream sorting before it
    /// is never compared again (funkode-io/replay#231 review).
    #[tokio::test]
    async fn a_pass_that_ends_on_an_empty_poll_still_wraps_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 1).await;
        let mut progress =
            PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
                .await
                .expect("loading must succeed");

        // Where a finished pass leaves it, with the stream it is owed sorting before it.
        progress.reconciled_through = "urn:probe:z".to_string();
        write_reconciled(&pool, POLICY, &progress.reconciled_through)
            .await
            .expect("writing the rotation must succeed");

        assert!(
            streams_behind(
                &pool,
                POLICY,
                &TrackedStreams::Every,
                &progress.reconciled_through,
                10
            )
            .await
            .unwrap()
            .is_empty(),
            "nothing sorts after the end, which is the state this is about"
        );

        rotate(&mut progress, &[], 0, 10);

        assert_eq!(
            progress.reconciled_through, "",
            "an empty page ends the pass, whatever the poll went on to do"
        );
        assert_eq!(
            streams_behind(
                &pool,
                POLICY,
                &TrackedStreams::Every,
                &progress.reconciled_through,
                10
            )
            .await
            .unwrap(),
            vec!["urn:probe:a".to_string()],
            "and the next pass finds the stream that was behind the cursor"
        );
    }

    /// The reconciliation rotates, so a stream sorting after a batch that never catches
    /// up is still examined.
    ///
    /// Restarting at the lowest id every cadence is what made this a hole rather than a
    /// delay: `limit` permanently-behind streams below it would return the same ids for
    /// ever, and a quiet stream — one whose only write the sweep passed, so no future
    /// event will nominate it — would never be compared again
    /// (funkode-io/replay#231 review).
    #[tokio::test]
    async fn the_reconciliation_rotates_past_streams_that_stay_behind_postgres_test() {
        let (pool, _container) = start_postgres().await;
        for stream in ["urn:probe:a1", "urn:probe:a2", "urn:probe:z"] {
            append_events(&pool, stream, 1).await;
        }
        let mut progress =
            PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
                .await
                .expect("loading must succeed");

        let first = streams_behind(
            &pool,
            POLICY,
            &TrackedStreams::Every,
            &progress.reconciled_through,
            2,
        )
        .await
        .unwrap();
        assert_eq!(
            first,
            vec!["urn:probe:a1".to_string(), "urn:probe:a2".to_string()],
            "a full batch of the streams that sort first"
        );
        rotate(&mut progress, &first, first.len(), 2);
        write_reconciled(&pool, POLICY, &progress.reconciled_through)
            .await
            .expect("writing the rotation must succeed");

        // A restart resumes the pass rather than starting it again, which is why the
        // rotation is persisted and not held in memory.
        let mut progress =
            PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
                .await
                .expect("loading must succeed");
        assert_eq!(progress.reconciled_through, "urn:probe:a2");

        let second = streams_behind(
            &pool,
            POLICY,
            &TrackedStreams::Every,
            &progress.reconciled_through,
            2,
        )
        .await
        .unwrap();
        assert_eq!(
            second,
            vec!["urn:probe:z".to_string()],
            "the stream the first pass could not reach, with the first two still behind"
        );
        rotate(&mut progress, &second, second.len(), 2);
        assert_eq!(
            progress.reconciled_through, "",
            "a short batch is the end of the pass, and the next one starts over"
        );
    }

    /// A place records what has been processed, and the frontier is the difference
    /// between that and the stream's head.
    #[tokio::test]
    async fn a_checkpointed_place_takes_a_stream_off_the_frontier_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");

        checkpoint(&pool, "urn:probe:a", 2).await;

        assert_eq!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:a".to_string()],
            "two of three places processed is still behind"
        );

        checkpoint(&pool, "urn:probe:a", 3).await;

        assert!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap()
                .is_empty(),
            "caught up with the last place written"
        );
    }

    /// A checkpoint is written only where the place still reads as the value its poll
    /// started from. Two runners for one Policy is a leadership fault, and the one whose
    /// view is stale is told so rather than allowed to write over the other.
    #[tokio::test]
    async fn a_checkpoint_from_a_stale_view_is_refused_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 5).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");

        // A poll that read the stream before anything was written there.
        let stale = observe(&pool, &["urn:probe:a"]).await;

        checkpoint(&pool, "urn:probe:a", 4).await;
        let kept = checkpoint_from(&pool, &stale, "urn:probe:a", 2).await;

        assert!(
            kept.is_empty(),
            "the write loses, and its runner is told it lost"
        );
        assert_eq!(
            places(&pool, &["urn:probe:a"]).await,
            HashMap::from([("urn:probe:a".to_string(), 4)]),
            "the stale write is dropped, not applied"
        );
    }

    /// The reason the write compares rather than only refusing to go backwards: an
    /// operator rewinding a stream mid-poll writes a place *below* the one the poll is
    /// carrying, so a monotonic write would reinstate the higher value and undo the
    /// rewind without a word (funkode-io/replay#231 review).
    #[tokio::test]
    async fn an_operator_rewinding_mid_poll_is_not_overwritten_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 20).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        checkpoint(&pool, "urn:probe:a", 10).await;

        // The poll is mid-batch: it read the place as 10 and has since delivered to 15.
        let observed = observe(&pool, &["urn:probe:a"]).await;

        sqlx::query(
            "UPDATE policy_stream_cursors SET stream_seq = 3 \
             WHERE policy = $1 AND stream_id = $2",
        )
        .bind(POLICY)
        .bind("urn:probe:a")
        .execute(&pool)
        .await
        .expect("the operator's move must succeed");

        let kept = checkpoint_from(&pool, &observed, "urn:probe:a", 15).await;

        assert!(kept.is_empty(), "the poll is told its view went stale");
        assert_eq!(
            places(&pool, &["urn:probe:a"]).await,
            HashMap::from([("urn:probe:a".to_string(), 3)]),
            "and the operator's rewind stands"
        );
    }

    /// The rewind an operator is most likely to make is the one a compared *place* cannot
    /// see: back to just before the event being delivered right now, which is exactly the
    /// place the poll started from (funkode-io/replay#234).
    ///
    /// "Nobody has written this since I read it" and "somebody wrote it and it holds the
    /// value I read" are the same value and different facts. The write that has to be
    /// refused here is the one that *agrees* with what the poll observed.
    #[tokio::test]
    async fn an_operator_rewinding_to_the_place_a_poll_started_from_is_not_overwritten_postgres_test(
    ) {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 20).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        checkpoint(&pool, "urn:probe:a", 10).await;

        // The poll is mid-batch: it read the place as 10 and has since delivered to 15.
        let observed = observe(&pool, &["urn:probe:a"]).await;

        // The operator asks for event 11 to be delivered again — a rewind to 10, which is
        // where this poll found the place.
        sqlx::query(
            "UPDATE policy_stream_cursors SET stream_seq = 10 \
             WHERE policy = $1 AND stream_id = $2",
        )
        .bind(POLICY)
        .bind("urn:probe:a")
        .execute(&pool)
        .await
        .expect("the operator's move must succeed");

        let kept = checkpoint_from(&pool, &observed, "urn:probe:a", 15).await;

        assert!(kept.is_empty(), "the poll is told its view went stale");
        assert_eq!(
            places(&pool, &["urn:probe:a"]).await,
            HashMap::from([("urn:probe:a".to_string(), 10)]),
            "and the redelivery the operator asked for still happens"
        );
    }

    /// Deleting a place is the documented way to redeliver a stream from its first event
    /// (README, "Moving a policy on a running system"), so a poll mid-batch must not
    /// recreate the row it deleted — which is what an insert with nothing to conflict
    /// with would do.
    #[tokio::test]
    async fn an_operator_deleting_a_place_mid_poll_is_not_overwritten_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 20).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        checkpoint(&pool, "urn:probe:a", 10).await;

        // The poll is mid-batch, holding the place it read before the delete.
        let observed = observe(&pool, &["urn:probe:a"]).await;

        sqlx::query("DELETE FROM policy_stream_cursors WHERE policy = $1 AND stream_id = $2")
            .bind(POLICY)
            .bind("urn:probe:a")
            .execute(&pool)
            .await
            .expect("the operator's delete must succeed");

        let kept = checkpoint_from(&pool, &observed, "urn:probe:a", 15).await;

        assert!(kept.is_empty(), "the poll is told its view went stale");
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "and the stream is still at the beginning, where the delete left it"
        );
    }

    /// The same delete, still open when the checkpoint starts — which is the interleaving
    /// the committed one cannot reach (funkode-io/replay#236 review).
    ///
    /// A checkpoint that guarded an upsert on the row existing would read that guard from
    /// the snapshot it opened on, where the row is still there, and then wait on the
    /// primary key: by the time it goes in, the delete has committed and there is nothing
    /// to conflict with, so the operator's delete is undone by an insert. The window is
    /// forced rather than raced for — the checkpoint is made while the delete is open, and
    /// the delete commits while the checkpoint waits.
    #[tokio::test]
    async fn an_operator_deleting_a_place_during_a_checkpoint_is_not_overwritten_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 20).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        checkpoint(&pool, "urn:probe:a", 10).await;

        // The poll is mid-batch, holding the place it read before the delete.
        let observed = observe(&pool, &["urn:probe:a"]).await;

        let mut deleting = pool.begin().await.expect("beginning must succeed");
        let operator: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *deleting)
            .await
            .expect("the deleting backend must identify itself");
        sqlx::query("DELETE FROM policy_stream_cursors WHERE policy = $1 AND stream_id = $2")
            .bind(POLICY)
            .bind("urn:probe:a")
            .execute(&mut *deleting)
            .await
            .expect("the operator's delete must succeed");

        let reached = reached_at(&pool, "urn:probe:a", 15).await;
        let checkpointing = tokio::spawn({
            let pool = pool.clone();
            let observed = observed.clone();
            async move { checkpoint_places(&pool, POLICY, &[reached], &observed).await }
        });
        await_blocked_by(&pool, operator).await;
        deleting.commit().await.expect("committing must succeed");

        let kept = checkpointing
            .await
            .expect("the checkpoint must finish")
            .expect("checkpointing must succeed");

        assert!(kept.is_empty(), "the poll is told its view went stale");
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "and the stream is still at the beginning, where the delete left it"
        );
    }

    /// The same, for a row an operator had already rewound to the beginning.
    ///
    /// A place of 0 and no place at all are the same number, so a write allowed to create
    /// a row whenever it saw 0 recreates the one the operator has just deleted. What
    /// decides is whether the poll saw a *row* (funkode-io/replay#231 review).
    #[tokio::test]
    async fn an_operator_deleting_a_place_it_had_rewound_to_zero_is_not_overwritten_postgres_test()
    {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 20).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");

        // Rewound to the beginning by hand, then thought better of it and deleted.
        sqlx::query(
            "INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) VALUES ($1, $2, 0)",
        )
        .bind(POLICY)
        .bind("urn:probe:a")
        .execute(&pool)
        .await
        .expect("the operator's rewind must succeed");

        // The poll that was mid-batch when both happened: it saw the row at 0, which is a
        // row, and not the absence of one that the same number would mean.
        let observed = observe(&pool, &["urn:probe:a"]).await;

        sqlx::query("DELETE FROM policy_stream_cursors WHERE policy = $1 AND stream_id = $2")
            .bind(POLICY)
            .bind("urn:probe:a")
            .execute(&pool)
            .await
            .expect("the operator's delete must succeed");

        let kept = checkpoint_from(&pool, &observed, "urn:probe:a", 15).await;

        assert!(kept.is_empty(), "the poll is told its view went stale");
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "and the row the operator deleted stays deleted"
        );
    }

    /// ADR-0012, moved to the table that now holds the position: an operator writes a
    /// place back and the Policy reads it on its next poll, because places are read fresh
    /// every poll rather than held in memory between them.
    #[tokio::test]
    async fn an_operator_can_move_a_place_back_to_force_a_redelivery_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 5).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        checkpoint(&pool, "urn:probe:a", 5).await;

        sqlx::query(
            "UPDATE policy_stream_cursors SET stream_seq = $1 \
             WHERE policy = $2 AND stream_id = $3",
        )
        .bind(2_i64)
        .bind(POLICY)
        .bind("urn:probe:a")
        .execute(&pool)
        .await
        .expect("the operator's move must succeed");

        assert_eq!(
            places(&pool, &["urn:probe:a"]).await,
            HashMap::from([("urn:probe:a".to_string(), 2)]),
            "the next poll reads what the operator wrote"
        );
        assert_eq!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:a".to_string()],
            "and the stream is owed its last three events again"
        );
    }

    /// A bootstrap that loses the claim on the policy's row seeds no places.
    ///
    /// Seeding before claiming let two runners starting at once combine one's sweep
    /// position with the other's places: a stream created after the winner's snapshot has
    /// no seed from the winner, so the loser's — which says the stream is processed
    /// through an event above where the winner's search starts — conflicts with nothing
    /// and stands, and that event is delivered by nobody (funkode-io/replay#231 review).
    #[tokio::test]
    async fn a_bootstrap_that_loses_the_claim_seeds_nothing_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;

        // The winner, at a point that predates the stream below.
        sqlx::query(
            "INSERT INTO policy_cursors (name, discovered_through, updated_at) \
             VALUES ($1, 0, now())",
        )
        .bind(POLICY)
        .execute(&pool)
        .await
        .expect("the winning claim must succeed");

        // The winner has a rotation of its own by now, mid-pass.
        write_reconciled(&pool, POLICY, "urn:probe:m")
            .await
            .expect("the winner's rotation must write");

        // `bootstrap` rather than `load`, which would see the row and never get here:
        // this is the losing half of two runners that both found no row.
        let progress = bootstrap(&pool, POLICY, StartAt::Now, &TrackedStreams::Every)
            .await
            .expect("bootstrapping must succeed");

        assert_eq!(
            progress,
            (0, "urn:probe:m".to_string()),
            "the loser takes both halves from the winner's row, not its own opinion of \
             either: a rotation reset to the beginning would re-read the streams sorting \
             first and could starve one sorting last"
        );
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "and writes no places of its own, which would say this stream was processed"
        );
        assert_eq!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:a".to_string()],
            "so the stream is owed, as the winner's own bootstrap decided"
        );
    }

    /// The two reads `StartAt::Now` takes are one snapshot, so a write that commits
    /// between them is owed rather than lost.
    ///
    /// The interleaving is forced rather than raced for: locking `policy_stream_cursors`
    /// holds the bootstrap between its read of the log's end and its read of each
    /// stream's end, which is the window the bug lived in. Under a snapshot the stream is
    /// seeded where it was, so the event that committed in the window sits above the
    /// place *and* above the sweep, and the Policy is owed it. Read separately, the seed
    /// would include that event while the search started below it: nominated by no sweep,
    /// owed by no place.
    #[tokio::test]
    async fn a_write_committing_during_bootstrap_is_owed_not_lost_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 1).await;

        // Hold the bootstrap at its second read.
        let mut blocker = pool.begin().await.expect("beginning must succeed");
        sqlx::query("LOCK TABLE policy_stream_cursors IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .expect("locking must succeed");

        let bootstrapping = tokio::spawn({
            let pool = pool.clone();
            async move { PolicyProgress::load(&pool, POLICY, StartAt::Now, TrackedStreams::Every).await }
        });
        await_blocked_on(&pool, "policy_stream_cursors").await;

        // The write the old code lost: a stream that already existed, gaining an event
        // while the bootstrap is between its two reads.
        append_events(&pool, "urn:probe:a", 1).await;
        blocker.commit().await.expect("releasing must succeed");

        let progress = bootstrapping
            .await
            .expect("the bootstrap must finish")
            .expect("loading must succeed");

        assert_eq!(
            progress.swept_through, 1,
            "the search starts where the log ended when the snapshot was taken"
        );
        assert_eq!(
            places(&pool, &["urn:probe:a"]).await,
            HashMap::from([("urn:probe:a".to_string(), 1)]),
            "and the stream is seeded where it was in that same snapshot"
        );
        assert_eq!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:a".to_string()],
            "so the event that committed in the window is owed"
        );
    }

    /// A Policy started for the first time at `Now` while a stream is being deleted does
    /// not seed the stream recreated under that id with the old one's head (ADR-0033):
    /// that place would skip the new stream's first events.
    #[tokio::test]
    async fn a_deletion_during_bootstrap_cannot_seed_a_recreated_stream_postgres_test() {
        assert_bootstrap_rejects_deleted_head(false).await;
    }

    /// The same when the head the bootstrap saw had been archived by a compaction that
    /// wrote nothing new: the head is still the event its place is held to.
    #[tokio::test]
    async fn an_archived_head_still_guards_bootstrap_against_deletion_postgres_test() {
        assert_bootstrap_rejects_deleted_head(true).await;
    }

    async fn assert_bootstrap_rejects_deleted_head(archived: bool) {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;
        if archived {
            // An empty compaction archives every event without advancing stream_seq.
            sqlx::query("UPDATE events SET aggregate_version = 1")
                .execute(&pool)
                .await
                .expect("the old events must be archived");
            sqlx::query("UPDATE streams SET version = 0")
                .execute(&pool)
                .await
                .expect("the compacted stream must have no live events");
        }

        // Pause the real bootstrap after it has claimed its row and fixed its snapshot,
        // before it can read or lock events. The deleting transaction owns the gate.
        let mut deleting = pool.begin().await.expect("the deletion must begin");
        sqlx::query("LOCK TABLE events IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *deleting)
            .await
            .expect("the bootstrap gate must lock");
        let bootstrapping = tokio::spawn({
            let pool = pool.clone();
            async move { PolicyProgress::load(&pool, POLICY, StartAt::Now, TrackedStreams::Every).await }
        });
        await_blocked_on(&pool, "events").await;

        let ids = vec!["urn:probe:a".to_string()];
        deletion::lock_streams(&mut deleting, &ids)
            .await
            .expect("the stream must lock");
        deletion::lock_events(&mut deleting, &ids)
            .await
            .expect("the events must lock");
        finish_deletion(deleting, &["urn:probe:a"]).await;

        let result = bootstrapping.await.expect("the bootstrap must finish");
        let Err(error) = result else {
            panic!("a deleted stream must invalidate the bootstrap snapshot");
        };
        assert_eq!(error.kind(), replay::ErrorKind::Conflict, "{error}");
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "a stale place must not survive the failed bootstrap"
        );
        assert!(
            super::read_sweep(&pool, POLICY).await.unwrap().is_none(),
            "the failed bootstrap must roll back its claim so the worker can retry"
        );

        // The daemon retries this same load after an initialization error. Its fresh
        // snapshot sees the deletion, and a stream recreated afterwards starts at zero.
        PolicyProgress::load(&pool, POLICY, StartAt::Now, TrackedStreams::Every)
            .await
            .expect("retrying the bootstrap with a fresh snapshot must succeed");
        append_events(&pool, "urn:probe:a", 1).await;
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "the recreated stream must have no inherited place"
        );
        assert_eq!(
            streams_behind(&pool, POLICY, &TrackedStreams::Every, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:a".to_string()],
            "the recreated stream's first event must be owed"
        );
    }

    /// Wait until something is queued behind a lock on `relation`.
    async fn await_blocked_on(pool: &PgPool, relation: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation \
                  WHERE c.relname = $1 AND NOT l.granted",
            )
            .bind(relation)
            .fetch_one(pool)
            .await
            .expect("reading pg_locks must succeed");

            if blocked > 0 {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "nothing ever blocked on the lock on {relation}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// A deletion of `streams` that has taken its row locks and stopped there, as
    /// [`crate::PostgresEventStore::delete_streams`] takes them: the open transaction and
    /// the backend holding it. [`finish_deletion`] runs the rest. Only the steps a Policy's
    /// writes meet: not the isolation level, the lock wait or the inline projection locks,
    /// which nothing here contends for.
    pub(super) async fn begin_deletion(
        pool: &PgPool,
        streams: &[&str],
    ) -> (sqlx::Transaction<'static, sqlx::Postgres>, i32) {
        let ids: Vec<String> = streams.iter().map(|s| (*s).to_string()).collect();
        let mut tx = pool.begin().await.expect("the deletion must begin");
        let backend: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await
            .expect("the deleting backend must identify itself");
        deletion::lock_streams(&mut tx, &ids)
            .await
            .expect("locking the streams must succeed");
        deletion::lock_events(&mut tx, &ids)
            .await
            .expect("locking the events must succeed");
        (tx, backend)
    }

    /// The rest of a deletion [`begin_deletion`] started, committed.
    pub(super) async fn finish_deletion(
        mut tx: sqlx::Transaction<'static, sqlx::Postgres>,
        streams: &[&str],
    ) {
        let ids: Vec<String> = streams.iter().map(|s| (*s).to_string()).collect();
        deletion::delete_dead_letters(&mut tx, &ids)
            .await
            .expect("deleting the dead letters must succeed");
        deletion::delete_places(&mut tx, &ids)
            .await
            .expect("deleting the places must succeed");
        deletion::delete_events_and_streams(&mut tx, &ids)
            .await
            .expect("deleting the streams must succeed");
        tx.commit().await.expect("the deletion must commit");
    }

    /// A poll that read a stream before it was deleted does not give the stream recreated
    /// under its id a place (ADR-0033).
    ///
    /// The recreated stream's events start again at 1, so a place left at the old one's
    /// third event would skip the new one's first three. The checkpoint names the event
    /// it reached by its position, which no event of the new stream holds.
    #[tokio::test]
    async fn a_place_reached_in_a_deleted_stream_is_not_given_to_its_successor_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");

        // The poll has read the old stream to its end and not checkpointed yet.
        let observed = observe(&pool, &["urn:probe:a"]).await;
        let reached = reached_at(&pool, "urn:probe:a", 3).await;

        crate::PostgresEventStore::new(pool.clone())
            .delete_streams(&["urn:probe:a".parse().unwrap()], |_, _| {
                Box::pin(async { Ok(()) })
            })
            .await
            .expect("deleting the stream must succeed");
        append_events(&pool, "urn:probe:a", 5).await;

        let kept = checkpoint_places(&pool, POLICY, &[reached], &observed)
            .await
            .expect("checkpointing must succeed");

        assert!(kept.is_empty(), "the poll is told its view went stale");
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "the recreated stream is still at its beginning"
        );
    }

    /// The same, with the deletion in flight when the checkpoint is made: it has locked the
    /// stream's events and not yet deleted the places, which is the window in which a place
    /// written without a lock would be committed after the deletion looked for places.
    ///
    /// Forced rather than raced for: the checkpoint is made while the deletion holds the
    /// events, and the deletion commits while the checkpoint waits for them.
    #[tokio::test]
    async fn a_checkpoint_racing_a_deletion_waits_for_it_and_writes_nothing_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        let observed = observe(&pool, &["urn:probe:a"]).await;
        let reached = reached_at(&pool, "urn:probe:a", 3).await;

        let (deleting, deletion) = begin_deletion(&pool, &["urn:probe:a"]).await;

        let checkpointing = tokio::spawn({
            let pool = pool.clone();
            async move { checkpoint_places(&pool, POLICY, &[reached], &observed).await }
        });
        await_blocked_by(&pool, deletion).await;
        finish_deletion(deleting, &["urn:probe:a"]).await;

        let kept = checkpointing
            .await
            .expect("the checkpoint must finish")
            .expect("checkpointing must succeed");

        assert!(kept.is_empty(), "the poll is told its view went stale");
        append_events(&pool, "urn:probe:a", 5).await;
        assert!(
            places(&pool, &["urn:probe:a"]).await.is_empty(),
            "the recreated stream is still at its beginning"
        );
    }

    /// A checkpoint whose batch holds a place it is updating and a place it is creating,
    /// both in streams one deletion is taking, queues behind the deletion instead of
    /// deadlocking it.
    ///
    /// The deletion holds the events and is about to delete the places; the checkpoint
    /// must wait for the new stream's event before it locks the old stream's place, or each
    /// waits for the other. Forced rather than raced for, like the test above.
    #[tokio::test]
    async fn a_checkpoint_of_two_streams_racing_their_deletion_does_not_deadlock_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;
        append_events(&pool, "urn:probe:b", 3).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        // `a` has a place to update, `b` none yet.
        checkpoint(&pool, "urn:probe:a", 2).await;
        let observed = observe(&pool, &["urn:probe:a", "urn:probe:b"]).await;
        let batch = [
            reached_at(&pool, "urn:probe:a", 3).await,
            reached_at(&pool, "urn:probe:b", 3).await,
        ];

        let (deleting, deletion) = begin_deletion(&pool, &["urn:probe:a", "urn:probe:b"]).await;
        let checkpointing = tokio::spawn({
            let pool = pool.clone();
            async move { checkpoint_places(&pool, POLICY, &batch, &observed).await }
        });
        await_blocked_by(&pool, deletion).await;
        finish_deletion(deleting, &["urn:probe:a", "urn:probe:b"]).await;

        let kept = checkpointing
            .await
            .expect("the checkpoint must finish")
            .expect("checkpointing must succeed, not lose a deadlock");

        assert!(kept.is_empty(), "the poll is told its view went stale");
        assert!(
            places(&pool, &["urn:probe:a", "urn:probe:b"])
                .await
                .is_empty(),
            "both streams went with their places"
        );
    }

    /// Wait until something is queued behind whatever `holder` is holding.
    pub(super) async fn await_blocked_by(pool: &PgPool, holder: i32) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                  WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(holder)
            .fetch_one(pool)
            .await
            .expect("reading who is blocked must succeed");

            if blocked > 0 {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "nothing ever blocked on what backend {holder} holds"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// The sweep is a hint, so it is written unconditionally forwards and never
    /// backwards: a stale runner cannot make another one search the log twice.
    #[tokio::test]
    async fn the_sweep_position_only_moves_forwards_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 3).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");

        super::write_sweep(&pool, POLICY, 3).await.unwrap();
        super::write_sweep(&pool, POLICY, 1).await.unwrap();

        let reloaded =
            PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
                .await
                .expect("loading must succeed");
        assert_eq!(reloaded.swept_through, 3);
    }

    /// The types a `ForStreamTypes(["Probe"])` Policy tracks, as the runner derives them.
    fn probes_only() -> TrackedStreams {
        TrackedStreams::OfTypes(vec!["Probe".to_string()])
    }

    /// `count` streams of `stream_type`, one event each, named `{prefix}{n}` — in one
    /// statement, because the point of the streams that use it is that there are many.
    async fn append_streams_of(pool: &PgPool, stream_type: &str, prefix: &str, count: i32) {
        sqlx::query(
            "SELECT append_event(gen_random_uuid(), '{}'::jsonb, '{}'::jsonb, \
             'Appended', $1 || n, $2, NULL) FROM generate_series(1, $3) AS n",
        )
        .bind(prefix)
        .bind(stream_type)
        .bind(count)
        .execute(pool)
        .await
        .expect("appending must succeed");
    }

    /// A Policy that starts `Now` and tracks some stream types seeds a place in those
    /// streams only. One per existing stream of every type was the 3.2M rows of
    /// funkode-io/replay#258: a place the Policy would never read or move again.
    #[tokio::test]
    async fn a_policy_starting_now_seeds_no_place_in_a_stream_it_does_not_track_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 2).await;
        append_streams_of(&pool, "Ledger", "urn:ledger:b", 3).await;

        let tracked = probes_only();
        PolicyProgress::load(&pool, POLICY, StartAt::Now, tracked)
            .await
            .expect("loading must succeed");

        let seeded: i64 =
            sqlx::query_scalar("SELECT count(*) FROM policy_stream_cursors WHERE policy = $1")
                .bind(POLICY)
                .fetch_one(&pool)
                .await
                .expect("the places must be readable");
        assert_eq!(seeded, 1, "one place, in the one stream the Policy tracks");
        assert_eq!(
            places(&pool, &["urn:probe:a"]).await,
            HashMap::from([("urn:probe:a".to_string(), 2)]),
            "at its head, as a `Now` Policy starts every stream it tracks"
        );
    }

    /// A stream left unfinished under a filter that has since narrowed past it is not
    /// carried into the next poll. It is no longer tracked, so that poll must neither read
    /// it nor write it a place, and the carried queue is the one source the sweep's and
    /// the reconciliation's own type checks never see (ADR-0031).
    #[tokio::test]
    async fn a_narrowed_filter_carries_no_stream_it_no_longer_tracks_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_events(&pool, "urn:probe:a", 1).await;
        append_streams_of(&pool, "Ledger", "urn:ledger:b", 1).await;
        let mut progress =
            PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
                .await
                .expect("loading must succeed");
        progress.unfinished = vec!["urn:ledger:b1".to_string(), "urn:probe:a".to_string()];

        let tracked = probes_only();
        progress
            .track(&pool, POLICY, &tracked)
            .await
            .expect("tracking must succeed");

        assert_eq!(
            progress.unfinished,
            vec!["urn:probe:a".to_string()],
            "the ledger stream is no longer tracked, so it is no longer owed"
        );
    }

    /// Every row a plan node of `relation` produced or threw away, summed over the plan:
    /// what the statement *examined* there, as opposed to what it returned.
    ///
    /// EXPLAIN reports a node's produced and removed rows alike as averages per loop, so
    /// both are scaled by its loops: a scan that discards one row on each of 2,000 loops
    /// examined 2,000.
    fn rows_examined(plan: &serde_json::Value, relation: &str) -> f64 {
        let own = if plan["Relation Name"] == relation {
            let loops = plan["Actual Loops"].as_f64().unwrap_or(1.0);
            let produced = plan["Actual Rows"].as_f64().unwrap_or_default();
            let removed = ["Rows Removed by Filter", "Rows Removed by Index Recheck"]
                .iter()
                .map(|key| plan[*key].as_f64().unwrap_or_default())
                .sum::<f64>();
            (produced + removed) * loops
        } else {
            0.0
        };
        let children: f64 = plan["Plans"]
            .as_array()
            .map(|plans| plans.iter().map(|p| rows_examined(p, relation)).sum())
            .unwrap_or_default();
        own + children
    }

    /// A Policy filtered by stream type compares only the streams of those types, and
    /// reads no row of any other type to find them (funkode-io/replay#267, ADR-0031).
    ///
    /// The other type is deliberately the bulk of the table and entirely behind — no
    /// place for any of it — so a reconciliation that walked it would both return its
    /// ids and show its rows in the plan. The plan is read rather than timed: the rows a
    /// node examined is a count, and a count does not depend on how busy the machine is.
    #[tokio::test]
    async fn a_policy_tracking_one_stream_type_examines_no_stream_of_another_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_streams_of(&pool, "Probe", "urn:probe:a", 3).await;
        append_streams_of(&pool, "Ledger", "urn:ledger:b", 2_000).await;
        // The statistics the planner chooses by: without them a table this young looks
        // empty, and any plan is as good as any other.
        sqlx::query("ANALYZE streams")
            .execute(&pool)
            .await
            .expect("analyzing must succeed");
        let tracked = probes_only();
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, tracked.clone())
            .await
            .expect("loading must succeed");

        assert_eq!(
            streams_behind(&pool, POLICY, &tracked, "", 10)
                .await
                .unwrap(),
            vec![
                "urn:probe:a1".to_string(),
                "urn:probe:a2".to_string(),
                "urn:probe:a3".to_string()
            ],
            "the streams of the tracked type, and none of the other however far behind"
        );

        let (examined, plan) = streams_examined_by_reconciliation(&pool, &tracked).await;
        assert!(
            examined <= 3.0,
            "the reconciliation examined {examined} rows of `streams` to compare 3: it \
             walked streams the Policy does not track\n{plan:#}"
        );
    }

    /// A Policy caught up on every stream it tracks finds nothing to compare, and still
    /// reads no row of a type it does not track to find that out — the case #258
    /// measured, where the reconciliation returned nothing and walked every stream.
    ///
    /// The tracked streams hold a place at their heads, the other type none, so the plan
    /// joins a populated cursor table rather than an empty one.
    #[tokio::test]
    async fn a_caught_up_policy_tracking_one_stream_type_examines_no_stream_of_another_postgres_test(
    ) {
        let (pool, _container) = start_postgres().await;
        append_streams_of(&pool, "Probe", "urn:probe:a", 3).await;
        append_streams_of(&pool, "Ledger", "urn:ledger:b", 2_000).await;
        let tracked = probes_only();
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, tracked.clone())
            .await
            .expect("loading must succeed");
        sqlx::query(
            "INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) \
             SELECT $1, id, stream_seq FROM streams WHERE type = 'Probe'",
        )
        .bind(POLICY)
        .execute(&pool)
        .await
        .expect("placing the tracked streams at their heads must succeed");
        sqlx::query("ANALYZE streams, policy_stream_cursors")
            .execute(&pool)
            .await
            .expect("analyzing must succeed");

        assert!(
            streams_behind(&pool, POLICY, &tracked, "", 10)
                .await
                .unwrap()
                .is_empty(),
            "every tracked stream is caught up, and the other type is not compared"
        );

        let (examined, plan) = streams_examined_by_reconciliation(&pool, &tracked).await;
        assert!(
            examined <= 3.0,
            "the reconciliation examined {examined} rows of `streams` to compare 3: it \
             walked streams the Policy does not track\n{plan:#}"
        );
    }

    /// An all-stream Policy compares one bounded window even when every tracked stream is
    /// caught up; it does not inspect the rest of the table to find an empty frontier.
    #[tokio::test]
    async fn a_caught_up_policy_scans_at_most_one_reconciliation_window_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_interleaved_streams(&pool, &INTERLEAVED_TYPES, 4_096).await;
        let tracked = TrackedStreams::Every;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, tracked.clone())
            .await
            .expect("loading must succeed");
        sqlx::query(
            "INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) \
             SELECT $1, id, stream_seq FROM streams",
        )
        .bind(POLICY)
        .execute(&pool)
        .await
        .expect("placing every stream at its head must succeed");
        sqlx::query("ANALYZE streams, policy_stream_cursors")
            .execute(&pool)
            .await
            .expect("analyzing must succeed");

        let page = reconciliation_page(&pool, POLICY, &tracked, "", 10, 10, false)
            .await
            .expect("the bounded reconciliation page must load");
        assert_eq!(page.scanned.len(), 10);
        assert!(page.behind.is_empty());

        let (examined, plan) = streams_examined_by_reconciliation(&pool, &tracked).await;
        assert!(
            examined <= 10.0,
            "the reconciliation examined {examined} rows of `streams` for a 10-row window\n{plan:#}"
        );
    }

    #[tokio::test]
    async fn reconciliation_windows_bound_cursor_probes_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_interleaved_streams(&pool, &INTERLEAVED_TYPES, 4_096).await;
        for policy in ["other-a", "other-b", POLICY, "other-c"] {
            sqlx::query(
                "INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) \
                 SELECT $1, id, stream_seq FROM streams",
            )
            .bind(policy)
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query("ANALYZE streams, policy_stream_cursors")
            .execute(&pool)
            .await
            .unwrap();

        for statement in [RECONCILIATION_PAGE, RECONCILIATION_PAGE_OF_TYPES] {
            let sql = format!("EXPLAIN (ANALYZE, FORMAT JSON) {statement}");
            let mut query = sqlx::query_scalar::<_, serde_json::Value>(sqlx::AssertSqlSafe(sql))
                .bind(POLICY)
                .bind("")
                .bind(256_i64);
            if statement == RECONCILIATION_PAGE_OF_TYPES {
                query = query.bind(INTERLEAVED_TYPES.to_vec());
            }
            let plan = query.bind("").fetch_one(&pool).await.unwrap();
            let places = rows_examined(&plan[0]["Plan"], "policy_stream_cursors");
            assert!(
                places > 0.0 && places <= 256.0,
                "examined {places} cursors for a 256-stream window\n{plan:#}"
            );
        }
    }

    #[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Appended {}

    impl replay::Event for Appended {
        fn event_type(&self) -> String {
            "Appended".into()
        }
    }

    fn reconciliation_runner(pool: &PgPool) -> super::PolicyRunner {
        super::PolicyRunner::builder(crate::Cqrs::new(crate::PostgresEventStore::new(
            pool.clone(),
        )))
        .reconcile_every(std::time::Duration::ZERO)
        .reconcile_window(std::num::NonZeroU32::new(2).unwrap())
        .register_policy_fn::<Appended, _>(
            POLICY,
            crate::PolicySettings::new()
                .starting_at(StartAt::Now)
                .with_read_batch_size(1)
                .with_checkpoint_batch_size(1),
            |_| vec![],
        )
        .build()
    }

    async fn cadence_poll(runner: &super::PolicyRunner, progress: &mut PolicyProgress) -> usize {
        super::drain_policy_once(
            &runner.cqrs,
            &runner.pool,
            &runner.executors,
            &runner.policies[0],
            progress,
            10,
            &mut super::Reporting {
                narration: None,
                stand_down: super::StandDown::never(),
            },
        )
        .await
        .unwrap()
        .executed
    }

    #[tokio::test]
    async fn reconciliation_cadence_advances_one_window_after_full_load_postgres_test() {
        let (pool, _container) = start_postgres().await;
        for index in 1..=6 {
            append_events(&pool, &format!("urn:probe:{index}"), 1).await;
        }
        let runner = reconciliation_runner(&pool);
        assert_eq!(runner.drain().await.unwrap(), 0);
        let mut drained = runner.drained.lock().await;
        let progress = drained.get_mut(POLICY).unwrap();
        for expected in ["urn:probe:2", "urn:probe:4", "urn:probe:6", ""] {
            assert_eq!(cadence_poll(&runner, progress).await, 0);
            assert_eq!(progress.reconciled_through, expected);
        }
    }

    #[tokio::test]
    async fn reconciliation_startup_and_manual_drain_find_sparse_work_and_wrap_postgres_test() {
        let (pool, _container) = start_postgres().await;
        for index in 1..=6 {
            append_events(&pool, &format!("urn:probe:{index}"), 1).await;
        }
        let runner = reconciliation_runner(&pool);
        assert_eq!(runner.drain().await.unwrap(), 0);
        // Rewind places behind the sweep so only reconciliation can nominate them.
        sqlx::query("UPDATE policy_stream_cursors SET stream_seq = 0 WHERE policy = $1 AND stream_id = 'urn:probe:6'")
            .bind(POLICY).execute(&pool).await.unwrap();
        let mut progress = PolicyProgress::load(&pool, POLICY, StartAt::Now, TrackedStreams::Every)
            .await
            .unwrap()
            .reconciling_every(runner.reconcile_cadence)
            .with_reconcile_window(runner.reconcile_window);
        assert_eq!(cadence_poll(&runner, &mut progress).await, 0);
        assert_eq!(places(&pool, &["urn:probe:6"]).await["urn:probe:6"], 1);
        assert_eq!(progress.reconciled_through, "urn:probe:6");
        runner.drained.lock().await.insert(POLICY.into(), progress);

        sqlx::query("UPDATE policy_stream_cursors SET stream_seq = 0 WHERE policy = $1 AND stream_id = 'urn:probe:1'")
            .bind(POLICY).execute(&pool).await.unwrap();
        assert_eq!(runner.drain().await.unwrap(), 0);
        assert_eq!(places(&pool, &["urn:probe:1"]).await["urn:probe:1"], 1);
    }

    #[tokio::test]
    async fn reconciliation_full_wrap_retains_candidates_once_postgres_test() {
        let (pool, _container) = start_postgres().await;
        for index in 1..=6 {
            append_events(&pool, &format!("urn:probe:{index}"), 1).await;
        }
        for tracked in [TrackedStreams::Every, probes_only()] {
            let page = reconciliation_page(&pool, POLICY, &tracked, "urn:probe:4", 2, 10, true)
                .await
                .unwrap();
            assert_eq!(
                page.behind,
                [
                    "urn:probe:5",
                    "urn:probe:6",
                    "urn:probe:1",
                    "urn:probe:2",
                    "urn:probe:3",
                    "urn:probe:4"
                ]
            );
            let empty = reconciliation_page(&pool, POLICY, &tracked, "", 0, 10, true)
                .await
                .unwrap();
            assert!(empty.behind.is_empty());
        }
    }

    #[tokio::test]
    async fn reconciliation_wrap_uses_database_collation_postgres_test() {
        let (pool, _container) = start_postgres().await;
        sqlx::query("CREATE COLLATION reconciliation_order (provider = icu, locale = 'en')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("ALTER TABLE streams ALTER COLUMN id TYPE TEXT COLLATE reconciliation_order")
            .execute(&pool)
            .await
            .unwrap();
        for suffix in ["a", "B", "c", "D", "e", "F"] {
            append_events(&pool, &format!("urn:probe:{suffix}"), 1).await;
        }
        let after = "urn:probe:D";
        let expected: Vec<String> = sqlx::query_scalar(
            "SELECT COALESCE(array_agg(id ORDER BY id) FILTER (WHERE id > $1), ARRAY[]::text[]) \
                 || COALESCE(array_agg(id ORDER BY id) FILTER (WHERE id <= $1), ARRAY[]::text[]) \
             FROM streams",
        )
        .bind(after)
        .fetch_one(&pool)
        .await
        .unwrap();
        for tracked in [TrackedStreams::Every, probes_only()] {
            let page = reconciliation_page(&pool, POLICY, &tracked, after, 2, 10, true)
                .await
                .unwrap();
            assert_eq!(page.behind, expected);
        }
    }

    /// A forced comparison continues through bounded keyset pages to find sparse work
    /// beyond the first window without holding all scanned ids in memory.
    #[tokio::test]
    async fn a_full_reconciliation_finds_sparse_work_after_multiple_bounded_pages_postgres_test() {
        let (pool, _container) = start_postgres().await;
        for index in 0..20 {
            append_events(&pool, &format!("urn:probe:{index:02}"), 1).await;
        }
        let target = "urn:probe:z";
        append_events(&pool, target, 1).await;
        let tracked = TrackedStreams::Every;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, tracked.clone())
            .await
            .expect("loading must succeed");
        sqlx::query(
            "INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) \
             SELECT $1, id, stream_seq FROM streams WHERE id <> $2",
        )
        .bind(POLICY)
        .bind(target)
        .execute(&pool)
        .await
        .expect("placing every other stream at its head must succeed");

        let first_window = reconciliation_page(&pool, POLICY, &tracked, "", 5, 10, false)
            .await
            .expect("the first bounded window must load");
        assert_eq!(first_window.scanned.len(), 5);
        assert!(first_window.behind.is_empty());

        let full = reconciliation_page(&pool, POLICY, &tracked, "", 5, 10, true)
            .await
            .expect("the full comparison must walk bounded windows");
        assert_eq!(full.behind, vec![target.to_string()]);
        assert_eq!(full.scanned, vec![target.to_string()]);
    }

    /// A Policy tracking several types compares the streams of each, and still reads no
    /// row of a type it does not track — even one that sorts between them, which a scan
    /// of a range from the lowest tracked type to the highest would walk.
    #[tokio::test]
    async fn a_policy_tracking_two_stream_types_examines_no_stream_of_a_third_postgres_test() {
        let (pool, _container) = start_postgres().await;
        // `Ledger` sorts between `Audit` and `Probe`, by type and by id.
        append_streams_of(&pool, "Audit", "urn:audit:a", 2).await;
        append_streams_of(&pool, "Ledger", "urn:ledger:b", 2_000).await;
        append_streams_of(&pool, "Probe", "urn:probe:c", 2).await;
        sqlx::query("ANALYZE streams")
            .execute(&pool)
            .await
            .expect("analyzing must succeed");
        let tracked = TrackedStreams::OfTypes(vec!["Audit".to_string(), "Probe".to_string()]);
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, tracked.clone())
            .await
            .expect("loading must succeed");

        assert_eq!(
            streams_behind(&pool, POLICY, &tracked, "", 10)
                .await
                .unwrap(),
            vec![
                "urn:audit:a1".to_string(),
                "urn:audit:a2".to_string(),
                "urn:probe:c1".to_string(),
                "urn:probe:c2".to_string()
            ],
            "the streams of both tracked types, in id order, and none of the third"
        );

        let (examined, plan) = streams_examined_by_reconciliation(&pool, &tracked).await;
        assert!(
            examined <= 4.0,
            "the reconciliation examined {examined} rows of `streams` to compare 4: it \
             walked streams the Policy does not track\n{plan:#}"
        );
    }

    /// A type named twice in the filter is one tracked type: the reconciliation walks it
    /// once and returns each of its streams once, as `type = ANY(...)` did.
    #[tokio::test]
    async fn a_stream_type_named_twice_is_compared_once_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append_streams_of(&pool, "Probe", "urn:probe:a", 2).await;
        let tracked = TrackedStreams::OfTypes(vec!["Probe".to_string(), "Probe".to_string()]);
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, tracked.clone())
            .await
            .expect("loading must succeed");

        assert_eq!(
            streams_behind(&pool, POLICY, &tracked, "", 10)
                .await
                .unwrap(),
            vec!["urn:probe:a1".to_string(), "urn:probe:a2".to_string()],
            "each stream of the type once"
        );
    }

    /// `count` streams of one event each, their types taken in turn from `types`, named
    /// `urn:stream:{n}` zero-padded so that id order is creation order: every type's ids
    /// spread over the whole key range, and the heap lies in id order, as it does for
    /// streams whose ids grow with time (a sequence, a ULID, a UUIDv7).
    async fn append_interleaved_streams(pool: &PgPool, types: &[&str], count: i32) {
        sqlx::query(
            "SELECT append_event(gen_random_uuid(), '{}'::jsonb, '{}'::jsonb, \
             'Appended', 'urn:stream:' || lpad(n::text, 7, '0'), \
             ($1::text[])[1 + n % cardinality($1::text[])], NULL) \
             FROM generate_series(1, $2) AS n",
        )
        .bind(types)
        .bind(count)
        .execute(pool)
        .await
        .expect("appending must succeed");
    }

    /// The types [`append_interleaved_streams`] spreads the at-scale streams over.
    const INTERLEAVED_TYPES: [&str; 8] = [
        "Audit", "Billing", "Catalog", "Ledger", "Order", "Probe", "Shipment", "User",
    ];

    /// A caught-up Policy tracking `tracked_types` of [`INTERLEAVED_TYPES`], at a scale
    /// where the planner, left to choose, walks the primary key and filters by type
    /// (funkode-io/replay#277), compares its streams through `idx_streams_type_id` and
    /// examines no row of any other type to find nothing.
    ///
    /// 4,096 streams over 8 types is four times the scale at which PostgreSQL 15 first
    /// walked `streams_pkey` for a `WHERE type = ANY($4) … ORDER BY id LIMIT` comparison
    /// (below it, a table of a few pages is read whole). The ids interleave the types and
    /// the heap lies in id order, so a primary-key walk reads the heap in order and is
    /// costed below the type index's jumps between pages, on the guess that a third of
    /// the streams are behind and the `LIMIT` stops the walk early. A caught-up Policy has
    /// nothing behind, and the walk reaches the end of the table. The per-type `s.type =
    /// t.type` form funkode-io/replay#277 proposed is walked the same way, once per type.
    /// The tests above, whose tracked type is 3 rows in 2,000, never offer that guess.
    async fn assert_caught_up_reconciliation_at_scale_reads_only(tracked_types: &[&str]) {
        let (pool, _container) = start_postgres().await;
        append_interleaved_streams(&pool, &INTERLEAVED_TYPES, 4_096).await;
        let tracked =
            TrackedStreams::OfTypes(tracked_types.iter().map(|t| t.to_string()).collect());
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, tracked.clone())
            .await
            .expect("loading must succeed");
        sqlx::query(
            "INSERT INTO policy_stream_cursors (policy, stream_id, stream_seq) \
             SELECT $1, id, stream_seq FROM streams WHERE type = ANY($2)",
        )
        .bind(POLICY)
        .bind(tracked.as_column())
        .execute(&pool)
        .await
        .expect("placing the tracked streams at their heads must succeed")
        .rows_affected();
        sqlx::query("ANALYZE streams, policy_stream_cursors")
            .execute(&pool)
            .await
            .expect("analyzing must succeed");

        assert!(
            streams_behind(&pool, POLICY, &tracked, "", 10)
                .await
                .unwrap()
                .is_empty(),
            "every tracked stream is caught up, and the other types are not compared"
        );

        let (examined, plan) = streams_examined_by_reconciliation(&pool, &tracked).await;
        assert!(
            examined <= (tracked_types.len() * 10) as f64,
            "the reconciliation examined {examined} rows of `streams` for at most \
             {} tracked types × 10 rows\n{plan:#}",
            tracked_types.len()
        );
        assert!(
            plan.to_string().contains("\"idx_streams_type_id\""),
            "the tracked streams are read off the type index\n{plan:#}"
        );
    }

    #[tokio::test]
    async fn at_scale_a_caught_up_policy_tracking_one_stream_type_examines_no_stream_of_another_postgres_test(
    ) {
        assert_caught_up_reconciliation_at_scale_reads_only(&["Order"]).await;
    }

    /// Two tracked types, with untracked ones sorting before, between and after them.
    #[tokio::test]
    async fn at_scale_a_caught_up_policy_tracking_two_stream_types_examines_no_stream_of_another_postgres_test(
    ) {
        assert_caught_up_reconciliation_at_scale_reads_only(&["Billing", "Probe"]).await;
    }

    /// The rows of `streams` the reconciliation of a Policy tracking `tracked` examines
    /// from the start of its rotation, and the plan that says so.
    async fn streams_examined_by_reconciliation(
        pool: &PgPool,
        tracked: &TrackedStreams,
    ) -> (f64, serde_json::Value) {
        // The production statement, verbatim: each constant keeps interpolation out.
        let plan: serde_json::Value = match tracked {
            TrackedStreams::Every => sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, FORMAT JSON) {RECONCILIATION_PAGE}"
            )))
            .bind(POLICY)
            .bind("")
            .bind(10_i64)
            .bind("")
            .fetch_one(pool)
            .await
            .expect("explaining must succeed"),
            TrackedStreams::OfTypes(_) => sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, FORMAT JSON) {RECONCILIATION_PAGE_OF_TYPES}"
            )))
            .bind(POLICY)
            .bind("")
            .bind(10_i64)
            .bind(tracked.as_column())
            .bind("")
            .fetch_one(pool)
            .await
            .expect("explaining must succeed"),
        };
        (rows_examined(&plan[0]["Plan"], "streams"), plan)
    }
}

/// What a settlement can see while it settles (funkode-io/replay#228).
///
/// Driven against a real database rather than through a daemon, for the reason
/// [`progress_tests`] is: a settlement reads its pages several statements apart, and
/// a test that has to catch a running retry between two of them is a test that
/// fails on a busy machine.
#[cfg(test)]
mod settlement_tests {
    use sqlx::PgPool;

    use super::progress_tests::{
        await_blocked_by, begin_deletion, finish_deletion, start_postgres,
    };
    use super::{
        begin_settlement, group_digest, load_parked_page, write_dead_letter, Cqrs, DeadLetterWrite,
        DispatchIdentity, GroupPhase, ParkedReaction, Parking, PolicyRunner, Replay,
        ReplayedDispatch, Settlement,
    };

    const POLICY: &str = "settlement_under_test";
    const POSITION: i64 = 7;

    /// A retry settling a reaction whose stream is being deleted waits for the deletion,
    /// then settles nothing and parks nothing (ADR-0033).
    ///
    /// The settlement locks the triggering event before the group, the order the deletion
    /// takes them in, so it queues instead of deadlocking it. The deletion deletes the
    /// group and commits under the settlement's snapshot, which the server refuses as a
    /// conflict; the settlement tries once more against the emptied group, finds the event
    /// gone, and has nothing to park the failure the replay found against.
    ///
    /// Forced rather than raced for: the settlement starts while the deletion holds the
    /// event, and the deletion commits while the settlement waits for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_settlement_racing_its_streams_deletion_settles_nothing_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let event_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Pinged', \
                 'urn:probe:doomed', 'Probe', NULL, FALSE)",
        )
        .bind(event_id)
        .execute(&pool)
        .await
        .expect("the event must be written");
        let reaction = ParkedReaction {
            policy_name: POLICY.to_string(),
            global_position: POSITION,
            event_id,
        };
        park(&pool, &reaction, "First").await;

        let runner =
            PolicyRunner::builder(Cqrs::new(crate::PostgresEventStore::new(pool.clone()))).build();
        let before = group_digest(&pool, &reaction)
            .await
            .expect("the digest must be readable");
        // What the replay found: the parked command resolved, and one it never parked
        // failing — the one row a settlement inserts.
        let replay = Replay::Ran(vec![ReplayedDispatch {
            identity: DispatchIdentity {
                aggregate_name: "Probe",
                target_stream_id: "urn:probe:2".to_string(),
                command_name: "Second",
                ordinal: 0,
            },
            outcome: Some(Settlement {
                error_kind: "Unavailable".to_string(),
                error_message: "the command the replay found failing".to_string(),
            }),
            claimed: false,
        }]);

        let (deleting, deletion) = begin_deletion(&pool, &["urn:probe:doomed"]).await;
        let settling = {
            let reaction = ParkedReaction {
                policy_name: reaction.policy_name.clone(),
                ..reaction
            };
            tokio::spawn(async move { runner.settle(&reaction, before, replay, None).await })
        };
        await_blocked_by(&pool, deletion).await;
        finish_deletion(deleting, &["urn:probe:doomed"]).await;

        let settled = settling
            .await
            .expect("the settling task must not panic")
            .expect("a settlement that lost its group to a deletion must still return");
        let active: i64 = sqlx::query_scalar("SELECT count(*) FROM policy_dead_letters")
            .fetch_one(&pool)
            .await
            .expect("the dead letters must be countable");
        let archived: i64 = sqlx::query_scalar("SELECT count(*) FROM discarded_dead_letters")
            .fetch_one(&pool)
            .await
            .expect("the archive must be readable");

        assert!(
            !settled.any_still_failing,
            "nothing is left that could fail"
        );
        assert_eq!(active, 0, "nothing is parked for an event that is gone");
        assert_eq!(
            archived, 0,
            "the deletion deleted the group; the settlement archived nothing"
        );
    }

    /// A delivery that failed on an event its stream's deletion is taking parks nothing
    /// (ADR-0033): it waits for the deletion, then finds the event gone. A row parked after
    /// the deletion deleted the stream's dead letters would be one no retry could settle,
    /// and it used to abort the bulk retry of everything its Policy had parked.
    ///
    /// Forced rather than raced for: the park is made while the deletion holds the event,
    /// and the deletion commits while the park waits for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_park_racing_its_streams_deletion_parks_nothing_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let event_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Pinged', \
                 'urn:probe:doomed', 'Probe', NULL, FALSE)",
        )
        .bind(event_id)
        .execute(&pool)
        .await
        .expect("the event must be written");

        let (deleting, deletion) = begin_deletion(&pool, &["urn:probe:doomed"]).await;

        let parking = {
            let pool = pool.clone();
            tokio::spawn(async move {
                write_dead_letter(
                    &pool,
                    DeadLetterWrite {
                        policy_name: POLICY,
                        global_position: POSITION,
                        event_id,
                        identity: None,
                        error_kind: "Invalid Input",
                        error_message: "refused",
                        parking: Parking::Delivery,
                    },
                )
                .await
                .map(|parked| parked.map(|parked| parked.id))
            })
        };
        await_blocked_by(&pool, deletion).await;
        finish_deletion(deleting, &["urn:probe:doomed"]).await;

        let parked = parking
            .await
            .expect("the parking task must not panic")
            .expect("parking must not fail");
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM policy_dead_letters")
            .fetch_one(&pool)
            .await
            .expect("the dead letters must be countable");

        assert_eq!(parked, None, "nothing is parked for an event that is gone");
        assert_eq!(rows, 0);
    }

    /// A row parked for `command`, as an old version of the policy would have left
    /// it. No event is involved: these tests are about what the settlement reads,
    /// not about what a reaction dispatches.
    async fn park(pool: &PgPool, reaction: &ParkedReaction, command: &str) {
        sqlx::query(
            "INSERT INTO policy_dead_letters \
             (policy_name, global_position, event_id, error_kind, error_message, \
              aggregate_name, target_stream_id, command_name, dispatch_ordinal, \
              last_parked_at) \
             VALUES ($1, $2, $3, 'Unavailable', 'parked', 'Probe', 'urn:probe:1', $4, \
                     (SELECT coalesce(max(dispatch_ordinal), 0) + 1 \
                      FROM policy_dead_letters WHERE policy_name = $1), now())",
        )
        .bind(&reaction.policy_name)
        .bind(reaction.global_position)
        .bind(reaction.event_id)
        .bind(command)
        .execute(pool)
        .await
        .expect("parking must succeed");
    }

    /// A writer that moves a row while the settlement is taking its locks is the
    /// same conclusion, reached by the server.
    ///
    /// `lock_group` waits for the row lock, and the update it was waiting for
    /// commits after the settlement's snapshot: Postgres cannot show this
    /// transaction a consistent row, so it refuses with a `40001`. Classified as
    /// a conflict (`db_error`), which is what [`PolicyRunner::settle`] reports as
    /// [`DeadLetterRetry::Superseded`] rather than letting a bulk retry's walk
    /// abort on it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_row_moved_while_the_settlement_locks_is_a_conflict_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let reaction = ParkedReaction {
            policy_name: POLICY.to_string(),
            global_position: POSITION,
            event_id: uuid::Uuid::new_v4(),
        };
        park(&pool, &reaction, "First").await;

        // The delivery that re-parks the row: it holds the row's lock, so the
        // settlement's `FOR UPDATE` waits on it rather than reading around it.
        let mut delivery = pool.begin().await.expect("the delivery must begin");
        sqlx::query(
            "UPDATE policy_dead_letters SET deliveries = deliveries + 1, \
             last_parked_at = now() WHERE policy_name = $1",
        )
        .bind(&reaction.policy_name)
        .execute(&mut *delivery)
        .await
        .expect("the re-park must apply");

        let settling = {
            let pool = pool.clone();
            let reaction = ParkedReaction {
                policy_name: reaction.policy_name.clone(),
                ..reaction
            };
            tokio::spawn(async move { begin_settlement(&pool, &reaction).await.map(|_| ()) })
        };

        // The settlement has taken its snapshot and is queued behind the
        // delivery's row lock — read off `pg_locks` rather than slept for, so a
        // busy machine delays the test instead of failing it.
        await_blocked_on_a_row(&pool).await;
        delivery.commit().await.expect("the delivery must commit");

        let refused = settling
            .await
            .expect("the settling task must not panic")
            .expect_err("a settlement cannot lock a group that moved under it");

        assert_eq!(
            refused.kind(),
            replay::ErrorKind::Conflict,
            "a group moved under the snapshot is a conflict, not a database \
             failure: {refused}"
        );
    }

    /// A discard that takes the last row while the settlement waits for its lock
    /// does not swallow what the replay found.
    ///
    /// The refusal arrives as a `40001` rather than as a digest mismatch, so it
    /// takes the branch that reports a moved group — and a group emptied that way
    /// has nowhere left to record the failures this replay watched happen: the
    /// reaction has no rows, so nothing enumerates it and the drain is long past
    /// the event. The settlement is attempted once more against the empty group.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_discard_that_wins_the_lock_does_not_swallow_the_replay_postgres_test() {
        let (pool, _container) = start_postgres().await;
        // A real event this time: the replay parks a command, and nothing is parked for
        // an event that is not in the log (ADR-0033).
        let event_id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Pinged', \
                 'urn:probe:1', 'Probe', NULL, FALSE)",
        )
        .bind(event_id)
        .execute(&pool)
        .await
        .expect("the event must be written");
        let reaction = ParkedReaction {
            policy_name: POLICY.to_string(),
            global_position: POSITION,
            event_id,
        };
        park(&pool, &reaction, "First").await;

        let runner =
            PolicyRunner::builder(Cqrs::new(crate::PostgresEventStore::new(pool.clone()))).build();
        let before = group_digest(&pool, &reaction)
            .await
            .expect("the digest must be readable");

        // The operator's discard, holding the row's lock: a transaction here
        // because the settlement has to be waiting on it when it commits, which
        // is what turns the refusal into a serialization failure.
        let mut discard = pool.begin().await.expect("the discard must begin");
        sqlx::query("DELETE FROM policy_dead_letters WHERE policy_name = $1")
            .bind(&reaction.policy_name)
            .execute(&mut *discard)
            .await
            .expect("the discard must apply");

        // What the replay found: a command the reaction now dispatches and no
        // row was ever parked for — the one row a retry inserts (ADR-0021).
        let replay = Replay::Ran(vec![ReplayedDispatch {
            identity: DispatchIdentity {
                aggregate_name: "Probe",
                target_stream_id: "urn:probe:2".to_string(),
                command_name: "Second",
                ordinal: 0,
            },
            outcome: Some(Settlement {
                error_kind: "Unavailable".to_string(),
                error_message: "the command the replay found failing".to_string(),
            }),
            claimed: false,
        }]);

        let settling = {
            let reaction = ParkedReaction {
                policy_name: reaction.policy_name.clone(),
                ..reaction
            };
            tokio::spawn(async move { runner.settle(&reaction, before, replay, None).await })
        };

        await_blocked_on_a_row(&pool).await;
        discard.commit().await.expect("the discard must commit");

        let settled = settling
            .await
            .expect("the settling task must not panic")
            .expect("a settlement refused its snapshot must still return an outcome");
        assert!(
            settled.any_still_failing,
            "the reaction is still failing: a command of it just did"
        );

        // `string_agg` rather than a `fetch_all`: `tests/bounded_queries.rs`
        // reviews every `fetch_all` call site in this file, and a test's
        // assertion is not worth an entry in that review.
        let parked: Option<String> = sqlx::query_scalar(
            "SELECT string_agg(command_name, ', ' ORDER BY id) \
             FROM policy_dead_letters WHERE policy_name = $1",
        )
        .bind(&reaction.policy_name)
        .fetch_one(&pool)
        .await
        .expect("the table must be readable");
        assert_eq!(
            parked.as_deref(),
            Some("Second"),
            "the failure the replay found is parked, and the discarded row stays gone"
        );
    }

    /// Wait until something is queued behind a row lock somebody else holds.
    ///
    /// A waiter for a locked row queues on the *holder's transaction id* rather
    /// than on the table (`tuple` while it takes its turn, `transactionid` while
    /// it waits for the holder to end), so neither shows as an ungranted lock on
    /// `policy_dead_letters` itself.
    async fn await_blocked_on_a_row(pool: &PgPool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks \
                  WHERE NOT granted AND locktype IN ('transactionid', 'tuple')",
            )
            .fetch_one(pool)
            .await
            .expect("reading pg_locks must succeed");

            if blocked > 0 {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the settlement never blocked on the delivery's row lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// A command parked after the settlement began is not settled by it.
    ///
    /// The group's locks cannot cover a row nobody has written yet, so what keeps
    /// it out of a later page is the settlement's snapshot. Under the default READ
    /// COMMITTED each page reads a fresh one, and this row — parked by a delivery
    /// with a failure of its own — would be settled from a replay that ran before
    /// it existed.
    #[tokio::test]
    async fn a_page_does_not_see_a_command_parked_after_the_settlement_began_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let reaction = ParkedReaction {
            policy_name: POLICY.to_string(),
            global_position: POSITION,
            event_id: uuid::Uuid::new_v4(),
        };
        park(&pool, &reaction, "First").await;
        park(&pool, &reaction, "Second").await;

        let (mut tx, locked) = begin_settlement(&pool, &reaction)
            .await
            .expect("the settlement must open");
        assert_eq!(locked.rows, 2, "the group the settlement locked");

        // The delivery that arrives while the settlement is walking the group.
        // Its own connection, so it commits without waiting on the locks above —
        // which cover the rows that existed, and this is not one of them.
        park(&pool, &reaction, "Third").await;

        let page = load_parked_page(&mut tx, &reaction, GroupPhase::Naming, 0)
            .await
            .expect("the page must be readable");
        let commands: Vec<Option<&str>> = page
            .iter()
            .map(|row| {
                row.identity
                    .as_ref()
                    .map(|identity| identity.command_name.as_str())
            })
            .collect();

        assert_eq!(
            commands,
            vec![Some("First"), Some("Second")],
            "a settlement settles the group it locked, not what arrived after it"
        );

        drop(tx);
        assert_eq!(
            group_digest(&pool, &reaction)
                .await
                .expect("the digest must be readable")
                .rows,
            3,
            "and the command parked meanwhile is in the table, for the next retry"
        );
    }
}

/// When a Policy's reconciliation is due (funkode-io/replay#269): pure over an injected
/// `now`, so no test waits on a clock.
#[cfg(test)]
mod reconcile_schedule_tests {
    use std::collections::HashSet;
    use std::time::{Duration, Instant};

    use super::{reconcile_phase, startup_window, ReconcileSchedule, DEFAULT_RECONCILE_CADENCE};

    /// The start-up window of a runner polling every five seconds.
    const WINDOW: Duration = Duration::from_secs(15);
    /// A safety-net cadence far wider than the window, as ADR-0030's default is.
    const CADENCE: Duration = Duration::from_secs(300);

    /// The phase is FNV-1a of the name, reduced to the span. A span wider than any
    /// 64-bit hash leaves the hash itself, which pins it to the published FNV-1a test
    /// vectors: a value no compiler release, platform or process can move.
    #[test]
    fn the_phase_is_a_stable_hash_of_the_name() {
        let widest = Duration::from_nanos(u64::MAX);

        assert_eq!(
            reconcile_phase("a", widest),
            Duration::from_nanos(0xaf63_dc4c_8601_ec8c)
        );
        assert_eq!(
            reconcile_phase("foobar", widest),
            Duration::from_nanos(0x8594_4171_f739_67e8)
        );
    }

    #[test]
    fn the_same_name_gets_the_same_phase_every_time() {
        assert_eq!(
            reconcile_phase("billing", WINDOW),
            reconcile_phase("billing", WINDOW)
        );
    }

    #[test]
    fn the_default_safety_net_is_five_minutes() {
        assert_eq!(DEFAULT_RECONCILE_CADENCE, Duration::from_secs(300));
    }

    /// The window is a few polls of the runner's interval.
    #[test]
    fn the_startup_window_is_three_polls() {
        assert_eq!(startup_window(Duration::from_secs(5)), WINDOW);
        assert_eq!(
            startup_window(Duration::MAX),
            Duration::MAX,
            "saturates rather than overflowing"
        );
    }

    /// Several Policies in one runner start together; their first reconciliations are
    /// spread across the window rather than bunched: eight names, and every quarter of
    /// the window holds at least one of them.
    #[test]
    fn different_names_spread_across_the_window() {
        let names = [
            "billing",
            "shipping",
            "notifications",
            "inventory",
            "loyalty",
            "fraud_screening",
            "refunds",
            "invoicing",
        ];

        let phases: Vec<Duration> = names
            .iter()
            .map(|name| reconcile_phase(name, WINDOW))
            .collect();

        assert!(
            phases.iter().all(|phase| *phase < WINDOW),
            "every phase falls within the window: {phases:?}"
        );
        let distinct: HashSet<&Duration> = phases.iter().collect();
        assert_eq!(
            distinct.len(),
            names.len(),
            "every Policy has its own moment"
        );
        let quarters: HashSet<u128> = phases
            .iter()
            .map(|phase| phase.as_nanos() * 4 / WINDOW.as_nanos())
            .collect();
        assert_eq!(
            quarters.len(),
            4,
            "every quarter of the window has a Policy reconciling in it: {phases:?}"
        );
    }

    /// A name whose phase is well inside the window, so "before it" and "at it" are
    /// both moments a load could see.
    const NAME: &str = "billing";

    fn phase() -> Duration {
        let phase = reconcile_phase(NAME, WINDOW);
        assert!(
            phase > Duration::from_millis(1),
            "the name under test has a phase to wait for"
        );
        phase
    }

    /// A Policy just loaded is due on its next poll, until its runner spreads it.
    #[test]
    fn a_loaded_policy_is_due_on_its_next_poll() {
        let schedule = ReconcileSchedule::after_load(CADENCE);

        assert!(schedule.is_due(Instant::now()));
    }

    /// A new leader waits for its phase into the start-up window — not into the
    /// cadence, which may be minutes: that first comparison is how a failover finds the
    /// writes that were in flight (ADR-0030).
    #[test]
    fn a_new_leader_first_reconciles_at_its_phase_within_the_window() {
        let loaded = Instant::now();
        let mut schedule = ReconcileSchedule::after_load(CADENCE);
        schedule.spread(NAME, WINDOW, loaded);

        assert!(!schedule.is_due(loaded), "not on the first poll");
        assert!(!schedule.is_due(loaded + phase() - Duration::from_nanos(1)));
        assert!(schedule.is_due(loaded + phase()), "at its phase");
        assert!(
            schedule.is_due(loaded + WINDOW),
            "within the window, whatever the name and however long the cadence"
        );
    }

    /// A window wider than the cadence is cut to it: spreading never makes the first
    /// comparison later than an ordinary one would be.
    #[test]
    fn a_window_wider_than_the_cadence_is_cut_to_the_cadence() {
        let short = Duration::from_secs(1);
        let loaded = Instant::now();
        let mut schedule = ReconcileSchedule::after_load(short);
        schedule.spread(NAME, WINDOW, loaded);

        assert!(schedule.is_due(loaded + short));
    }

    /// A manual drain is one poll and has to be a whole one: the phase does not apply.
    #[test]
    fn a_forced_reconciliation_is_due_on_the_first_poll() {
        let loaded = Instant::now();
        let mut schedule = ReconcileSchedule::after_load(CADENCE);
        schedule.spread(NAME, WINDOW, loaded);

        schedule.force();

        assert!(schedule.is_due(loaded));
    }

    /// The phase places the first reconciliation only; every later one follows the
    /// cadence from the one before, as it always has.
    #[test]
    fn after_the_first_reconciliation_the_cadence_is_unchanged() {
        let loaded = Instant::now();
        let mut schedule = ReconcileSchedule::after_load(CADENCE);
        schedule.spread(NAME, WINDOW, loaded);
        let first = loaded + phase();

        schedule.reconciled(first);

        assert!(!schedule.is_due(first));
        assert!(!schedule.is_due(first + CADENCE - Duration::from_nanos(1)));
        assert!(schedule.is_due(first + CADENCE));
    }

    /// A forced reconciliation, once done, hands back to the cadence too.
    #[test]
    fn a_forced_reconciliation_hands_back_to_the_cadence() {
        let loaded = Instant::now();
        let mut schedule = ReconcileSchedule::after_load(CADENCE);
        schedule.force();

        schedule.reconciled(loaded);

        assert!(!schedule.is_due(loaded + CADENCE - Duration::from_nanos(1)));
        assert!(schedule.is_due(loaded + CADENCE));
    }
}

/// The online lane ignores a bulk-lane event (funkode-io/replay#301, ADR-0034).
///
/// Each source of the online feed is pinned on its own here — the sweep, both halves of
/// the late-write lookup, the per-stream read and the reconciliation — because each
/// reads the log by its own statement, and a statement that forgot the lane would still
/// pass an end-to-end test that happens to be served by another source.
/// `tests/it/policy_online_ignores_bulk.rs` asserts the same through a running Policy.
#[cfg(test)]
mod bulk_lane_tests {
    use sqlx::PgPool;

    use crate::filters::StreamFilter;

    use super::progress_tests::{start_postgres, streams_behind};
    use super::{
        checkpoint_places, late_tail_page, lookup_late_writes, places_of, read_stream,
        sweep_for_streams, Discovered, LateWriteState, PolicyProgress, Reached, StartAt, Sweep,
        Tail, TrackedStreams,
    };

    const POLICY: &str = "online_lane_under_test";

    /// Write one event to `stream` on `lane` through the store's writer, the statement
    /// every append goes through, and return its id.
    async fn write_on<'c, E>(executor: E, stream: &str, lane: &str) -> uuid::Uuid
    where
        E: sqlx::Executor<'c, Database = sqlx::Postgres>,
    {
        let id = uuid::Uuid::new_v4();
        sqlx::query(
            "SELECT id FROM write_event($1, '{}'::jsonb, '{}'::jsonb, 'Appended', $2, \
             'Probe', NULL, FALSE, $3)",
        )
        .bind(id)
        .bind(stream)
        .bind(lane)
        .fetch_one(executor)
        .await
        .expect("writing an event must succeed");
        id
    }

    async fn append(pool: &PgPool, stream: &str, lane: &str, count: usize) {
        for _ in 0..count {
            write_on(pool, stream, lane).await;
        }
    }

    async fn position_of(pool: &PgPool, id: uuid::Uuid) -> i64 {
        sqlx::query_scalar("SELECT global_position FROM events WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("the event must have a position")
    }

    async fn txid_of(pool: &PgPool, id: uuid::Uuid) -> u64 {
        sqlx::query_scalar::<_, String>("SELECT commit_txid::text FROM events WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("the event must have a transaction id")
            .parse()
            .expect("a transaction id is an unsigned 64-bit value")
    }

    /// Move the Policy's place in `stream` to `to`, as a poll that read up to it would.
    async fn checkpoint(pool: &PgPool, stream: &str, to: i64) {
        let global_position: i64 = sqlx::query_scalar(
            "SELECT global_position FROM events WHERE stream_id = $1 AND stream_seq = $2",
        )
        .bind(stream)
        .bind(to)
        .fetch_one(pool)
        .await
        .expect("the place must hold an event");
        let streams = vec![stream.to_string()];
        let observed = places_of(pool, POLICY, &streams)
            .await
            .expect("reading the place must succeed");
        let reached = Reached {
            stream_id: stream.to_string(),
            seq: to,
            global_position,
        };
        let kept = checkpoint_places(pool, POLICY, &[reached], &observed)
            .await
            .expect("checkpointing must succeed");
        assert!(kept.contains_key(stream), "nothing else writes this place");
    }

    async fn behind(pool: &PgPool) -> Vec<String> {
        streams_behind(pool, POLICY, &TrackedStreams::Every, "", 10)
            .await
            .expect("the reconciliation's comparison must succeed")
    }

    /// A bulk append names no stream to the sweep, and spends none of its budget: a sweep
    /// of one row past a bulk of three still finds the online event after it.
    #[tokio::test]
    async fn a_bulk_event_names_no_stream_to_the_sweep_postgres_test() {
        let (pool, _container) = start_postgres().await;
        append(&pool, "urn:probe:bulk", "bulk", 3).await;
        let online = write_on(&pool, "urn:probe:online", "online").await;
        let online_position = position_of(&pool, online).await;

        let sweep = sweep_for_streams(&pool, 0, 1)
            .await
            .expect("the sweep must succeed");

        assert_eq!(
            sweep.discovered.streams,
            vec!["urn:probe:online".to_string()],
            "the sweep reads past the bulk rows without counting them"
        );
        assert_eq!(sweep.discovered.swept_through, online_position);
    }

    /// A bulk segment's transaction that the sweep saw in progress is looked up once it
    /// ends, as every such transaction is, and nominates nothing.
    #[tokio::test]
    async fn an_ended_bulk_transaction_nominates_nothing_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let mut held = pool.begin().await.expect("starting the held bulk segment");
        let bulk = write_on(&mut *held, "urn:probe:held-bulk", "bulk").await;
        let txid: u64 =
            sqlx::query_scalar::<_, String>("SELECT commit_txid::text FROM events WHERE id = $1")
                .bind(bulk)
                .fetch_one(&mut *held)
                .await
                .expect("the held event must have a transaction id")
                .parse()
                .expect("a transaction id is an unsigned 64-bit value");
        let position: i64 = sqlx::query_scalar("SELECT global_position FROM events WHERE id = $1")
            .bind(bulk)
            .fetch_one(&mut *held)
            .await
            .expect("the held event must have a position");
        append(&pool, "urn:probe:advance-xmax", "online", 1).await;

        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("the sweep must succeed");
        assert!(sweep.in_progress.contains(&txid));
        let late = lookup_late_writes(&pool, &LateWriteState::default(), &sweep, position, 10)
            .await
            .expect("an open transaction is remembered, not read");
        assert!(late.state.unseen.contains(&txid));

        held.commit().await.expect("committing the bulk segment");
        let sweep = sweep_for_streams(&pool, position, 10)
            .await
            .expect("the sweep must succeed");
        let late = lookup_late_writes(&pool, &late.state, &sweep, position, 10)
            .await
            .expect("the ended transaction must be looked up");

        assert!(
            late.streams.is_empty(),
            "a bulk transaction nominates no stream, found {:?}",
            late.streams
        );
        assert!(!late.state.unseen.contains(&txid));
        assert!(
            !late.state.pending.contains_key(&txid),
            "and it is settled, not carried to the next poll"
        );
    }

    /// The tail half of the lookup: an id at the previous snapshot's xmax, below the
    /// sweep's position, is found when it is online and not when it is bulk.
    #[tokio::test]
    async fn the_tail_holds_no_bulk_row_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let bulk = write_on(&pool, "urn:probe:tail-bulk", "bulk").await;
        let txid = txid_of(&pool, bulk).await;
        let position = position_of(&pool, bulk).await;

        let page = late_tail_page(
            &pool,
            &Tail {
                xmax: txid,
                seen_xmax: txid,
                swept_through: position,
                after: None,
            },
            &Sweep {
                full: false,
                discovered: Discovered {
                    streams: Vec::new(),
                    swept_through: position,
                },
                xmax: txid + 1,
                in_progress: Vec::new(),
            },
            10,
        )
        .await
        .expect("the tail query must succeed");

        assert!(
            page.rows.is_empty(),
            "the bulk row is not on the online tail"
        );
        assert!(page.complete);
    }

    /// The per-stream read steps over a bulk event as over a row the filter excludes: it
    /// is returned, so the place can pass it, and it is not delivered — under a filter
    /// that would deliver every other row.
    #[tokio::test]
    async fn the_stream_read_passes_a_bulk_event_without_delivering_it_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let stream = "urn:probe:mixed";
        append(&pool, stream, "online", 1).await;
        append(&pool, stream, "bulk", 1).await;
        append(&pool, stream, "online", 1).await;

        let events = read_stream(&pool, StreamFilter::All, stream, 0, 10)
            .await
            .expect("reading the stream must succeed");

        let read: Vec<(i64, bool)> = events
            .iter()
            .map(|event| (event.stream_seq, event.delivered.is_some()))
            .collect();
        assert_eq!(
            read,
            vec![(1, true), (2, false), (3, true)],
            "every place is read in order, and only the online events are delivered"
        );
    }

    /// A caught-up Policy's reconciliation nominates a stream whose only new events are
    /// bulk once, and settles: once the place has passed them, the stream is behind no
    /// longer.
    #[tokio::test]
    async fn the_reconciliation_nominates_a_bulk_only_stream_once_and_settles_postgres_test() {
        let (pool, _container) = start_postgres().await;
        let stream = "urn:probe:caught-up";
        append(&pool, stream, "online", 2).await;
        PolicyProgress::load(&pool, POLICY, StartAt::Beginning, TrackedStreams::Every)
            .await
            .expect("loading must succeed");
        checkpoint(&pool, stream, 2).await;
        assert!(behind(&pool).await.is_empty(), "the Policy is caught up");

        append(&pool, stream, "bulk", 3).await;

        assert_eq!(
            behind(&pool).await,
            vec![stream.to_string()],
            "the stream's head moved, so the comparison names it"
        );
        let events = read_stream(&pool, StreamFilter::All, stream, 2, 10)
            .await
            .expect("reading the stream must succeed");
        assert!(
            events.iter().all(|event| event.delivered.is_none()),
            "the poll it is read by delivers none of the bulk events"
        );
        let reached = events.last().expect("the bulk events are read").stream_seq;
        assert_eq!(reached, 5);
        checkpoint(&pool, stream, reached).await;

        assert!(
            behind(&pool).await.is_empty(),
            "and once its place has passed them, the stream is not nominated again"
        );
    }
}
