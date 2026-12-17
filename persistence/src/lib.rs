mod aggregate_version;
mod command_middleware;
mod cqrs;
mod error;
mod filters;
mod infrastructure;
mod inline_projection;
mod lock_wait;
mod persisted_event;
mod policy;
mod policy_frontier;
mod policy_liveness;
mod policy_narration;
mod policy_runner;
mod policy_status;
mod query;
mod store;
mod stream_scope;

pub use aggregate_version::AggregateVersion;
pub use command_middleware::{
    Causation, CommandContext, CommandContextMut, CommandMiddleware, Next, Outcome,
};
pub use cqrs::Cqrs;
pub use error::{concurrency_error, db_error, deser_error, ser_error};
pub use filters::StreamFilter;
pub use infrastructure::{
    BuildPlan, DeletedStreams, InMemoryEventStore, OwedEvents, PlannedAction, PlannedProjection,
    PostgresEventStore, PostgresEventStoreBuilder, PostgresInlineProjection, RestoreReport,
    RetiredProjection,
};
pub use inline_projection::InlineProjection;
pub use persisted_event::PersistedEvent;
// The rule itself lives in the core crate (ADR-0027); re-exported here permanently so a
// consumer of the runner has one import and the runner's docs stay self-contained.
pub use policy::{Lanes, PolicySettings, StartAt};
pub use policy_liveness::{Liveness, WorkerLiveness};
pub use policy_runner::{
    DeadLetterDiscard, DeadLetterRetry, DeadLetterRetrySummary, Escalation, EscalationReason,
    PolicyRunner, PolicyRunnerBuilder, PolicyRunnerDaemon, StoppedWorker, WorkerSupervision,
    ESCALATION_EXIT_CODE, HEARTBEAT_CADENCE, HEARTBEAT_MIN_CADENCE, PANIC_ERROR_KIND,
    REPLAY_NOTIFY_CHANNEL, TIMEOUT_ERROR_KIND,
};
pub use policy_status::{
    DeadLetter, DeadLetterFilter, PolicyCondition, PolicyStatus, PolicyStatusStore,
};
pub use query::Query;
pub use replay::{AggregatePolicy, Dispatch, ObservedEvent, Policy, TargetedCommand};
pub use store::{
    CommitGate, CompactionOutcome, EventSink, EventStore, NoSink, OpenGate, StreamHead,
};
pub use stream_scope::StreamScope;

/// Convenience re-exports of the most commonly used types and traits across
/// `replay`, `replay_macros`, and `replay_persistence`.
///
/// A single glob import brings everything into scope:
///
/// ```rust,ignore
/// use replay_persistence::prelude::*;
/// ```
pub mod prelude {
    // Core traits from es-replay
    pub use replay::{
        Aggregate, Compactable, Error, Event, EventStream, Result, ScopedUrn, WithId,
    };

    // Macros from es-replay-macros
    pub use replay_macros::{define_aggregate, query_events, Event as EventDerive, Urn};

    // Persistence types from this crate
    pub use super::{
        AggregateVersion, CommandContext, CommandMiddleware, CommitGate, CompactionOutcome, Cqrs,
        DeadLetter, DeadLetterDiscard, DeadLetterFilter, DeadLetterRetry, DeadLetterRetrySummary,
        DeletedStreams, Dispatch, Escalation, EscalationReason, EventSink, EventStore,
        InMemoryEventStore, InlineProjection, Lanes, Liveness, Next, NoSink, ObservedEvent,
        OpenGate, PersistedEvent, Policy, PolicyCondition, PolicyRunner, PolicyRunnerBuilder,
        PolicyRunnerDaemon, PolicySettings, PolicyStatus, PolicyStatusStore, PostgresEventStore,
        PostgresEventStoreBuilder, PostgresInlineProjection, Query, StartAt, StoppedWorker,
        StreamFilter, StreamScope, WorkerLiveness, WorkerSupervision,
    };
}
