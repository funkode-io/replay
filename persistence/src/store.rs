use std::future::Future;

use futures::stream;
use futures::{TryStream, TryStreamExt};

use replay::{Compactable, Event};
use urn::Urn;

use super::{AggregateVersion, PersistedEvent};
use crate::Next;

pub trait EventSink<E: Event>: Send {
    /// The last event already folded by this sink. For a versioned append the store
    /// verifies this identity too, since a rewrite can reuse a version number.
    fn expected_head_id(&self) -> Option<uuid::Uuid> {
        None
    }

    fn on_event(&mut self, event: &PersistedEvent<E>);
}

impl<E, F> EventSink<E> for F
where
    E: Event,
    F: FnMut(&PersistedEvent<E>) + Send,
{
    fn on_event(&mut self, event: &PersistedEvent<E>) {
        self(event);
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoSink;

impl<E: Event> EventSink<E> for NoSink {
    fn on_event(&mut self, _event: &PersistedEvent<E>) {}
}

/// The [commit gate] of one append: asked once, after the events and every inline
/// projection write are in place and immediately before the commit, whether to commit.
///
/// A store commits only on [`Next::Continue`] and rolls the whole append back on anything
/// else, returning [`Next::into_result`]'s error. [`Cqrs`](crate::Cqrs) passes a gate that
/// runs every [command middleware](crate::CommandMiddleware)'s `before_commit`; every other
/// append passes [`OpenGate`]
/// ([ADR-0035](https://github.com/funkode-io/replay/blob/main/docs/adr/0035-a-command-passes-through-middleware-before-it-runs-and-before-it-commits.md)).
///
/// Any `FnOnce() -> impl Future<Output = Next>` is a gate.
///
/// [commit gate]: https://github.com/funkode-io/replay/blob/main/CONTEXT.md#commit-gate
pub trait CommitGate: Send {
    /// Whether the append may commit. A store calls it at most once per append.
    fn check(self) -> impl Future<Output = Next> + Send;

    /// Whether this gate continues without asking anything, as [`OpenGate`] does.
    ///
    /// A store may then skip what it does to close the gap between the check and the
    /// commit: the Postgres store takes its in-flight lock only for a gate that answers
    /// `false`, so a direct append, or a [`Cqrs`](crate::Cqrs) without middleware, never
    /// waits for [`await_in_flight_commits`](crate::PostgresEventStore::await_in_flight_commits).
    /// The default is `false`, which is always safe; answer `true` only for a gate whose
    /// answer cannot change.
    fn always_continues(&self) -> bool {
        false
    }
}

impl<F, Fut> CommitGate for F
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Next> + Send,
{
    fn check(self) -> impl Future<Output = Next> + Send {
        self()
    }
}

/// The commit gate that always continues: what a direct append, a compaction, a stream
/// deletion, a rebuild and a catch-up pass, so no command middleware runs on them.
#[derive(Clone, Copy, Debug, Default)]
pub struct OpenGate;

impl CommitGate for OpenGate {
    fn check(self) -> impl Future<Output = Next> + Send {
        std::future::ready(Next::Continue)
    }

    fn always_continues(&self) -> bool {
        true
    }
}

/// The last live event. Its id distinguishes equal versions across a rewrite or recreation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamHead {
    pub version: i64,
    pub event: Option<uuid::Uuid>,
}

impl StreamHead {
    pub(crate) fn of<E>(event: &PersistedEvent<E>) -> Self {
        Self {
            version: event.version,
            event: Some(event.id),
        }
    }
}

pub trait EventStore: Send + Sync {
    /// The current live head, or version zero and no event for an empty stream.
    fn stream_head<S: replay::EventStream>(
        &self,
        id: &S::StreamId,
    ) -> impl Future<Output = Result<StreamHead, replay::Error>> + Send {
        self.stream_events_by_stream_id::<S>(id, AggregateVersion::Latest, None, None)
            .try_fold(StreamHead::default(), |_, event| {
                std::future::ready(Ok(StreamHead::of(&event)))
            })
    }

    /// Append the events `domain_events` yields to `stream_id`, all or nothing.
    ///
    /// With an expected version, compare both the version and any
    /// [head id](EventSink::expected_head_id) under the write lock. Return
    /// [`crate::concurrency_error`] on a mismatch.
    ///
    /// `sink` sees each event as it is appended. `gate` is the append's [`CommitGate`]: the
    /// store asks it once, after every event and every inline projection write is in
    /// place and immediately before the commit, and commits only on [`Next::Continue`];
    /// anything else rolls the append back, inline projection writes included, and
    /// returns [`Next::into_result`]'s error. A direct append passes [`OpenGate`].
    #[allow(clippy::too_many_arguments)]
    fn store_events_stream<S, ES, Sink, Gate>(
        &self,
        stream_id: &S::StreamId,
        stream_type: String,
        metadata: replay::Metadata,
        domain_events: ES,
        expected_version: Option<i64>,
        sink: Sink,
        gate: Gate,
    ) -> impl Future<Output = Result<(), replay::Error>> + Send
    where
        S: replay::EventStream,
        ES: TryStream<Ok = S::Event, Error = replay::Error> + Send,
        Sink: EventSink<S::Event> + Send,
        Gate: CommitGate;

    /// Append `domain_events` to `stream_id`, all or nothing: a direct append, which
    /// passes [`OpenGate`] and so runs no command middleware.
    fn store_events<S: replay::EventStream>(
        &self,
        stream_id: &S::StreamId,
        stream_type: String,
        metadata: replay::Metadata,
        domain_events: &[S::Event],
        expected_version: Option<i64>,
    ) -> impl Future<Output = Result<(), replay::Error>> + Send {
        let domain_events = stream::iter(domain_events.iter().cloned().map(Ok::<_, replay::Error>));
        self.store_events_stream::<S, _, _, _>(
            stream_id,
            stream_type,
            metadata,
            domain_events,
            expected_version,
            NoSink,
            OpenGate,
        )
    }

    /// Stream the events matching `filter`, in append order — `global_position` on Postgres,
    /// insertion order in memory, never `created`
    /// (`docs/adr/0018-every-event-read-is-ordered-by-global-position.md`). A filter on
    /// `created` selects which events are returned; it does not order them.
    fn stream_events<E: Event>(
        &self,
        filter: crate::StreamFilter,
    ) -> impl TryStream<Ok = PersistedEvent<E>, Error = replay::Error> + Send;

    /// Stream the events for a specific aggregate stream, optionally scoped to a particular
    /// compaction version.
    ///
    /// - `aggregate_version`: `Latest` loads the current (non-archived) events; `Version(n)`
    ///   loads the events that were archived during the nth compaction run.
    /// - `at_stream_version`: inclusive upper bound on the event sequence number
    ///   (events with version ≤ n are included; use for time-travel reads).
    /// - `at_timestamp`: inclusive upper bound on the event creation timestamp
    ///   (events created at or before the given instant are included).
    fn stream_events_by_stream_id<S: replay::EventStream>(
        &self,
        stream_id: &S::StreamId,
        aggregate_version: AggregateVersion,
        at_stream_version: Option<i64>,
        at_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    ) -> impl TryStream<Ok = PersistedEvent<S::Event>, Error = replay::Error> + Send {
        let filter = crate::StreamFilter::WithStreamId(stream_id.clone().into())
            .and_aggregate_version(aggregate_version.as_option())
            .and_at_stream_version_optional(at_stream_version)
            .and_at_timestamp_optional(at_timestamp);

        self.stream_events::<S::Event>(filter)
    }

    /// Compact the event stream for an aggregate.
    ///
    /// The method performs the following steps atomically (where the store supports it):
    ///
    /// 1. Determines the next archive version number (max existing archive version + 1, starting
    ///    at 1 for the first compaction).
    /// 2. Copies all current events (those with no aggregate version tag) for the given aggregate
    ///    into the new archive version.
    /// 3. Removes all current (un-versioned) events for the aggregate from the live stream.
    /// 4. Calls [`Compactable::compacted_events`] on the aggregate, passing the current live
    ///    events, to obtain the minimal event set.
    /// 5. Persists the compacted events as the new current event stream (no version tag).
    ///
    /// Whether the given stream has changed since it was last compacted.
    ///
    /// Returns `true` when at least one event has been appended past the stream's
    /// compaction watermark (`streams.last_compacted_version`) — including a stream
    /// that has never been compacted but has events. A blanket maintenance job uses
    /// this as a cheap pre-check to skip [`compact`](EventStore::compact) entirely
    /// for unchanged streams, avoiding the transaction, lock, and fold:
    ///
    /// ```rust,ignore
    /// if store.needs_compaction(&stream_id).await? {
    ///     store.compact(&aggregate, metadata).await?;
    /// }
    /// ```
    ///
    /// The check takes **no lock**: the race against a concurrent append is benign
    /// because compaction is best-effort idempotent maintenance — an append landing
    /// just after a `false` read is simply picked up on the next cycle. A stream that
    /// does not exist reports `false` (nothing to compact).
    fn needs_compaction(
        &self,
        stream_id: &Urn,
    ) -> impl Future<Output = Result<bool, replay::Error>> + Send;

    /// The store seam behind
    /// [`Cqrs::streams_needing_compaction`](crate::Cqrs::streams_needing_compaction):
    /// one page of the streams of type `stream_type` within `scope` that
    /// [`needs_compaction`](EventStore::needs_compaction) would answer `true` for.
    ///
    /// Consumers read through the `Cqrs` stream, not this method: the public API is
    /// stream-first, and the library rather than the consumer picks how a long read is
    /// chunked (`docs/adr/0029-the-public-api-is-stream-first.md`). A store implements it
    /// so that stream has something to page over.
    ///
    /// It applies the same watermark test as `needs_compaction`, `version > last_compacted_version` (never compacted counts as
    /// `0`), so a stream whose last compaction was `Skipped` is not returned until a new
    /// event is appended.
    ///
    /// An implementation returns keyset pages in the store's stream-id order, consistent
    /// with its own `>` on ids: the first page starts at `after: None`, the next strictly
    /// after the last id of the previous one, and a page shorter than `limit` is the
    /// last. The page is a `Vec` because its length is bounded by `limit`, never by the
    /// number of matching streams; an implementation must not buffer more than that.
    ///
    /// `scope` selects by stream id only (see [`StreamScope`](crate::StreamScope) for why
    /// it is not a [`StreamFilter`](crate::StreamFilter)). Like `needs_compaction`, the
    /// read takes no lock: a stream appended to just after it was read is picked up by
    /// the next compaction pass.
    fn streams_needing_compaction_page(
        &self,
        stream_type: &str,
        scope: &crate::StreamScope,
        after: Option<&Urn>,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<Urn>, replay::Error>> + Send;

    /// Compacts the aggregate's live stream and reports the outcome as a
    /// [`CompactionOutcome`]: `Compacted { archive_version }` (the archive version
    /// created, starting at `1`) when events were folded and archived, or `Skipped`
    /// when the aggregate reports the stream is already minimal
    /// ([`replay::Compaction::AlreadyCompacted`]) — nothing is written, but the
    /// compaction watermark is still advanced. Callers must match on both variants.
    fn compact<A>(
        &self,
        aggregate: &A,
        metadata: replay::Metadata,
    ) -> impl Future<Output = Result<CompactionOutcome, replay::Error>> + Send
    where
        A: replay::Aggregate + Compactable + Sync;
}

/// The outcome of [`EventStore::compact`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionOutcome {
    /// The stream was compacted; carries the archive version created (starting at 1).
    Compacted { archive_version: i32 },
    /// Nothing was written — the aggregate reported the live stream already minimal
    /// ([`replay::Compaction::AlreadyCompacted`]). The compaction watermark is still advanced so the
    /// stream is skipped by [`EventStore::needs_compaction`] until a new event is appended.
    Skipped,
}
