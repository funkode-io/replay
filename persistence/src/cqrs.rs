use std::sync::Arc;

use futures::{Stream, StreamExt, TryStreamExt};

use replay::{Aggregate, Event};
use urn::Urn;

use super::{AggregateVersion, CompactionOutcome, EventStore, PersistedEvent, PostgresEventStore};
use crate::{
    CommandContext, CommandContextMut, CommandMiddleware, CommitGate, Next, Outcome, StreamHead,
};

/// An aggregate kept between commands, and the head of its stream its state is at.
pub(crate) struct Loaded<A> {
    aggregate: A,
    head: StreamHead,
}

impl<A: Aggregate> crate::EventSink<A::Event> for &mut Loaded<A> {
    fn expected_head_id(&self) -> Option<uuid::Uuid> {
        self.head.event
    }

    fn on_event(&mut self, event: &PersistedEvent<A::Event>) {
        self.head = StreamHead::of(event);
        self.aggregate.apply(event.data.clone());
    }
}

enum Append<'a, ES> {
    Online(&'a ES),
    Bulk(&'a PostgresEventStore),
}

enum Execution {
    Direct(Option<i64>),
    Policy,
}

enum Attempt<E> {
    Committed,
    NoWrite(Result<(), E>),
    Stale(replay::Error),
}

fn is_business_refusal(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<replay::Error>() {
            return error.kind() == replay::ErrorKind::BusinessRuleViolation;
        }
        cause = error.source();
    }
    false
}

impl<ES: EventStore> Append<'_, ES> {
    async fn decide_and_append<A: Aggregate>(
        &self,
        id: &A::StreamId,
        loaded: &mut Loaded<A>,
        command: &A::Command,
        services: &A::Services,
        metadata: replay::Metadata,
        gate: &MiddlewareGate,
    ) -> Result<Attempt<A::Error>, A::Error>
    where
        A::Event: 'static,
        A::Error: 'static,
    {
        let events = match loaded.aggregate.handle_stream(command, services).await {
            Ok(events) => events,
            Err(error) => return Ok(Attempt::NoWrite(Err(error))),
        };
        let mut producer_error = None;
        let events = events.map_err(|error| {
            producer_error = Some(error);
            replay::Error::internal("aggregate event producer failed")
        });

        let head = loaded.head;
        let expected = Some(head.version);
        let result = match self {
            Self::Online(store) => {
                store
                    .store_events_stream::<A, _, _, _>(
                        id,
                        A::stream_type(),
                        metadata,
                        events,
                        expected,
                        &mut *loaded,
                        gate.clone(),
                    )
                    .await
            }
            Self::Bulk(store) => {
                store
                    .store_bulk_events_stream::<A, _, _, _>(
                        id,
                        A::stream_type(),
                        metadata,
                        events,
                        expected,
                        &mut *loaded,
                        gate.clone(),
                    )
                    .await
            }
        };

        let staged = head != loaded.head;
        let may_have_committed_segments = staged && matches!(self, Self::Bulk(_));
        if let Some(error) = producer_error {
            if may_have_committed_segments {
                return Err(error);
            }
            return Ok(Attempt::NoWrite(Err(error)));
        }
        match result {
            Ok(()) if staged => Ok(Attempt::Committed),
            Ok(()) => Ok(Attempt::NoWrite(Ok(()))),
            Err(error)
                if gate.stopped.load(std::sync::atomic::Ordering::SeqCst)
                    || may_have_committed_segments =>
            {
                Err(error.into())
            }
            Err(error) if crate::error::is_version_conflict(&error) => Ok(Attempt::Stale(error)),
            Err(error) => Err(error.into()),
        }
    }
}

/// The commit gate `Cqrs` hands every append it makes for a command: each middleware's
/// `before_commit`, in registration order, on the context `before` left; the first that
/// does not continue has the last word, and a `Busy` reason is kept for `after`
/// (ADR-0035). Owned, so a command's append can carry it into the store whatever the path
/// — online, bulk, or a bulk worker's grouped dispatch. A clone shares the context and
/// what the gate answered, so a bulk append asks one clone per segment.
#[derive(Clone)]
pub(crate) struct MiddlewareGate {
    middlewares: Arc<[Arc<dyn CommandMiddleware>]>,
    /// `None` when no middleware is registered: the gate always continues.
    context: Option<Arc<CommandContext>>,
    busy: Arc<std::sync::OnceLock<String>>,
    /// Set when a middleware did not continue: the gate's answer is the outcome.
    stopped: Arc<std::sync::atomic::AtomicBool>,
}

impl MiddlewareGate {
    /// The gate of a `Cqrs` with no middleware.
    fn open() -> Self {
        Self {
            middlewares: Arc::new([]),
            context: None,
            busy: Arc::default(),
            stopped: Arc::default(),
        }
    }
}

impl CommitGate for MiddlewareGate {
    async fn check(self) -> Next {
        let Some(context) = self.context else {
            return Next::Continue;
        };
        for middleware in self.middlewares.iter() {
            match middleware.before_commit(&context).await {
                Next::Continue => {}
                Next::Busy(reason) => {
                    let _ = self.busy.set(reason.clone());
                    self.stopped
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    return Next::Busy(reason);
                }
                stop => {
                    self.stopped
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    return stop;
                }
            }
        }
        Next::Continue
    }

    /// Open without middleware, so a store takes no in-flight lock for it.
    fn always_continues(&self) -> bool {
        self.context.is_none()
    }
}

/// Built-in default for [`Cqrs::compaction_chunk_size`].
const DEFAULT_COMPACTION_CHUNK_SIZE: u32 = 100;

pub struct Cqrs<ES: EventStore> {
    store: Arc<ES>,
    /// How many stream ids [`Cqrs::streams_needing_compaction`] reads per store query.
    compaction_chunk_size: u32,
    /// The command middleware chain, in registration order. Shared by every clone, and
    /// bounded by how many middlewares the consumer registers, not by any data.
    middlewares: Arc<[Arc<dyn CommandMiddleware>]>,
}

/// A clone shares the store and the middleware chain, so it needs no `ES: Clone`.
impl<ES: EventStore> Clone for Cqrs<ES> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            compaction_chunk_size: self.compaction_chunk_size,
            middlewares: Arc::clone(&self.middlewares),
        }
    }
}

impl<ES: EventStore> Cqrs<ES> {
    pub fn new(event_store: ES) -> Self {
        Self {
            store: Arc::new(event_store),
            compaction_chunk_size: DEFAULT_COMPACTION_CHUNK_SIZE,
            middlewares: Arc::new([]),
        }
    }

    /// Register a command middleware, after every one registered before it.
    ///
    /// Every command [`execute`](Self::execute) runs — an application's call and a
    /// Policy dispatch alike — passes through each middleware in registration order
    /// (ADR-0035). Clones of this `Cqrs` made afterwards share the chain. A `Cqrs` with
    /// no middleware behaves as if the feature did not exist.
    pub fn with_middleware<M: CommandMiddleware + 'static>(mut self, middleware: M) -> Self {
        let mut chain = self.middlewares.to_vec();
        chain.push(Arc::new(middleware));
        self.middlewares = chain.into();
        self
    }

    /// Cap how many stream ids [`streams_needing_compaction`](Self::streams_needing_compaction)
    /// reads per store query (the `LIMIT` of each
    /// [`EventStore::streams_needing_compaction_page`](crate::EventStore::streams_needing_compaction_page)).
    ///
    /// It bounds the ids held at once and how long one query runs; the consumer still
    /// sees one stream and decides how much of it to read. Defaults to 100. Values below
    /// 1 are clamped to 1, so every query makes progress.
    pub fn compaction_chunk_size(mut self, ids: u32) -> Self {
        self.compaction_chunk_size = ids.max(1);
        self
    }

    /// Shared handle to the underlying event store.
    pub(crate) fn store(&self) -> &Arc<ES> {
        &self.store
    }

    /// Reconstruct an aggregate from its persisted event stream.
    ///
    /// - `aggregate_version`: choose which snapshot of the stream to load.  Use
    ///   [`AggregateVersion::Latest`] (the default) to replay the current event stream; use
    ///   [`AggregateVersion::Version`]`(n)` to inspect a specific archived compaction version.
    /// - `at_stream_version`: optional inclusive upper bound on the event sequence number
    ///   (events with version ≤ n are included).  Use this for time-travel reads.
    /// - `at_timestamp`: optional inclusive upper bound on the event creation timestamp
    ///   (events created at or before the given instant are included).
    pub async fn fetch_aggregate_at<A: Aggregate + Sync>(
        &self,
        id: &A::StreamId,
        aggregate_version: AggregateVersion,
        at_stream_version: Option<i64>,
        at_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<A, A::Error> {
        Ok(self
            .load::<A>(id, aggregate_version, at_stream_version, at_timestamp)
            .await?
            .aggregate)
    }

    async fn load<A: Aggregate>(
        &self,
        id: &A::StreamId,
        aggregate_version: AggregateVersion,
        at_stream_version: Option<i64>,
        at_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<Loaded<A>, A::Error> {
        let events = self.store.stream_events_by_stream_id::<A>(
            id,
            aggregate_version,
            at_stream_version,
            at_timestamp,
        );
        let mut aggregate = A::with_id(id.clone());
        let mut head = StreamHead::default();
        let mut events = std::pin::pin!(events.into_stream());
        while let Some(event) = events.try_next().await? {
            head = StreamHead::of(&event);
            aggregate.apply(event.into_data());
        }
        Ok(Loaded { aggregate, head })
    }

    /// Reconstruct an aggregate at its latest state.
    ///
    /// This is a convenience wrapper around [`Self::fetch_aggregate_at`] that
    /// always replays the current (latest) event stream without any stream-version
    /// or timestamp upper bound.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let account = cqrs.fetch_aggregate::<BankAccountAggregate>(&account_id).await?;
    /// println!("balance: {}", account.balance);
    /// ```
    pub async fn fetch_aggregate<A: Aggregate + Sync>(
        &self,
        id: &A::StreamId,
    ) -> Result<A, A::Error> {
        self.fetch_aggregate_at(id, AggregateVersion::Latest, None, None)
            .await
    }

    /// Run `command` against the aggregate at `id` and append the events it produces.
    ///
    /// With `None`, a concurrent write triggers one fresh load and a second decision.
    /// `Some(version)` requires that exact head and never retries. Both decisions
    /// borrow the same command. A streaming handler must reopen its input per decision.
    ///
    /// Each registered [command middleware](Self::with_middleware) runs its `before`
    /// first, in registration order. The first that does not answer
    /// [`Next::Continue`] stops the command — nothing is loaded, handled or appended,
    /// and later middlewares do not run: [`Next::Busy`] reaches the caller as a
    /// `replay::Error` of kind [`Busy`](replay::ErrorKind::Busy) carrying its reason,
    /// [`Next::Error`] as the error it carries. Metadata a middleware adds is carried by
    /// the appended events; a middleware can change nothing else about the command.
    ///
    /// Once the command has finished, each middleware whose `before` answered `Continue`
    /// runs its `after`, in reverse registration order, with the [`Outcome`]: committed,
    /// busy with the reason, or failed with the error this call returns. A middleware that
    /// stopped the command in `before`, and every one after it, runs no `after`; a refusal
    /// at the commit gate leaves every middleware's `after` to run. `after` only
    /// observes: what it does never changes what this call returns.
    ///
    /// Each middleware's `before_commit` then runs at the append's commit gate, in
    /// registration order, after the events and every inline projection write are in
    /// place: the first that does not continue rolls the whole append back and reaches the
    /// caller the same way.
    pub async fn execute<A: Aggregate>(
        &self,
        id: &A::StreamId,
        metadata: replay::Metadata,
        command: A::Command,
        services: &A::Services,
        expected_version: Option<i64>,
    ) -> Result<A, A::Error>
    where
        A::Event: 'static,
        A::Error: 'static,
    {
        self.execute_loaded::<A>(
            id,
            metadata,
            &command,
            services,
            Execution::Direct(expected_version),
            None,
            Append::Online(&self.store),
        )
        .await
        .map(|loaded| loaded.aggregate)
    }

    pub(crate) async fn execute_policy<A: Aggregate>(
        &self,
        cached: &mut Option<Loaded<A>>,
        id: &A::StreamId,
        metadata: replay::Metadata,
        command: &A::Command,
        services: &A::Services,
    ) -> Result<(), A::Error>
    where
        A::Event: 'static,
        A::Error: 'static,
    {
        let previous = cached.take();
        let loaded = self
            .execute_loaded::<A>(
                id,
                metadata,
                command,
                services,
                Execution::Policy,
                previous,
                Append::Online(&self.store),
            )
            .await?;
        *cached = Some(loaded);
        Ok(())
    }

    /// Pass a command through the middleware chain around `command`, which does the
    /// work with the metadata the middlewares leave and appends behind the
    /// [`MiddlewareGate`] it is handed: what [`execute`](Self::execute) documents, shared
    /// by every way a command is executed.
    async fn through_middleware<A, T, F, Fut>(
        &self,
        id: &A::StreamId,
        metadata: replay::Metadata,
        command: F,
    ) -> Result<T, A::Error>
    where
        A: Aggregate,
        A::Error: 'static,
        F: FnOnce(replay::Metadata, MiddlewareGate) -> Fut,
        Fut: std::future::Future<Output = Result<T, A::Error>>,
    {
        if self.middlewares.is_empty() {
            return command(metadata, MiddlewareGate::open()).await;
        }

        let mut context = CommandContext::new::<A>(id, metadata);
        // How many middlewares answered `Continue`: the ones whose `after` runs.
        let mut continued = 0;
        // The reason a middleware gave when it answered `Busy`, in `before` or at the gate.
        let mut busy = None;

        let result = 'command: {
            for middleware in self.middlewares.iter() {
                // The handle lets `before` change the metadata, through its checked
                // setters, and nothing else: the command's identity and causation stay
                // as they arrived.
                match middleware
                    .before(CommandContextMut::new(&mut context))
                    .await
                {
                    Next::Continue => continued += 1,
                    Next::Busy(reason) => {
                        let error = replay::Error::busy(reason.clone())
                            .with_operation("execute")
                            .with_context("stream_id", context.stream_id())
                            .with_context("command", context.command_type());
                        busy = Some(reason);
                        break 'command Err(A::Error::from(error));
                    }
                    Next::Error(error) => break 'command Err(A::Error::from(error)),
                }
            }
            let gate = MiddlewareGate {
                middlewares: Arc::clone(&self.middlewares),
                // The context `before` left, owned by the gate so the append can hold it.
                context: Some(Arc::new(context.clone())),
                busy: Arc::default(),
                stopped: Arc::default(),
            };
            let gate_busy = Arc::clone(&gate.busy);
            let result = command(context.metadata().clone(), gate).await;
            // A `Busy` at the commit gate is as busy as one in `before`.
            busy = busy.or_else(|| gate_busy.get().cloned());
            result
        };

        let outcome = match (&result, &busy) {
            (Ok(_), _) => Outcome::Committed,
            (Err(_), Some(reason)) => Outcome::Busy(reason),
            (Err(error), None) => Outcome::Failed(error),
        };
        for middleware in self.middlewares[..continued].iter().rev() {
            middleware.after(&context, &outcome).await;
        }

        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_loaded<A: Aggregate>(
        &self,
        id: &A::StreamId,
        metadata: replay::Metadata,
        command: &A::Command,
        services: &A::Services,
        execution: Execution,
        cached: Option<Loaded<A>>,
        append: Append<'_, ES>,
    ) -> Result<Loaded<A>, A::Error>
    where
        A::Event: 'static,
        A::Error: 'static,
    {
        self.through_middleware::<A, _, _, _>(id, metadata, |metadata, gate| async move {
            let mut loaded = match cached {
                Some(loaded)
                    if loaded.aggregate.get_id() == id
                        && self.store.stream_head::<A>(id).await? == loaded.head =>
                {
                    loaded
                }
                _ => {
                    self.load::<A>(id, AggregateVersion::Latest, None, None)
                        .await?
                }
            };
            if let Execution::Direct(Some(expected)) = execution {
                if loaded.head.version != expected {
                    return Err(crate::concurrency_error(
                        id.clone().into(),
                        expected,
                        loaded.head.version,
                    )
                    .into());
                }
            }

            let mut retry = matches!(execution, Execution::Direct(None));
            loop {
                let head = loaded.head;
                let attempt = append
                    .decide_and_append(id, &mut loaded, command, services, metadata.clone(), &gate)
                    .await?;
                let conflict = match attempt {
                    Attempt::Committed => return Ok(loaded),
                    Attempt::Stale(error) => error,
                    Attempt::NoWrite(Err(error)) if !is_business_refusal(&error) => {
                        return Err(error)
                    }
                    Attempt::NoWrite(decision) => {
                        let now = self.store.stream_head::<A>(id).await?;
                        if now == head {
                            decision?;
                            return Ok(loaded);
                        }
                        crate::concurrency_error(id.clone().into(), head.version, now.version)
                    }
                };
                if !retry {
                    return Err(conflict.into());
                }
                retry = false;
                loaded = self
                    .load::<A>(id, AggregateVersion::Latest, None, None)
                    .await?;
            }
        })
        .await
    }

    /// Compact the event stream for an aggregate.
    ///
    /// Archives the current full history under a new version number, then replaces
    /// the live stream with the minimal set of events returned by
    /// [`Compactable::compacted_events`](replay::Compactable::compacted_events).  Returns a [`CompactionOutcome`]:
    /// `Compacted { archive_version }` (starting at `1` for the first compaction), or
    /// `Skipped` when the aggregate reports the stream is already minimal
    /// ([`replay::Compaction::AlreadyCompacted`]) — in which case nothing is written but the
    /// compaction watermark is still advanced.
    ///
    /// See [`EventStore::compact`] for the full description of the algorithm.
    pub async fn compact<A>(
        &self,
        aggregate: &A,
        metadata: replay::Metadata,
    ) -> Result<CompactionOutcome, replay::Error>
    where
        A: replay::Aggregate + replay::Compactable + Sync,
    {
        match self.store.compact(aggregate, metadata.clone()).await {
            Err(error) if crate::error::is_version_conflict(&error) => {
                self.store.compact(aggregate, metadata).await
            }
            outcome => outcome,
        }
    }

    /// Whether `id`'s stream has changed since it was last compacted.
    ///
    /// Cheap pre-check for a blanket compaction job: skip [`compact`](Self::compact)
    /// when this returns `false`, avoiding the transaction, lock, and fold for an
    /// unchanged stream. See [`EventStore::needs_compaction`](crate::EventStore::needs_compaction).
    pub async fn needs_compaction<A>(&self, id: &A::StreamId) -> Result<bool, replay::Error>
    where
        A: replay::Aggregate,
    {
        let stream_id: Urn = id.clone().into();
        self.store.needs_compaction(&stream_id).await
    }

    /// Every stream of aggregate `A` within `scope` that
    /// [`needs_compaction`](Self::needs_compaction) would answer `true` for, in stream-id
    /// order, starting after `after` (`None` for the beginning).
    ///
    /// The batch form of the pre-check, for a compaction pass over a whole scope — for
    /// example every stream of one tenant, `StreamScope::within(&tenant)`:
    ///
    /// ```rust,ignore
    /// let due = cqrs.streams_needing_compaction::<Account>(StreamScope::within(&tenant), None);
    /// futures::pin_mut!(due);
    /// while let Some(id) = due.try_next().await? {
    ///     let account = cqrs.fetch_aggregate::<Account>(&id).await?;
    ///     cqrs.compact(&account, metadata.clone()).await?;
    /// }
    /// ```
    ///
    /// Same watermark as `needs_compaction`, so a stream whose compaction was `Skipped`
    /// drops out of the next pass until a new event is appended. The stream reads in
    /// short keyset chunks of [`compaction_chunk_size`](Self::compaction_chunk_size) ids
    /// rather than through one long query, so a pass that holds it for minutes holds no connection or snapshot between chunks
    /// (`docs/adr/0029-the-public-api-is-stream-first.md`); a caller that cannot hold it
    /// across requests resumes with `after` set to the last id it saw, and takes a page
    /// with `.take(n)`. `scope` selects by stream id only; see [`crate::StreamScope`].
    pub fn streams_needing_compaction<A>(
        &self,
        scope: crate::StreamScope,
        after: Option<A::StreamId>,
    ) -> impl Stream<Item = Result<A::StreamId, replay::Error>> + Send
    where
        A: replay::Aggregate,
    {
        struct Pass<ES> {
            store: Arc<ES>,
            stream_type: String,
            scope: crate::StreamScope,
            cursor: Option<Urn>,
            // Bounded by `chunk_size`: one store page at a time, never the whole scope.
            chunk: std::vec::IntoIter<Urn>,
            last_chunk: bool,
            chunk_size: u32,
        }

        let pass = Pass {
            store: self.store.clone(),
            stream_type: A::stream_type(),
            scope,
            cursor: after.map(Into::into),
            chunk: Vec::new().into_iter(),
            last_chunk: false,
            chunk_size: self.compaction_chunk_size,
        };

        futures::stream::try_unfold(pass, |mut pass| async move {
            loop {
                if let Some(urn) = pass.chunk.next() {
                    let id = A::StreamId::try_from(urn.clone()).map_err(|e| {
                        replay::Error::internal(
                            "stored stream id does not parse as the aggregate's StreamId",
                        )
                        .with_operation("streams_needing_compaction")
                        .with_context("stream_id", urn.to_string())
                        .with_context("error", format!("{:?}", e))
                    })?;
                    return Ok(Some((id, pass)));
                }
                if pass.last_chunk {
                    return Ok(None);
                }
                let chunk = pass
                    .store
                    .streams_needing_compaction_page(
                        &pass.stream_type,
                        &pass.scope,
                        pass.cursor.as_ref(),
                        pass.chunk_size,
                    )
                    .await?;
                pass.last_chunk = chunk.len() < pass.chunk_size as usize;
                if let Some(last) = chunk.last() {
                    pass.cursor = Some(last.clone());
                }
                pass.chunk = chunk.into_iter();
            }
        })
    }

    pub async fn run_query<'a, Q, E>(&'a self, query: &'a mut Q) -> Result<(), replay::Error>
    where
        E: Event + 'a,
        Q: crate::Query<Event = E>,
    {
        let events = self
            .store
            .stream_events::<E>(query.stream_filter())
            .into_stream();

        futures::pin_mut!(events);

        while let Some(Ok(event)) = events.next().await {
            query.update(event);
        }

        Ok(())
    }
}

impl Cqrs<PostgresEventStore> {
    /// Run `command` against the aggregate at `id` on the **bulk lane**, and append the
    /// events it produces stamped bulk
    /// ([ADR-0034](https://github.com/funkode-io/replay/blob/main/docs/adr/0034-a-bulk-append-reaches-policies-through-a-work-queue.md)).
    ///
    /// For a decision that is bulk by design — a file import whose every accepted record
    /// is an event the same Policies react to as one accepted from the UI. Everything
    /// [`execute`](Self::execute) documents holds — the middleware chain, the load, the
    /// handler, inline projections, optimistic concurrency — with two differences:
    ///
    /// - **No online Policy reacts to these events.** The online feed passes them as it
    ///   passes a row its stream filter excludes.
    /// - **Each Policy registered on the bulk lane** (see
    ///   [`PolicySettings::on_lanes`](crate::PolicySettings::on_lanes)) whose tracked
    ///   stream types include this stream gets one row of bulk work per event, inserted
    ///   in the append's own transaction. Its worker claims that work in batches, calls
    ///   the same `react` on each event, dispatches and deletes it.
    ///
    /// The events are committed in **segments** of
    /// `bulk_segment_size` events, set on [`PostgresEventStore::builder`](crate::PostgresEventStore::builder)
    /// (`REPLAY_BULK_SEGMENT_SIZE`, default 1000), each segment one transaction holding its
    /// events, their inline-projection rows and their bulk work. The handler's stream is
    /// consumed as it is written, so peak memory is the segment, whatever the size of the
    /// bulk; and because each segment ends, a bulk never holds back an online Policy or a
    /// projection catch-up for longer than one segment takes to write. Every middleware's
    /// `before_commit` is asked before each segment commits.
    ///
    /// **The call is not all or nothing.** A failure — the handler's stream returning an
    /// error, a write, an inline projection or a middleware stopping the commit — rolls
    /// back the segment it is in and is returned; the segments before it stay committed,
    /// with their work queued, which is the outcome the domain would have had issuing them
    /// as separate commands. A rerun must therefore be idempotent at the command, as any
    /// command must; and if consumers need to know a bulk is complete, the aggregate
    /// records that with an ordinary event once this returns. Each segment checks the
    /// version left by its predecessor. A conflict after the first commit returns
    /// immediately so the committed prefix is never replayed.
    ///
    /// A Policy registered after a segment commits never receives that segment.
    pub async fn execute_bulk<A: Aggregate>(
        &self,
        id: &A::StreamId,
        metadata: replay::Metadata,
        command: A::Command,
        services: &A::Services,
        expected_version: Option<i64>,
    ) -> Result<A, A::Error>
    where
        A::Event: 'static,
        A::Error: 'static,
    {
        self.execute_loaded::<A>(
            id,
            metadata,
            &command,
            services,
            Execution::Direct(expected_version),
            None,
            Append::Bulk(&self.store),
        )
        .await
        .map(|loaded| loaded.aggregate)
    }
}
