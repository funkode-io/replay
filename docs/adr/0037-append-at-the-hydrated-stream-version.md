# 37. Append at the hydrated stream version

Accepted for [#364](https://github.com/funkode-io/replay/issues/364).

An unconditional append could commit a decision after another writer invalidated it.
`Cqrs` takes the version from the last event it folded, or zero for an empty stream.
Reading the version separately could pair old state with a newer version.
A rewrite or deletion followed by recreation can reuse that number. The store
therefore also checks the last folded event's ID under the write lock.

Direct commands with `None` reload and decide once more if the head moves.
A second race returns `Conflict`. An explicit `Some(version)` never retries.
Empty decisions and business refusals check the head used for the decision,
even if the producer staged events before rolling back. A handler's `Busy`
always reaches the caller ([ADR-0036](0036-a-busy-command-is-held-not-dead-lettered.md)).

Both Policy lanes use the existing dispatch budget. A conflict retries only
that dispatch after backoff, with a fresh timeout and up to four attempts
in total. Retrying inside each attempt would double the budget. Repeating
the reaction could duplicate a committed sibling.

Handlers borrow the command. Copying a batch to keep a spare input would
violate [ADR-0029](0029-the-public-api-is-stream-first.md). A streaming
handler must reopen its source for each decision.

Each bulk segment checks the version left by the previous commit. Once a segment
commits, a conflict returns immediately because restarting could duplicate the
committed prefix. This supersedes the first-segment rule in
[ADR-0034](0034-a-bulk-append-reaches-policies-through-a-work-queue.md).

Compaction protects the fold through the rewrite. Postgres holds the stream row
lock and writes the replacement from version zero. The in-memory store verifies
the folded head before archiving and `Cqrs` repeats a raced fold once.
