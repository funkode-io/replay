# 37. Append at the hydrated stream version

Accepted for [#364](https://github.com/funkode-io/replay/issues/364).

An unconditional append could commit a decision after another writer invalidated it.
`Cqrs` takes the version from the last event it folded, or zero for an empty stream.
Reading the version separately could pair old state with a newer version.
A rewrite or deletion followed by recreation can reuse that number. The store
therefore also checks the last folded event's ID under the write lock.

Direct commands and Policy dispatches on both lanes get **one fresh decision** if
the head moves. This covers refusals and empty decisions too. Only the conflicted
command runs again, inside the same middleware call. A second race returns
`Conflict`. An explicit `Some(version)` never advances past the caller's version.
A Policy always uses the version it loads, so `Dispatch` has no version override.

Handlers consume their input. `Cqrs` keeps one spare command for an implicit
retry. Its `Clone` must reproduce the input at bounded cost. For imports, pass a
handle that can reopen the source. Sharing a consumed reader would skip records.

Each bulk segment checks the version left by the previous commit. Once a segment
commits, a conflict returns immediately because restarting could duplicate the
committed prefix. This supersedes the first-segment rule in
[ADR-0034](0034-a-bulk-append-reaches-policies-through-a-work-queue.md).

Compaction protects the fold through the rewrite. Postgres holds the stream row
lock and writes the replacement from version zero. The in-memory store verifies
the folded head before archiving and `Cqrs` repeats a raced fold once.
