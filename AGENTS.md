# Agent Conventions

## PR Titles and Squash Merge

This repository uses squash merge as the default merge strategy.

Rule:

- The pull request title MUST follow Conventional Commits format, because the squash commit message is derived from the PR title.

Use:

- `type(scope): short summary`

Examples:

- `feat(persistence): inline projections walking skeleton`
- `fix(es): prevent duplicate event application`
- `docs(readme): clarify wasm test command`

Allowed `type` values (recommended):

- `feat`, `fix`, `docs`, `refactor`, `test`, `chore`

Before opening or updating a PR:

- Ensure the PR title is already in Conventional Commits format.
- If not, update it with `gh pr edit --title "type(scope): ..."`.

## Preserving Review History

Squash merge collapses each PR into a single commit, so messy intermediate history on
a branch is fine. While the PR is open, one thing is protected: a reviewer sees only
this PR's delta, and what they have already reviewed never changes under them.

What follows from that:

- Pushed commits are never rewritten; review feedback lands as NEW commits, even
  fixups. The squash flattens them at the end.
- Changes from `main`/upstream come in as a MERGE commit (`git merge upstream/main`),
  never a rebase.
- In a stack, when the PR below squash-merges, this PR's commits are replayed
  unchanged onto the squash commit (`gh stack rebase`). Without it the PR's diff would
  show the lower PR's code again; a replay that alters this PR's own commits is still a
  rewrite.

History may be rewritten freely before a branch has ever been pushed or before any PR
exists for it.

## Bounded memory: no unbounded collections in library code

A caller's `Vec` is the caller's memory. **Inside** the library, no buffer may grow
with the size of the data it reads or writes. Every internal path must be:

- **streamed** — `TryStream`, fold as you go (`stream_events`, `fetch_aggregate_at`,
  `Cqrs::execute`, `compact`);
- **limited** — SQL carrying a `LIMIT` bound by a tunable (`read_feed`);
- **chunked** — a buffer of fixed maximum, flushed and cleared
  (`store_events_stream`'s projection flush, bounded by `projection_flush_size`).

"Small in practice" is not a bound. A bound is a number in the code, and a deliberate
bounded buffer says what bounds it, in the code. The public API is stream-first for the
same reason: a result that grows with the data is a stream, and a collecting `_all` twin
is a convenience the library never calls itself
([ADR-0029](docs/adr/0029-the-public-api-is-stream-first.md)).

This is a rule, not a preference: an unbounded `Vec` OOM-killed a consuming service
(#146). What counts as a violation when reviewing is in
`docs/agents/review-standards.md`.

## Events record facts, not state

Consumers model their events on this repository's examples, so the examples, tests
and docs must model events correctly. An event names an act in the past tense and
carries that act's data; a status, ownership flag or any other derived value is
decided in `apply`, never stored in the payload. The rules of thumb, including when
a value is attested and therefore part of the fact, are in the README section
*Events record facts, not state*. Once an event is stored it cannot be fixed, which is
why this is a rule; what counts as a violation when reviewing is in
`docs/agents/review-standards.md`.

## Rollout effect

A PR that changes a migration, the projection registry or the event log states in its
body whether the upgrade rolls with writes flowing or needs a write freeze, as a
`**Rollout:**` line, and a new migration says in its header comment whether it is
online-safe. The release notes copy that line (`docs/agents/release.md`); what a reviewer
treats as a violation is in `docs/agents/review-standards.md`.

## Headers say what the code does

Code is understood from its headers alone: a function's name, parameters and return
type; a type's name and its fields or variants; a trait's name and its methods. A reader
must not need the comment or the body to know what a declaration does, so a name that
says when, where or why, but not what, fails: `after_logical_restore()` fails;
`reset_after_logical_restore() -> Result<RestoreReport, Error>` passes, a reset, after a
logical restore, that yields a report or an error. It follows that inline comments are
kept to the minimum: wherever a name or an extracted function can carry the fact, it
does and the comment goes; only a reason no header can carry, such as a constraint from
outside the code, stays as a comment. Documentation comments (`///`, `//!`, what
crates.io renders) are not comments in this sense: they document the library for its
users and stay.

This is a rule because a comment doing a name's job hides the behaviour from every call
site, and reviewers, human and panel alike, read signatures first. What counts as a
violation when reviewing is in `docs/agents/review-standards.md`.

## Agent skills

Skills are installed, never vendored. `skills-lock.json` at the root names the ones this
repo's workflow uses, from `mattpocock/skills` and `funkode-io/skills`; a global install
of the same skills serves as well. `make install-skills` restores them from the lock.
Their per-repo configuration lives in `docs/agents/`: `issue-tracker.md` (issues and PRs
live on `funkode-io/replay`; the `origin` fork has issues disabled, so every `gh` call
needs `--repo funkode-io/replay`), `triage-labels.md`, `domain.md` (read
`context-digest.md` first), `release.md` and `review-standards.md`.
