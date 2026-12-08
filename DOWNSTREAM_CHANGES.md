# 1Money downstream changes

## v0.9.0 Phase 3 reconciliation

Starting fork `924ddf6503527c8831abe3bd78de361a027bd396`. Exact Circle base
`64f68282092971d4d0d27240f274a4bb5ad1a614`. Emerald integration is tracked in
[om-emerald#49](https://github.com/1Money-Co/om-emerald/issues/49).

| Behavior | Fork provenance | v0.9.0 reconciliation and evidence |
| --- | --- | --- |
| Authenticated WAL checkpoints and reset | `76ef386c`, `68de0d58`, `2eb47eef` | Preserve frame and sidecar formats. Exercise torn tails, corrupt records, and repeated reset recovery. |
| Non-mutating reads, newer signing history and replay ordering | `43c663c3`, `c03947c5`, `352e3966` | Port the worker to v0.9 inputs. Retain the newer WAL height and validate and index replay before startup effects. |
| Worker liveness and shutdown | `78c617c8`, `8f076d0e`, `9828de16` | Keep worker probe, join and producer-before-WAL shutdown. Preserve upstream safety-halt watch and worker panic handling. |
| Builder rollback | `9828de16`, `924ddf65` | A sync configuration failure leaves the caller-owned WAL operational. |
| Local sync retry identity | `58214581`, `b343220f` | Use v0.9 outcomes. Scope the backoff timer and release to the originating request, with a stale replacement regression. |
| Buffered ranges, eager restart and early status | `58214581`, `59b889b`, `6a9ce592`, `b343220f` | Use upstream periodic cached-peer requests, uncovered ranges and bounded queues. Replay the latest peer status to late subscribers and announce on connection or Sync subscription. |
| Cross-round validity and validator proof reconnect | `4fd31aa3`, `23adbd9c` | Use upstream cross-round promotion in the proposal keeper and validator proof reconnect handling. Focused forwarding and reconnect suites pass. |
| Proposal mode transition | `924ddf65` | Keep scheduled activation on the preparation release. Fence nonempty or interrupted pre-activation WALs under the file lock before recovery edits. |

The initial Emerald qualification used `866aa5f6e4b6033392cb9db711814c4cf1aea3de`. Both release histories are ancestors.
Reconciliation checkpoint `38345b8a` passed 1,163 workspace tests with three threads and retries disabled.
The review added tests for early rejection of contradictory signed records, persistence of new replay choices
before publication or restream, and the requirement for an existing authenticated WAL on scheduled homes.
The connector keeps the caller informed when an application reply closes. An isolated Emerald rehearsal
recovered certified blocks from v0.7 peers and left all three WAL files unchanged when refusing a
pre-activation home. The eager restart scenario stalled when a disconnected validator retained a newer WAL
and missed status from its waiting peers. Both restart orderings passed after restoring status replay. The
initial pin passed 1,167 workspace tests with zero retries and 49 WAL tests with compression forced. Clippy,
`cargo lint` and nightly formatting also passed.

### WAL safety review

The active height retains ownership of its recorded votes and proposals after WAL replay. A conflicting signing
choice triggers the supervisor’s safety hang before signing a vote or extension. Live inputs buffered in consensus are
handled after WAL replay, with ordinary validation and persistence. Retry paths use the same signing guard.

The WAL actor now requires confirmation even at height zero. A valid interrupted reset ahead of the application
inhibits signing and lets the application catch up. Finishing the reset at its confirmed target still validates the
old data, header and intent. A pending pre-activation reset remains fenced. Scheduled migration requires the
existing authenticated files; the fixed proposal mode is the configuration path for a fresh validator home.

The safety hang closes the application connector and signals the reason through `EngineHandle::safety_hang`.
The recovery code archives incomplete uncommitted frames. Complete invalid frames retain the fail-closed policy,
including a zero-filled tail when it presents as an invalid complete frame. A WAL with the v0.9 signing-abstention
record (`0x10`) requires a compatible roll-forward binary. That restriction applies to the actual active WAL.

### Regression inventory after the v0.9 port

- `wal_safety_hang.rs` was replaced by the engine safety and durability tests, including prevention of a live
  signing conflict across repeated restarts. The v0.7 connector-survival assertions describe the old lifecycle.
- `known_answers.rs` and all three deterministic ECDSA fixture files are restored. The source generator is
  available in the v0.7 history and is unnecessary for running the known-answer tests.
- `wal_compatibility.rs` and its byte-identical rc.3 fixtures remain in the v0.7 history. The v0.9 Rust CI runs
  `v07_wal_replay.rs` against the authenticated post-activation WAL from the exact preparation revision.
  The old codec rewriting and duplicate rc.3 provenance checks are intentionally omitted from the v0.9 job.
- `consensus_request.rs` again checks the three application request errors `Closed`, `Full` and `Recv`.
- `wal_height.rs` has been superseded by the actor tests for wrong-height and unconfirmed appends, as well as
  the core tests for replay ordering. Circle v0.9 already returns an error on the wrong-height append path.
- `sync_lifecycle.rs` and `sync_retry.rs` used the old sync state and timing model. The v0.9 tests exercise
  request cancellation, stale retry ownership, the retry ticker in both modes and delayed subscriber status.
  The old saturation-diagnostic and retry timing assertions remain in the v0.7 history.

[Phase 4](https://github.com/1Money-Co/om-emerald/issues/160) tracks upstream contributions and conditional fork
retirement. The historical v0.7 tables below preserve the original decisions and evidence.

## v0.7.0 integration checkpoint

Phase 2 starts from the merged rc.3 reconciliation and preserves two distinct Circle ancestry checkpoints:

| Role | Repository and exact commit |
| --- | --- |
| 1Money phase-1 fork | `1Money-Co/malachite@6f544d7efca221ee8e7d2da9af37795ed6745f99` |
| Circle v0.7 implementation | `circlefin/malachite@5cd137fb158fc52b55044eee9b090fd0d34996b0` |
| Circle v0.7 release | `circlefin/malachite@32abf3cf952bb5fe03de914435e902a782632b59` |
| Circle crate rename | `circlefin/malachite@8d8c224c53e095f1f10ab575e0711ecc8168bf51` |

The implementation commit is merged and reconciled first. It already contains the `arc-malachitebft-*` crate
rename. The release commit is merged only after the implementation candidate is stable; its delta promotes
`0.7.0-pre` packages to `0.7.0` and stamps release metadata. Neither checkpoint by itself retires a downstream
invariant or qualifies Emerald.

The pre-remediation Malachite code candidate was
`cf0dc7ecfd4804ffdecda82e8ef8e85dad1c3c86`. It includes the final review fixes that make builder startup
transactional: a failed default-actor spawn stops and awaits every default actor already created, in reverse
dependency order, without stopping caller-owned custom actors. A linked child-actor failure also terminates the node
supervisor so the embedding application can observe and fail on a dead consensus runtime. WAL append and flush
failures publish a fatal event, stop the current effect loop before any later signing or publication, and fail the
consensus actor. The evidence-only documentation commit that follows this record is not part of the code candidate.

### Safety-review remediation

The review of PR #3 identified safety gaps that supersede the fatal-exit candidate above. The approved remediation
is tracked by `docs/superpowers/plans/2026-11-24-malachite-v0.7-safety-review-remediation.md`. The final Malachite
code candidate is `9828de163970f79be4ac0096fdca245bc683583a`; it satisfies these rows and is consumed by
[Emerald PR #68](https://github.com/1Money-Co/om-emerald/pull/68):

| Behavior | Risk | Disposition | Task | Status |
| --- | --- | --- | --- | --- |
| Corrupt replay | Read error truncates suffix | Preserve bytes across restart | 2 | Passed V7-E10 |
| Runtime WAL failure | Fatal exit permits restart | Stop children; keep node alive | 3, 4 | Passed V7-E11 |
| Custom ownership | Early linking stops custom actors | Link only after build success | 3 | Passed V7-E11 |
| WAL fault wiring | Helpers miss live bypasses | Inject custom append/flush faults | 4 | Passed V7-E11 |
| Sync fault modes | Removed scenarios leave gaps | Restore decode, status, and eager tests | 5 | Passed V7-E12 |
| Downgrade boundary | Phase 1 accepts loss of `0x08` | Prove current WAL has no `0x08` | 6 | Passed V7-E13 |
| Emerald restart | WAL event becomes process failure | Pin candidate; keep event non-fatal | 7 | Passed V7-E14 |
| WAL open scan | Corrupt length truncates suffix | Reject without mutation | Follow-up | Passed V7-E15 |
| Startup visibility | Reset/fetch hangs invisibly | Exit visibly; hang replay | Follow-up | Passed V7-E15 |
| Exact flushes | First-flush tests miss sites | Mutation-test both sites | Follow-up | Passed V7-E15 |
| Shutdown order | WAL stops before producers | Stop producers first | Follow-up | Passed V7-E15 |

The safety-hang change is runtime-only. It must not change persisted WAL or database formats, signed bytes,
validator identity, genesis, or configuration, and it requires no data migration. Operator recovery must never
delete, truncate, replace, or restore a stale WAL.

### Historical v0.8.2 proposal for Phase 3

The original plan targeted Circle v0.8.2 while preserving persisted data. The v0.9.0 reconciliation above
supersedes this inventory. Generic fixes
that Circle v0.8.2 does not contain will be proposed upstream. The forked implementation remains authoritative until
a tagged Circle release contains each accepted fix and Emerald passes the same focused and rolling-upgrade gates on
that release.

| Improvement | Circle v0.8.2 | Phase-3 action | Retirement gate |
| --- | --- | --- | --- |
| Durable WAL boundary | No checkpoint | Carry WAL patch and adapt worker | Crash and reset tests on a Circle release |
| Replay signing guard | Signing index | Reuse Circle's index | Recorded signatures survive a second crash |
| Sync status on subscription | Present | Drop the v0.7 backport | Eager restart catches up while peers wait |
| Status during actor startup | No status replay | Revalidate and contribute the cache | Eager restart catches up |
| Visible replay safety halt | Different policy | Contribute remaining delta | Tagged release; fault tests |
| Nth-flush tests | Not complete | Contribute actor tests | Deletion mutations fail |
| Producer-before-WAL stop | Not complete | Contribute ordered shutdown | Actor-order tests pass |
| Worker-backed WAL liveness probe | Not present | Contribute worker round-trip | Builder rejects a dead worker |
| Harmless network reply races | Present | Drop downstream copy during rebase | Circle implementation retained |

### Deferred review items

The repository has GitHub issues disabled, so the remaining non-blocking items are linked to the migration umbrella
and the review that identified them. They do not weaken the Phase-2 safety boundary and must be re-evaluated before
fork retirement.

| Item | Phase-2 disposition | Follow-up |
| --- | --- | --- |
| Cancelling `EngineBuilder::build` leaks actors | Emerald awaits it; defer guard | [Emerald #48][emerald-48] |
| Invalid synced bytes do not penalize peer | Preserve v0.7 scoring policy | [PR #3 review][pr-3] |
| Legacy keys have no warning | Preserve compatibility; add diagnostics | [Emerald #48][emerald-48] |
| Port-reservation tests have a bind race | Replace with owned listeners | [Emerald #48][emerald-48] |

### v0.7 behavior inventory

Evidence IDs below resolve to the exact commands and results in the checkpoint evidence section.

| Behavior | Circle input | Phase-1 behavior | Decision | Evidence | Gate |
| --- | --- | --- | --- | --- | --- |
| `builder-lifecycle` | `b24e55c8`, `18915cd8` | `Node` actor order | Retain order/errors | V7-E1 | V7-G1 |
| `arc-package-identity` | `8d8c224c` | `informalsystems-*` names | Adopt `arc-*`; keep aliases | V7-E2 | V7-G2 |
| `signer-verifier-split` | `ba1e4217`, `133d78eb` | combined provider | Adopt split; retain bytes | V7-E3 | V7-G3 |
| `validator-proof-protocol` | `b6f55de4` | no proof protocol | Adopt static peer binding | V7-E4 | V7-G4 |
| `height-parameters` | `155a1fc7`, `d2fc6f47` | engine-owned values | Adopt app callbacks | Emerald | V7-G5 |
| `sync-queue-scoring` | `1b2a15b2`, `628d8cff`, `5cd137fb` | fork queues | Require parity | V7-E5 | V7-G6 |
| `proposal-part-forwarding` | `3e41a306` | trait part signing | Preserve app authentication | Emerald | V7-G7 |
| `wal-polka-certificate` | `8ee5d998` | tags `0x01`, `0x02`, `0x04` | Add `0x08`; read old | V7-E6 | V7-G8 |
| `wal-immediate-replay` | `3c264593` | immediate replay | Reject delay; remove wait phase | V7-E6 | V7-G9 |
| `wal-feature-matrix` | none | raw fixtures assume raw rewrites | Test raw/forced modes | V7-E7 | V7-G10 |

### Replacement inputs and phase-1 retention

Circle `628d8cff` ports later sync-queue behavior, `8ee5d998` ports downstream WAL and recovery work, and `5cd137fb`
fixes concurrent sync-height rewind. They are replacement inputs, not evidence that the phase-1 implementation can
be deleted. The following map keeps each rc.3 row active until its named test passes on the merged candidate.

| Phase-1 behavior | v0.7 replacement | Status | Required retained evidence |
| --- | --- | --- | --- |
| `ecdsa-signing-and-serialization` | upstream ECDSA plus split traits | Passed | four known-answer tests |
| `sync-response-size-bound` | v0.7 response validation | Passed T5 | exact send/receive byte bounds |
| `sync-inflight-and-pending-accounting` | queued ranges and `sync_height` | Passed T5 | combined allowance |
| `sync-restored-height-startup` | upstream start-height flow | Passed T5 | status/tick startup ordering |
| `sync-delayed-stale-and-partial-responses` | `628d8cff`, `5cd137fb` | Passed T5 | complete lifecycle matrix |
| `sync-capacity-diagnostics` | upstream metrics and queue state | Passed T5 | one-snapshot diagnostic fields |
| `sync-network-subscription-order` | v0.7 builder wiring | Retained | builder order audit |
| `consensus-sync-input-queue` | v0.7 consensus input queue | Passed T5 | bounded sync-first isolation |
| `consensus-request-errors` | v0.7 app channel | Passed | `Closed`, `Full`, and `Recv` tests |
| `wal-entry-height` | `8ee5d998` | Passed T6 | old fixtures and height regression |
| `wal-same-height-no-replay` | `8ee5d998` | Passed T6 | same-height reply test |
| `sync-peer-restart-recovery` | `628d8cff`, `5cd137fb` | Passed T5 | peer-restart integration scenario |
| `decided-reply-async-forwarding` | v0.7 builder/app channel | Retained | async path and dropped-reply log |
| `rc3-logging-context` | v0.7 logging changes | Partial | severity, context, and control-flow audit |

### v0.7 checkpoint evidence

- **V7-E1 — builder and request lifecycle:** `cargo test -p arc-malachitebft-app-channel` passed all 3 builder
  tests, all 3 `consensus_request` tests, and its library target. The startup rollback regression forces sync spawn
  to fail after network, WAL, host, and consensus startup, then proves the default network listener is stopped before
  `build()` returns. The builder tracks and rolls back only default actors; caller-owned custom actors remain live.
  `child_actor_failure_terminates_the_node_supervisor` also proves a linked child failure is returned by the node
  supervisor instead of being logged and swallowed. Five injected WAL regressions prove append and flush operation or
  actor-call failures are fatal and propagate out of the consensus actor. A generator-level regression injects an
  append failure and proves no later signing or publication effect runs, while nonfatal handler errors retain the
  existing log-and-continue behavior. Buffered-message regressions prove the same fatal stop and nonfatal continue
  boundary while draining messages after recovery.
- **V7-E2 — package identity and release ancestry:** `cargo metadata --no-deps --format-version 1` reported every
  `arc-malachitebft-*` workspace package at `0.7.0`; `rg '0.7.0-pre' Cargo.toml Cargo.lock` found none.
  `cargo check --workspace --all-targets --all-features` passed. Merge `12483bfc` has first parent `c78247db` and
  second parent Circle release `32abf3cf`; both `5cd137fb` and `32abf3cf` are ancestors of the candidate.
- **V7-E3 — signing:** `cargo test -p arc-malachitebft-signing-ecdsa --all-features --test known_answers` passed
  all 4 known-answer and mutation-rejection tests.
- **V7-E4 — validator proofs:** `cargo test -p arc-malachitebft-network` passed all 54 state, classification,
  anti-spam, and reconnect tests. After registering the retained proof module,
  `cargo test -p arc-malachitebft-test --test unit validator_proof` passed 7/7 preimage, round-trip, mismatch,
  tamper, and malformed-key cases; the complete unit target then passed 94/94.
- **V7-E5 — sync queue and recovery:** `cargo test -p arc-malachitebft-test --test unit sync_lifecycle` passed all
  10 lifecycle cases;
  `cargo nextest run -p arc-malachitebft-test --test it value_sync --retries 0 --test-threads 1` passed all 18
  value-sync scenarios with 65 filtered and no retry; and `cargo test -p arc-malachitebft-sync --lib` passed 45 tests
  with one scoring test ignored. The candidate validates the original response envelope before trimming an obsolete
  prefix, keeps wrong-peer and unknown replies from consuming the real request, tracks inflight and exact
  consensus-pending ranges from one snapshot, and retries a locally rejected height without penalizing its peer or
  discarding the remaining buffered response.
- **V7-E6 — WAL codec and recovery:** the `wal_codec` and `wal_compatibility` unit filters each passed 6 tests;
  the serial WAL suite passed all 7 enabled scenarios with 76 filtered and no retry; and the config crate passed all
  15 tests. Recovery replays a
  non-empty validator WAL before notifying sync, while empty WALs and full nodes start without replay. The `0x08`
  polka-certificate entry fixture has SHA-256
  `252be25c27c1ee934f606a80b38f6effda7902b0eaaaa7920c9ae96275f9bf50`. A detached worktree at phase-1 commit
  `6f544d7efca221ee8e7d2da9af37795ed6745f99` proved its old decoder logs `invalid tag`, returns a replay error,
  and leaves the WAL bytes and hash unchanged. Its consensus path then substitutes an empty replay result and
  continues, so unchanged bytes do not make the downgrade safe. Legacy `wal_replay_delay` TOML is ignored and has no
  runtime effect.
- **V7-E7 — WAL feature matrix:** package-default, explicit `wal-force-compression`, and workspace `--all-features`
  `wal_compatibility` nextest runs each passed 6/6. The checked-in phase-1 fixture paths and hashes were unchanged.
- **V7-E8 — complete development gate:** `cargo build --workspace --all-features` passed. Outside the restricted
  sandbox, the pre-remediation merge candidate's `cargo all-tests` passed 545/545 tests with 14 intentional skips. Five
  filesystem-sensitive test-app/WAL cases passed on their configured retry, then all five passed serial isolated
  no-retry runs. The earlier
  candidate's `make tests` passed 530/530 main tests with 13 intentional skips, then 13/13 discovery tests with one
  intentional skip. One discovery topology case crossed its 30-second threshold on its first attempt, passed its
  configured retry in 29.05 seconds, and passed a separate no-retry run in 29.03 seconds. `cargo check --workspace
  --all-targets --all-features`, `cargo clippy --tests -- -D warnings`, and `cargo +nightly fmt --all --check` passed.
- **V7-E9 — branch audit:** `git diff --check origin/main...HEAD` passed; no phase-1 fixture path changed; no
  `informalsystems-malachitebft` package name remains in a manifest or lockfile; and the lockfile resolves reviewed
  `0.7.0` workspace manifests.
- **V7-E10 — non-mutating corrupt replay:** the actor-level regression corrupts the middle of a three-frame WAL,
  replays through `Wal::spawn`, restarts the actor, and proves exact file bytes remain unchanged after both failures.
  The raw and forced-compression matrices each passed 7/7 WAL compatibility tests, and the complete unit target
  passed 95/95 without retry.
- **V7-E11 — runtime WAL safety hang:** real `WalBuilder::Custom` append, flush, and actor-loss failures each passed
  through the production actor wiring. All cases stopped safety-relevant runtime children while keeping the
  application connector open, emitted no later publish, decide, or `WalWriteError` event, set `node_safety_failure`
  to one, and left both the application driver and engine handle pending until explicit test cleanup. Builder
  regressions also prove failed construction preserves caller-owned custom actors, rejects a WAL that dies before
  commit, and atomically commits child roles and links. The focused engine supervisor suite and app-channel suite
  passed without retry.
- **V7-E12 — restored sync fault and mode coverage:** the complete value-sync integration filter passed 26/26
  scenarios without retry. The restored matrix covers decision-driven status updates and skipped early commits in
  eager and interval modes, plus local decode failures for parts-only and proposal-and-parts payloads in both modes.
  Each decode-failure case consumes the injected failure, observes a later decode, and completes catch-up. The
  focused lifecycle unit test also passed and proves `ValueProcessingError` releases the exact failed height for a
  new request without changing the serving peer's score.
- **V7-E13 — downgrade and recovery boundary:** the documentation now matches the Phase-1 `fetch_entries` and
  `wal_fetch` paths: an unknown `0x08` is dropped during decode, reported as replay failure, replaced with an empty
  replay result, and followed by normal consensus progress. Downgrade is allowed only after proving the current WAL
  contains no `0x08`; advancing to a later height is insufficient because that height can write another `0x08`.
  Runtime append, flush, and WAL actor-loss failures use
  the supervisor safety hang; startup corruption blocks normal startup; ordinary liveness failures may still exit.
  Recovery explicitly forbids deleting, truncating, replacing, or restoring a stale WAL.
- **V7-E14 — exact safety-remediation candidate:** Emerald pins
  `b4854c77562bd3add6d00d21e390dbfa5edf8a9d` and its process-level regression proves an open application connector,
  a defensive `WalWriteError`, and a safety-hung engine leave the Emerald runtime pending. The WAL acknowledges a
  bounded mailbox probe after its supervisor link is installed; a synchronized regression stops the WAL on that
  probe and proves the builder rejects the commit. Failed-build shutdown is bounded and force-kills a stuck actor
  after its graceful timeout. Normal WAL shutdown joins the blocking WAL thread before actor shutdown returns. The
  engine shutdown API gracefully stops the node, and the node awaits its safety-critical WAL before bounding cleanup
  of other children. Separate 64-cycle regressions prove both direct WAL stop and production node stop release the
  advisory lock before returning. The unrestricted `cargo all-tests` run passed 562/563 tests with 14 intentional
  skips. One upstream shared-temporary-directory WAL test failed on both configured attempts in aggregate, then
  passed 1/1 in an isolated no-retry run. Two other pre-existing timing- or filesystem-sensitive cases passed on
  configured retry. A
  preceding restricted-sandbox run was discarded because macOS listener denial prevented network tests from
  starting.
  `cargo clippy --tests -- -D warnings` and `cargo +nightly fmt --all --check` passed. The safety remediation changes
  runtime supervision only: it adds no persisted format, schema, signed-byte, identity, genesis, configuration, or
  data migration.
- **V7-E15 — follow-up safety review:** WAL-open regressions cover partial headers, incomplete payloads, oversized
  lengths, and plausible corrupt lengths past EOF, preserving exact bytes across repeated attempts in raw and
  compressed modes. Real-engine faults exercise reset/fetch liveness exits, corrupt-replay safety hang, and selected
  flush failures immediately before publish and decide. Deleting either production flush makes its boundary test
  fail. Engine actor tests prove consensus and sync stop before the WAL and cleanup continues after a stop failure.
  The builder liveness probe now round-trips through the blocking WAL worker. No persisted format, schema, signed
  bytes, identity, genesis, configuration, or data migration changed. The unrestricted `cargo all-tests` gate passed
  573/573 with 14 intentional skips; one WAL stress test passed its configured retry and an isolated no-retry run.
  Both MBT tests, the pinned Quint 0.22.4 typecheck/test matrices, Clippy with warnings denied, and nightly formatting
  passed. A fresh whole-branch review found no Critical or Important issues.

The first sandboxed `make tests` attempt was stopped after 325/330 completed tests passed and five networked
byzantine cases timed out. The required unrestricted rerun passed those same cases in 1–3 seconds and completed the
entire main and discovery matrices. This development evidence does not include Phase-1 Emerald qualification,
Emerald integration, mixed-version rolling validation, deployment, or production readiness. Phase-1 testing remains
parallel work, and the Phase-2 pull request must not merge before its linked evidence and explicit human approval.

### v0.7 retirement gates

- **V7-G1:** validator/full-node construction, startup failure, actor ordering, and shutdown pass through the builder.
- **V7-G2:** all workspace crates use `arc-malachitebft-*`; downstream aliases resolve one reviewed revision.
- **V7-G3:** fixed ECDSA keys, addresses, signatures, JSON, and protobuf bytes remain unchanged.
- **V7-G4:** proof preimage, validation, unknown-key storage, promotion/demotion, duplicate, and reconnect pass.
- **V7-G5:** every height start/restart carries the intended validator set, timeouts, and target time.
- **V7-G6:** every phase-1 sync lifecycle and peer-restart scenario passes on the v0.7 queue without retry.
- **V7-G7:** Emerald authenticates local, forwarded, mixed-path, hidden-lock, and restreamed proposal content.
- **V7-G8:** old WALs read; `0x08` round-trips and restarts; Phase 1 is used only after proving the current WAL
  contains no `0x08`.
- **V7-G9:** a non-empty validator WAL always replays before sync can change the crash height.
- **V7-G10:** raw mode preserves fixture bytes and forced compression preserves decoded entries and replay behavior.

Phase-1 Emerald qualification runs in parallel. Phase-2 pull requests may be opened while it runs, but they must not
merge without a linked record naming exact revisions, environment, scenarios, results, limitations, and explicit
human approval or a documented override.

## rc.3 reconciliation baseline

The first phase of the staged Emerald migration develops from the current 1Money fork while qualifying compatibility
from the Malachite commit used by the Emerald revision currently deployed to production.

| Role | Repository and exact commit |
| --- | --- |
| Production Emerald | `1Money-Co/om-emerald@e2cbc986d26fa2fb593004cb677c79cca40dec75` |
| Production Malachite | `informalsystems/malachite@bcac2b2dbd369a6c29b9151fcd0889b133d7221a` |
| Development base | `1Money-Co/malachite@eb2405ba78fc2d5c4465652364299f3217428a36` |
| Circle v0.6.0-rc.1 | `circlefin/malachite@b31e2fff7ac0cfbca8cc225606af925795755e1e` |
| Circle v0.6.0-rc.2 | `circlefin/malachite@65955fd69e07ecb2e67b86b5bec63d93800f1c15` |
| Circle v0.6.0-rc.3 | `circlefin/malachite@b205f4252f3064d9a74716056f63834ff33f2de9` |

Development starts at `eb2405ba`; production compatibility starts at `bcac2b2d`. The rc.1 and rc.2 commits are
engineering checkpoints and provenance anchors, not separate production deployments. The target remains a maintained
1Money fork until later phases satisfy every retirement gate.

The reconciliation merge includes the exact rc.3 commit in branch ancestry. Conflict resolution retains the fork's
ECDSA crate and separate inflight/pending value-sync architecture, while accepting compatible rc.3 lifecycle,
reconnection, and logging changes. Repository workflow changes are not accepted implicitly: the fork retains its QA
tooling, its explicit reverts of Circle's managed-action substitutions, and `ubuntu-latest` runners because Circle's
private `github-hosted-small` and `github-hosted-large` labels are unavailable in the 1Money organization. This does
not retire the fork or qualify the result for production. Standalone Quint spec commands are pinned to the
repository's documented `0.22.4` toolchain so model semantics do not drift with the latest npm release. Semver checks
run on Rust 1.90.0, the lowest toolchain supported by the checker, so moving stable rustdoc formats cannot outpace
`cargo-semver-checks`. The workspace MSRV remains Rust 1.88.

WAL and ECDSA compatibility fixtures in this branch were generated from the production source commit. They were not
captured from running production nodes.

### Behavior inventory

`Partial` means the source contains some of the behavior but not the complete downstream invariant. Tasks refer to
the approved implementation plan. Evidence remains pending until its command passes on the reconciled branch.

| Behavior | Production | Current fork | Circle rc.3 | Decision | Evidence | Gate |
| --- | --- | --- | --- | --- | --- | --- |
| `ecdsa-signing-and-serialization` | Yes | Yes | No | Retain; production bytes pinned | E2 | G1 |
| `sync-response-size-bound` | Yes | Yes | Yes | Retain; exact bound characterized | E4 | G2 |
| `sync-inflight-and-pending-accounting` | Yes | Yes | Partial | Retain; saturation characterized | E4 | G3 |
| `sync-restored-height-startup` | No | Yes | No | Retain; startup characterized | E4 | G4 |
| `sync-delayed-stale-and-partial-responses` | Partial | Yes | Partial | Retain; lifecycle characterized | E4 | G5 |
| `sync-capacity-diagnostics` | No | Yes | No | Retain; snapshot characterized | E4 | G6 |
| `sync-network-subscription-order` | Yes | Yes | No | Retain; consensus wiring precedes subscribe | E7 | G10 |
| `consensus-sync-input-queue` | Yes | Yes | No | Retain; dedicated queue and metrics | E7 | G11 |
| `consensus-request-errors` | Yes | Yes | Yes | Retain; exact variants pinned | E6 | G7 |
| `wal-entry-height` | Yes | Yes | Yes | Retain; both baselines pinned | E3 | G8 |
| `wal-same-height-no-replay` | Yes | Yes | No | Retain; repeated start returns no entries | E3 | G12 |
| `sync-peer-restart-recovery` | No | Yes | Yes | Retain fork free-window design | E4, E7 | G5 |
| `decided-reply-async-forwarding` | No | No | Yes | Adapt; log dropped application reply | E8 | G13 |
| `rc3-logging-context` | Partial | Partial | Yes | Adapt; rc.3 severity plus fork context | E6 | G9 |

### Provenance and implementation equivalence

The following table accounts for every first-parent Circle commit after Circle and the production source diverged at
`66f13c65`, through rc.3. `Equivalent` means `git cherry` found the fork commit patch-equivalent. `Adapted` means the
resulting behavior is retained through a different implementation or a review follow-up. `Rejected` records an
intentional fork decision rather than an omitted merge result.

| Circle commit | Fork commit | Status | Evidence |
| --- | --- | --- | --- |
| [5b6f414][c-1200] (#1200) | — | Rejected | P1 |
| [6f34e75][c-1189] (#1189) | [fa87a95][f-1189] | Equivalent | `git cherry` |
| [10893c2][c-1205] (#1205) | [72f3bba][f-1205] | Rejected after port | P2 |
| [76d25e5][c-1210] (#1210) | [b95f1a3][f-1210] | Rejected after port | P2 |
| [bd6a7c8][c-1191] (#1191) | [07e3050][f-1191] | Adapted | P3 |
| [dd349d6][c-1215] (#1215) | [e4e0109][f-1215] | Equivalent | `git cherry` |
| [2ce022d][c-1174] (#1174) | [c921191][f-1174] | Adapted | P4 |
| [3aab3d9][c-1211] (#1211) | [46a7b11][f-free-window] | Rejected; superseded | P5 |
| [644dd07][c-1221] (#1221) | [a64331c][f-1221] | Equivalent | `git cherry` |
| [0444b9f][c-1222] (#1222) | [98c7517][f-review-fixes] | Adapted after merge | P6 |
| [b31e2ff][c-1198] (#1198) | [3221578][f-1198] | Adapted | P7 |
| [9c2c7b0][c-1226] (#1226) | [758bce1][f-1226] | Equivalent | `git cherry`; E6 |
| [94401a7][c-1216] (#1216) | [4c522bd][f-1216] | Equivalent | `git cherry` |
| [ec45cc5][c-1228] (#1228) | [9b77fc3][f-1228] | Equivalent | `git cherry` |
| [65955fd][c-1233] (#1233) | [a07b0dc][f-1233] | Equivalent | `git cherry`; E3 |
| [0a87a5b][c-1234] (#1234) | [b3e778d][f-1234] | Equivalent | `git cherry` |
| [b205f42][c-1230] (#1230) | [4de3493][f-1230] | Adapted | P8; E4, E6 |

- **P1 — #1200:** Circle removed the QA workflow and supporting tree. The design explicitly excludes that deletion,
  so `.github/workflows/qa.yml` and `qa/` remain fork-owned.
- **P2 — #1205 and #1210:** the fork first received patch-equivalent ports, then explicitly reverted them in
  [8a15078][f-revert-1205] and [fb49559][f-revert-1210]. The reconciliation retains those reverts, including for the
  publish workflow that receives `CRATES_TOKEN`; changing the supply-chain policy is outside this migration.
- **P3 — #1191:** the fork carries the fallible signing-provider API in `07e3050` and adds the ECDSA implementation in
  `bcac2b2`. E2 pins the retained ECDSA bytes and error-capable signing surface.
- **P4 — #1174:** the sync-only mode is retained in the adapted fork commit, including fork-specific host and test
  integration.
- **P5 — #1211:** Circle reworked pending ranges to reset a single `sync_height` when no peer was available. The fork
  has no `sync_height`: `46a7b11` tracks inflight requests separately, timeout removes the exact inflight range, and
  the next status or tick recomputes the earliest free window across inflight and consensus-pending ranges. The
  upstream implementation and its now-unused sync-to-test dev dependency are therefore rejected. E4 characterizes
  the fork lifecycle, while [41642d1][f-1211-test] retains the full-node peer-restart regression scenario.
- **P6 — #1222:** the asynchronous `Decided` reply is accepted so the connector can process other messages while the
  application chooses the next height. `98c7517` also reports a dropped application reply. Consensus still waits for
  the next height, but the stall now emits an operator-visible error.
- **P7 — #1198:** the discovery and reconnection fix is retained through the fork adaptation; its integration
  parameters preserve downstream controls, and the value-sync peer-restart scenarios remain in E7.
- **P8 — #1230:** the warning-level changes are adapted through the fork's diagnostic policy below rather than
  accepted mechanically.

[c-1200]: https://github.com/circlefin/malachite/commit/5b6f414b175abe60a9d146afc0837200c2f2ac82
[c-1189]: https://github.com/circlefin/malachite/commit/6f34e75eecb2e80419f8c2516875dd72b282ae4c
[c-1205]: https://github.com/circlefin/malachite/commit/10893c21c1151a7d8f0fffaccc3356182017b7fb
[c-1210]: https://github.com/circlefin/malachite/commit/76d25e596664e28b9ca1f4c2932a7c7006610545
[c-1191]: https://github.com/circlefin/malachite/commit/bd6a7c81db5cfea34dacd23da756b85c8827c0a1
[c-1215]: https://github.com/circlefin/malachite/commit/dd349d6c70d831792a4b18ada43a9f3dcd5ac6a0
[c-1174]: https://github.com/circlefin/malachite/commit/2ce022d131077d302064b9dc77ab2aec36fce5df
[c-1211]: https://github.com/circlefin/malachite/commit/3aab3d90e7187c807a32308e4d05656f4ebf7aa1
[c-1221]: https://github.com/circlefin/malachite/commit/644dd07d57a9fca3d74ab4930645f25c723378c6
[c-1222]: https://github.com/circlefin/malachite/commit/0444b9fa9ee9d77f7721451c3e1f8c8cbed476c4
[c-1198]: https://github.com/circlefin/malachite/commit/b31e2fff7ac0cfbca8cc225606af925795755e1e
[c-1226]: https://github.com/circlefin/malachite/commit/9c2c7b04f94d624e1bb4a22879f140ef37adc873
[c-1216]: https://github.com/circlefin/malachite/commit/94401a7fa231ad320ff34af74756ce0687ab72f4
[c-1228]: https://github.com/circlefin/malachite/commit/ec45cc5df7d9dc864c3931850f38feebd3832581
[c-1233]: https://github.com/circlefin/malachite/commit/65955fd69e07ecb2e67b86b5bec63d93800f1c15
[c-1234]: https://github.com/circlefin/malachite/commit/0a87a5bbab0666cd2a6974dc2110bda37f426328
[c-1230]: https://github.com/circlefin/malachite/commit/b205f4252f3064d9a74716056f63834ff33f2de9
[f-1189]: https://github.com/1Money-Co/malachite/commit/fa87a95094a6267b4808873ca91e5e03f8cef639
[f-1205]: https://github.com/1Money-Co/malachite/commit/72f3bba0773b92c8137cd5d02f3c9246ed892d02
[f-1210]: https://github.com/1Money-Co/malachite/commit/b95f1a336d37391e03c0a47f52e88e949f6a4b60
[f-1191]: https://github.com/1Money-Co/malachite/commit/07e3050231383f5827fcda94606cdcd74d5b1e2f
[f-1215]: https://github.com/1Money-Co/malachite/commit/e4e01096b935b11ddb5de124e9664d804a264761
[f-1174]: https://github.com/1Money-Co/malachite/commit/c921191213f33b6095e700024c9a69a6528caa8b
[f-free-window]: https://github.com/1Money-Co/malachite/commit/46a7b111c1ff92c5b13cc0a20d8f032ca8d3cd35
[f-1221]: https://github.com/1Money-Co/malachite/commit/a64331c26c9ad6c02f62a259e31c14f6d3717e31
[f-review-fixes]: https://github.com/1Money-Co/malachite/commit/98c7517534a6ac5f223f97d201a70e96caffe1a8
[f-1198]: https://github.com/1Money-Co/malachite/commit/32215786902ef2d31046441599c4355374e02f2e
[f-1226]: https://github.com/1Money-Co/malachite/commit/758bce1e5c4dd33b686627c91d37c65f171a09e4
[f-1216]: https://github.com/1Money-Co/malachite/commit/4c522bdc58c430b698d2e1d093e68964383b3df6
[f-1228]: https://github.com/1Money-Co/malachite/commit/9b77fc32b0aaf7cb5f7d1b49cf0d79a7dc605442
[f-1233]: https://github.com/1Money-Co/malachite/commit/a07b0dc9ab26450df438006c1c6f1529a81c7733
[f-1234]: https://github.com/1Money-Co/malachite/commit/b3e778d56928aee61a4f6e3905f2a7f87f4dbb5a
[f-1230]: https://github.com/1Money-Co/malachite/commit/4de3493d5bb309e48d50ea1fbb4ca33c5e1d5578
[f-revert-1205]: https://github.com/1Money-Co/malachite/commit/8a150786670a25d6babcba780520bda239027632
[f-revert-1210]: https://github.com/1Money-Co/malachite/commit/fb495590c27c2abb9bfdf56561294763c26c9034
[f-1211-test]: https://github.com/1Money-Co/malachite/commit/41642d100392e8c45fcbb399c20629a9ac09f2e3

- `ecdsa-signing-and-serialization`: `bcac2b2` (fork PR #23). The candidate retains the same crate/API and proves
  production key, public-key, signature, JSON decoding, and verification bytes; Emerald codecs remain G1 work.
- `sync-response-size-bound`: `5aac42b`, refined by `25c111a` and `81be837`. The candidate retains the encoded-byte
  bound before transport and characterizes the exact accepted boundary; a replacement must meet G2.
- `sync-inflight-and-pending-accounting`: `46a7b11`, building on `fefef41`. The candidate retains distinct network
  inflight and consensus-pending ranges rather than adopting a later queue model; G3 requires equivalent capacity.
- `sync-restored-height-startup`: `36c1bc5`. The candidate retains the startup guard unchanged and characterizes
  status- and tick-triggered requests; G4 requires the same restored-tip ordering.
- `sync-delayed-stale-and-partial-responses`: `b4428a3`, `94cb854`, and `d9dadcf`. The candidate preserves original
  request validation, prefix trimming, retry, and scoring semantics; G5 covers replacement equivalence.
- `sync-capacity-diagnostics`: `bd210ba`. The candidate implements the same fields from one immutable snapshot;
  G6 requires both counts, both lowest starts, and the local tip.
- `sync-network-subscription-order`: `aa2908d`. The candidate retains delayed network subscription until the
  consensus actor is installed, as exercised by E7; G10 requires the same actor-wiring order.
- `consensus-sync-input-queue`: `2789d7e`, with sync-first draining and metrics from `5695730`. The candidate keeps
  the dedicated bounded queue, sync-first ordering, and both gauges; G11 requires equivalent isolation and metrics.
- `consensus-request-errors`: Circle `9c2c7b0` / #1226, patch-equivalent fork commit `758bce1`. The candidate pins all
  three public variants through E6; G7 prevents collapsing them later.
- `wal-entry-height`: Circle `65955fd` / #1233, patch-equivalent fork commit `a07b0dc`, plus fork E3 fixtures. The
  candidate accepts the rc.3 height fix while proving both source WALs decode canonically and the source-generated
  production fixture restores its exact historical signed vote; G8 remains application-specific.
- `wal-same-height-no-replay`: the production source and fork return `Ok(None)` if the WAL actor is already at the
  requested height, while Circle rc.3 returns without replying. E3 pins the fork response and G12 prevents a future
  replacement from hanging its caller or replaying the current-height log.
- `sync-peer-restart-recovery`: Circle `3aab3d9` / #1211 is superseded by the fork free-window design described in
  P5. The candidate retains the end-to-end peer-restart regression while avoiding the dropped sync-to-test dev cycle.
- `decided-reply-async-forwarding`: Circle `0444b9f` / #1222 plus fork review fix `98c7517`. The candidate keeps the
  connector non-blocking and adds an error when the application drops its reply; G13 records both requirements.
- `rc3-logging-context`: Circle `b205f42` / #1230 plus adapted fork commit `4de3493` and the diagnostic policy below.
  The candidate retains downstream context and control flow; G9 defines replacement equivalence.

### Evidence

- **E2:** `cargo test -p informalsystems-malachitebft-signing-ecdsa --all-features --test known_answers`
- **E3:** `cargo test -p informalsystems-malachitebft-test --test unit wal_compatibility`
  and `cargo test -p informalsystems-malachitebft-core-consensus --test wal_height`
  plus `cargo nextest run -p informalsystems-malachitebft-test --test it wal` prove canonical decoding, restoration
  of the exact historical signed vote, same-height no-replay behavior, height selection, restart, and crash recovery.
- **E4:** `cargo test -p informalsystems-malachitebft-test --test unit sync_lifecycle`
  and `cargo nextest run -p informalsystems-malachitebft-test --test it value_sync`.
  The unit suite covers restored startup, saturated inflight/pending accounting and diagnostics, and delayed, stale,
  partial, unsolicited, and wrong-peer responses. The integration suite covers the exact encoded response-size bound
  and the complete value-sync scenario set.
- **E5:** after the rc.3 merge, `cargo check --workspace --all-targets --all-features` passed, every E2–E4 focused
  command passed, and the combined WAL/value-sync integration run passed all 22 scenarios without retry.
- **E6:** `cargo test -p informalsystems-malachitebft-app-channel --test consensus_request` pins `Closed`, `Full`,
  and `Recv`; the E4 lifecycle suite pins capacity state and control flow after the logging reconciliation.
- **E7:** `cargo nextest run -p informalsystems-malachitebft-test --test it value_sync` exercises the retained sync
  actor wiring and dedicated consensus sync queue end to end; `cargo all-tests` also covers the Starknet host path.
- **E8:** the app-channel test `decided_reply_is_async_and_logs_when_application_drops_it` proves that the connector
  processes another request while `Decided` is pending and emits an error when the application drops its reply.

### Retirement gates

- **G1:** an unmodified upstream dependency passes Emerald k256 address, signed-byte, key-file, and protobuf fixtures.
- **G2:** replacement response construction and transport tests prove the same send and receive byte bounds.
- **G3:** a replacement queue proves the combined inflight and pending height allowance under saturation.
- **G4:** a replacement waits for restored consensus height before any status- or tick-triggered request.
- **G5:** delayed, stale, partial, unsolicited, and wrong-peer responses preserve retry and scoring behavior.
- **G6:** replacement diagnostics retain inflight and pending counts, lowest starts, and the local tip.
- **G7:** application requests retain distinct closed, full, and dropped-response failures.
- **G8:** Emerald-encoded WAL and redb/history fixtures restart safely on the replacement engine in the Emerald
  follow-up.
- **G9:** replacement logs retain required severity and structured context without changing control flow.
- **G10:** a replacement installs the consensus actor before subscribing to sync network events and cannot silently
  lose an early value response.
- **G11:** a replacement retains a bounded dedicated sync-input queue, sync-first draining, and separate height and
  input-count gauges.
- **G12:** repeated startup at the WAL actor's current height replies with no replay entries and never hangs its caller.
- **G13:** the `Decided` application reply remains asynchronous, and a dropped reply emits an operator-visible error.

### rc.3 diagnostic policy

- Prevote, precommit, rebroadcast, and sync request timeouts use rc.3's informational severity.
- Wrong-peer, wrong-range, and wrong-certificate responses remain warnings and preserve scoring and retry behavior.
- Saturated sync capacity reports inflight and pending height counts, both lowest starts, and the local tip from one
  immutable snapshot; the log also retains request counts, the requested height count, and the configured maximum.
- WAL append, reset, flush, and reply failures remain errors with their causes. Consensus request send and receive
  failures likewise remain errors while returning the exact `Closed`, `Full`, or `Recv` variant.
- These logging decisions do not change return values, coroutine resumption, peer scoring, or retry state.

### Pending Emerald qualification

This Malachite reconciliation does not complete application integration or production qualification. The Emerald
follow-up must still:

- pin the exact candidate Malachite revision;
- run Emerald's k256 address and signed-byte compatibility fixtures against that pin;
- prove application WAL plus redb/history restart compatibility;
- rehearse mixed-version validator operation and rolling replacement; and
- complete the separate production promotion decision and rollout.

Until those steps pass, the fork remains required and this candidate must not be described as production-qualified.

### Local validation record

- At `d1d085a0`, `env RUST_LOG=warn cargo all-tests`: 282 tests passed and 12 were skipped in 1,147.663 seconds.
- Quint 0.33.1 emits traces for imported-module tests; the Starknet part-stream generator filters to its four intended
  scenarios, and both random and specified MBT tests pass.
- `cargo lint`: passed.
- `cargo clippy --tests -- -D warnings`: passed.
- `cargo +nightly fmt --all --check`: passed.
- The focused E2–E6 commands passed, including all 22 post-merge WAL/value-sync scenarios without retry.
- Review follow-up `98c7517`: the six WAL compatibility tests, WAL height test, ten sync lifecycle tests, three
  app-channel request tests, affected-crate all-target/all-feature check, clippy, and formatting check passed.
- The focused asynchronous `Decided` reply regression passed and was mutation-checked against a warning downgrade.

## Value-sync startup recovery

Based on Informal Systems Malachite commit `bcac2b2dbd369a6c29b9151fcd0889b133d7221a`.
Tracked in [interop issue #375](https://github.com/1Money-Co/1money-interoperability-protocol/issues/375).

- Wait for consensus to initialize the restored tip before periodic value-sync requests.
- Validate late responses against the original request, then discard already-decided values or trim their prefix.
- Retain the existing `batch_size * parallel_requests` allowance for inflight and received undecided heights.
- Report separate inflight/pending height totals, their lowest starts, and the local tip when the allowance is full.

These changes adapt invariants verified in Circle Malachite v0.8.1, commit
`f20bebd9c8a7c6a395605bfaa97f7d3a536e3bd3`; they are not a cherry-pick of its newer queue architecture:

- [`maybe_request_values` waits for consensus to start][startup].
- [Height transitions prune obsolete requests][pruning].
- [The sync actor ignores values below the current consensus height][stale].

This fork retains separate inflight and pending-consensus maps, so stale values are filtered at the response boundary
before they can reserve pending capacity. Obsolete inflight requests remain tracked until response or timeout:
removing their IDs alone would classify honest late replies as unknown requests and penalize the serving peers.

[startup]: https://github.com/circlefin/malachite/blob/v0.8.1/code/crates/sync/src/handle.rs#L258
[pruning]: https://github.com/circlefin/malachite/blob/v0.8.1/code/crates/sync/src/state.rs#L280
[stale]: https://github.com/circlefin/malachite/blob/v0.8.1/code/crates/engine/src/sync.rs#L670
[emerald-48]: https://github.com/1Money-Co/om-emerald/issues/48
[pr-3]: https://github.com/1Money-Co/malachite/pull/3
