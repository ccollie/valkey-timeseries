# Filter DoS Remediation Plan

**Status:** PRs 1–8 implemented (items 2.1–2.7 and 2.8a); 2.8b covered by the deferred read path; 2.9 outstanding
**Date:** 2026-09-02 · **updated 2026-09-09**
**Resolves:** the open findings in `filter-dos-audit.md` (since removed from the repo) (F2, F3, F5–F9) and the
`proposal.md` row "No cap on matched series, materialized samples, query range, or matchers; `RM_Yield`
is never called; no query timeout or cancellation."

---

## 0. Where the code is today

The audit's file references have drifted. Current locations for every choke point the plan touches:

| Concern | Current location |
|---|---|
| Selector boundedness (F1, done) | `SeriesSelector::is_bounded` in `src/labels/filters.rs`; enforced by `validate_selector_list` in `src/commands/command_parser.rs:889` |
| Planner "seed with all postings" | `src/series/index/postings/planner.rs:64` — reachable on valid paths (an `Or` branch, or a sibling of a bounded selector), so the F1 backstop sits at `Terms::postings_for_selectors` instead; see §2.2 |
| Label-value scan loop (F3) | `postings_for_label_matching` in `src/series/index/postings/terms.rs:176` |
| Expensive matcher shapes | `handle_regex_equal_match` / `handle_regex_not_equal_match` / `handle_contains` / `handle_not_contains` in `src/series/index/postings/predicate.rs` |
| Bitmap-to-guards choke point (F5, F6) | `series_by_selectors`, `series_keys_by_selectors`, `count_series_by_selectors`, `query_labels_distinct` in `src/series/index/querier.rs`; all funnel through `resolve_series_keys` then `collect_series_from_postings` / `collect_series_keys` / `count_series_from_postings` |
| Per-series materialization (F2) | `handle_non_grouped` (`src/series/mrange.rs:310`) and `handle_grouping` (`:372`, clears `range.count` at `:390`) |
| MDEL path | `delete_series_by_selectors` in `src/series/multi_del.rs` |
| Fanout timeout (F8) | `get_timeout` in `src/fanout/fanout_command.rs:33`; request shape `MultiRangeRequest` in `proto/v1/request.proto:89` |
| Config registration | `ConfigDesc` table in `src/config.rs` (~line 980 onward); atomics + `read_*`/`update_*` pairs above it |
| Blocking-client precedent (F9) | `src/common/block_on_keys.rs`, `src/common/threads/mod.rs`, `src/common/replies/thread_safe_reply_context.rs`, used by `ts_read.rs` and `ts_outliers.rs` |
| `RM_Yield` | Not wrapped by `valkey-module 0.1.11`'s `Context`; the raw binding `ValkeyModule_Yield` exists in the bindgen output |

Nothing in the tree today measures scan work, matched cardinality, or elapsed time inside a filtered
command.

---

## 1. Design: one `QueryBudget` threaded through the pipeline

Rather than five unrelated checks, introduce a single per-command budget object and pass it down the
existing call chain. Every limit is a field on it; every hot loop charges it; every rejection reports
which field tripped.

```rust
// src/series/query_budget.rs (new)
pub struct QueryBudget {
    deadline: Option<Instant>,          // ts-query-timeout-ms
    scan_remaining: Cell<u64>,          // ts-query-scan-budget
    max_matched_series: u64,            // ts-max-matched-series
    samples_remaining: AtomicU64,       // ts-max-query-samples (shared across par workers)
    mode: LimitMode,                    // Enforce | WarnOnly
    stats: QueryStats,                  // scanned, matched, samples, elapsed (for TS.DEBUG / slowlog)
}
```

Key properties:

- **Built once per command** from the live config atomics, at the top of the command handler,
  after argument parsing. Constructing it is a handful of atomic loads.
- **`WarnOnly` mode** makes every `charge*` call log instead of error. This is the rollout lever
  (§4): ship with limits on but `warn-only`, flip to `enforce` a release later.
- **Deadline checks are amortized**: the scan loop and materialization loop check `Instant::now()`
  only every 4096 iterations, so the cost of a disabled or generous deadline is nil.
- **The sample counter is atomic** because `handle_non_grouped` and `handle_grouping` run under
  `orx_parallel`; a `Cell` would not cross the fan-out. The scan counter can stay a `Cell` because
  planning is single-threaded under the postings read lock.
- **Cluster-aware**: the coordinator computes a per-shard share and ships it in the fanout request
  (§2.7), so "max" means the same thing on one node and on twelve.

The `ValkeyError` surfaced on rejection carries the limit name, the configured value, and the observed
value: `TSDB: query exceeded ts-max-matched-series (limit 100000, matched 412873)`.

---

## 2. Work items

Ordered so each step is independently shippable and tested, and so the highest-leverage guards land
first. Items 2.1–2.4 are the P1 the audit asks for; 2.5–2.8 are its P2/P3.

### 2.1 Config surface and the `QueryBudget` type

Add to `src/config.rs`, following the `ts-fanout-command-timeout` / `ts-index-build-max-memory`
patterns already there:

| Config | Type | Default | Min / Max | Live-settable |
|---|---|---|---|---|
| `ts-max-matched-series` | integer | `0` (off) | 0 / 10,000,000 | yes |
| `ts-max-query-samples` | integer | `0` (off) | 0 / 2^40 | yes |
| `ts-query-scan-budget` | integer | `5000000` | 0 (off) / 2^32 | yes |
| `ts-query-timeout-ms` | duration | `0` (off) | 0 / 600000 | yes |
| `ts-max-filters-per-command` | integer | `32` | 1 / 1024 | yes |
| `ts-max-regex-length` | integer | `1024` | 64 / 65536 | yes |
| `ts-query-limit-mode` | enum `enforce` / `warn` | `warn` | | yes |

Also:

- New error constants in `src/error_consts.rs` (one per limit, plus a formatted-`String` variant
  that includes the numbers).
- New module `src/series/query_budget.rs` with `QueryBudget`, `QueryStats`, and `LimitMode`.
- Unit tests for `charge_scan`, `charge_samples`, `check_deadline`, and the warn-only fallthrough.

Nothing else changes yet. This step is pure plumbing and can merge alone.

### 2.2 Stage-1 caps: matcher count and pattern length (closes the open half of F4)

In `parse_series_selector_list` / `validate_selector_list` (`command_parser.rs`):

- Count matchers across every selector in the command (sum over `SeriesSelector::len()` for `And`,
  and over every branch for `Or`); reject above `ts-max-filters-per-command`.
- In `src/labels/regex.rs`'s shared `build()`, reject raw patterns longer than `ts-max-regex-length`
  before calling `RegexBuilder`. This runs before the existing `size_limit` and is the cheap first
  gate.
- Add a defensive guard for the "seed with all postings" path. **As implemented, this is not at
  `planner.rs:64`.** That branch is per *filter group*, and a negative-only group is legitimate on
  live paths: as an `Or` branch, and as a sibling of a bounded selector in a conjunctive list
  (`validate_selector_list` requires only that *one* selector in the list be bounded). Erroring
  there rejects valid queries — five existing Rust tests pin exactly those shapes.

  The guard therefore sits at `Terms::postings_for_selectors`, the whole-query entry point, and
  applies the same rule the parser applies: reject a non-empty selector list with no bounded
  selector anywhere in it. `get_cardinality_by_selectors` was rewired through
  `postings_for_selectors` (it had a hand-rolled intersect loop) so there is one choke point
  rather than two. `planner.rs:64` keeps the `all()` seed, with a comment recording why it is safe
  at that granularity.

Tests: parser tests for both caps; a planner test that builds a `SeriesSelector` directly
(bypassing the parser) and asserts the error, plus its converse — that a negative-only group still
plans when it is a branch or has a bounded sibling.

### 2.3 Matched-series cap at the querier choke point (closes F5, F7, most of F2 blast radius)

**As implemented, the check is inside `Terms::postings_for_selectors`, not repeated at each
`querier.rs` entry.** The plan's per-entry placement is one line in four places that a fifth caller
can forget — and one already does: `TS.CARD` without a date range counts postings through
`TimeSeriesIndex::get_cardinality_by_selectors` and never touches `querier.rs` at all, so a
querier-only cap would leave its most common path uncapped. `TS.LABELSTATS` reaches the planner by
its own route too (`matching_postings` / `stats_by_selectors`).

Charging at the planner's own exit covers every route by construction:

```rust
budget.check_matched(result.cardinality())?;   // O(#containers), before any key is opened
```

It is charged *after* stale masking: a stale id is not a match, and counting one would make the cap
depend on how recently the index was swept.

This bounds every command that resolves a selector list: `TS.MRANGE`, `TS.MREVRANGE`, `TS.MGET`,
`TS.MDEL`, `TS.CARD`, `TS.QUERYINDEX`, `TS.QUERYLABELS`, `TS.LABELSTATS`, and the label-search
family (which goes through `label_search_utils.rs`).

Per-command policy on breach (from audit §6): **error** for MRANGE/MREVRANGE/MGET/MDEL/CARD;
**truncate with a trailing marker** is *not* adopted for QUERYINDEX/label commands in this pass —
error everywhere, because a truncated key list is a correctness hazard for scripts that pipe it into
`TS.MDEL`. Revisit if operators ask.

Signature change: `postings_for_selectors` gains a `&QueryBudget` parameter, threaded from each
command handler through `series_by_selectors` and friends (`series_keys_by_selectors`,
`count_series_by_selectors`, `count_matched_series`, `query_labels_distinct`,
`keys_for_selectors`, `get_cardinality_by_selectors`, `matching_postings`, `stats_by_selectors`,
`delete_series_by_selectors`, `with_matched_series`). 2.4 threads it further, into
`postings_for_label_filters` and the predicate handlers.

Every command handler builds its own with `QueryBudget::from_config()`. `mrange.rs` holds its
budget across the whole query rather than dropping it after the planner call, because 2.5 charges
materialized samples against that same instance.

Tests: Rust tests in `postings_query_tests.rs` with a synthetic index above the cap; pytest
integration tests asserting the error text and that `CONFIG SET ts-max-matched-series 0` disables it.

### 2.4 Scan budget and deadline inside the label-value scan (closes F3)

**Four loops are charged, not one.** `postings_for_label_matching` is the loop the audit names,
but three siblings in `terms.rs` visit candidate label values the same way, and charging only the
first would leave the budget trivially avoidable:

| Loop | Reached by | Why it has to be charged |
|---|---|---|
| `postings_for_label_matching` | `=~`, `!~` with no literal prefix; `contains`; `!contains` | The F3 shape itself |
| `postings_by_prefix_and_predicate` | `=~` *with* a literal prefix | A prefix narrows the scan; it does not bound it |
| `postings_by_prefix` | `^=`, `^~` | `^="a"` over a high-cardinality label visits nearly every value |
| `postings_for_all_label_values` | `l=""`, `l!=""`, `.+` regexes, every negation path | A full scan of one label with no predicate at all |

Each returns `ValkeyResult<PostingsBitmap>`; `predicate.rs` and the planner propagate.
`inverse_postings_for_filter` becomes fallible too. The budget is shared across all matchers in
the command, per audit §5.3, so adding matchers does not multiply the allowance — and a list of N
prefixes is N charged scans.

**Charges are batched, not per iteration.** One atomic `fetch_add` per label value would put a
contended write in the hottest loop in the query engine, beside work as cheap as a `memcmp`. A
`ScanCharge` helper keeps the count in a local and flushes every `CHECKPOINT_INTERVAL`, which is
also where the deadline is checked; the partial batch is flushed at loop exit, without which every
scan under 4096 values would be free. Detection is late by up to one interval, which is the
amortization this section asks for.

**The budget rides on `Terms`, not on each signature.** The scan loops are reached through a dozen
predicate handlers; a budget threaded by hand is one a future handler forgets. `Terms` gains a
`budget` field, set by `Postings::terms_with_budget` on the query path. `Postings::terms()` remains
for non-query callers (the write path, duplicate detection, tests) and hands out a process-wide
unlimited budget — safe precisely because nothing charged against it can trip.

A deadline check also runs once at the planner's exit: a query made only of exact-equality matchers
never enters a charged loop, so without it the timeout would be observed only by queries that were
already being counted.

Stats: record `scanned_values` on `QueryStats` here so 2.6 can expose it.

Tests: as described, plus the converse that makes the point — the same `=~".*zzz"` query returns
*nothing*, so no cap on matched series could ever have bounded it. Also: the shared-budget property
(two scans that each fit do not both fit), prefix scans charged, partial-batch flush, warn mode,
and an already-expired deadline. Note when writing the shared-budget test that the planner
short-circuits as soon as an intersecting matcher comes back empty, so two *matchless* matchers
never run the second scan.

Benchmark in `benches/` for the regex-no-prefix shape so the per-iteration overhead of the charge
is measured, not assumed. **Still outstanding** — the batching makes the overhead a division and a
predictable branch per iteration, but that is an argument, not a measurement.

### 2.5 Sample budget enforced during materialization (closes F2)

In `mrange.rs`:

- Add `budget: &QueryBudget` to `handle_non_grouped` and `handle_grouping`. The `AtomicU64`
  `samples_remaining` is shared by every `orx_parallel` worker.
- Wrap the per-series iterator with a `BudgetedIter` adapter that decrements the shared counter per
  sample (or per row on the multi-aggregation path at `:340`) and stops with an error flag when it
  hits zero. `SampleLimit::apply` is the natural place to compose this, since both paths already
  go through it.
- Because `.map(...).collect()` under `into_par()` cannot return `Result` cheaply, each worker sets a
  shared `AtomicBool` on breach and returns an empty result; `process_mrange` checks the flag after
  `collect()` and returns the error. Peak memory is then `O(budget)` instead of `O(N × COUNT)`,
  which is the property the audit asks for.
- In `handle_grouping`, the pre-reduction per-series read is where the budget matters most, since
  `range.count` is cleared at `:390`. Charging inside the per-series iterator, before reduction,
  covers it.
- `TS.MGET` reads one sample per series and is already bounded by 2.3; no change.
- Deadline check every 4096 samples in the same adapter.

Streaming replies (audit §5.5's structural fix) are **out of scope** for this plan: they conflict
with the parallel fan-out and with the clustered chunk-compression path, and the shared atomic
budget gives the same peak-memory bound without the rewrite.

Tests: Rust test with many small series and `ts-max-query-samples` below the total; pytest test that
`COUNT` alone does not satisfy the budget (i.e. the audit's "operators read COUNT as a total" case is
now an error, not a silent 16 GB allocation).

### 2.6 Observability: counters, `TS.DEBUG`, and a slow-filter log

Without this, the defaults in 2.1 cannot be tuned and the first operator to hit a limit will disable
it.

- Global `AtomicU64` counters per rejection reason (`scan_budget`, `matched_series`,
  `query_samples`, `timeout`, `filters_per_command`, `regex_length`) and per warn-only "would have
  tripped" event. Expose them via a new `query_limits` section in `src/common/module_info.rs` so
  they appear in `INFO`.
- `TS.DEBUG QUERYSTATS <command args...>`: run the planner and cardinality check only (no key opens)
  and return `scanned_values`, `matched_series`, `estimated_cost`, and `elapsed_us`. Lets an operator
  evaluate a filter before running it.
- Slow-filter log: when a filtered command's `QueryStats.elapsed` exceeds a new
  `ts-slow-filter-log-ms` (default `0` = off), log the filter text, matched, scanned, and elapsed at
  `notice` level. This is the data source for choosing the enforce-mode defaults.

**As implemented:** the counters are in `INFO ts_query_limits` and end in `_total`
([reference](info.md#ts_query_limits)). The command is `TS._DEBUG QUERYSTATS`, and its fields are
`scannedValues`, `matchedSeries`, `estimatedCost` and `elapsedUs`.

### 2.7 Cluster composition (closes F8)

- Add `optional QueryBudgetShare budget = 11` to `MultiRangeRequest` and the equivalent field to
  `MultiGetRequest`, `MDelRequest`, `MetaQueryRequest`, `QueryLabelsRequest`, and
  `LabelSearchRequest` in `proto/v1/request.proto`, carrying `max_matched_series`,
  `max_samples`, `scan_budget`, and `deadline_remaining_ms`.
- Coordinator: divide `max_matched_series` and `max_samples` evenly across targeted shards (integer
  division, rounding up so a small limit never becomes zero) and set `deadline_remaining_ms` from
  the coordinator's own deadline. The scan budget is *not* divided: scan work is per-shard and does
  not sum at the coordinator.
- Shard: build its `QueryBudget` from the request field when present, falling back to local config
  when absent (a peer on an older version still works; it just enforces its local limit).
- Coordinator: after merging, re-check the total matched and sample counts against the undivided
  limit. This catches skew where one shard used less than its share and another more.
  **Read commands only — see the `TS.MDEL` carve-out below.**
- Fanout timeout: on `FanoutError::timeout()`, the coordinator today only stops waiting. Shards
  carrying `deadline_remaining_ms` will now stop on their own at roughly the same instant, which is
  the cancellation the audit says is missing. No new RPC is needed.

Two things the plan did not anticipate, both found by the `*_cme` tests below and fixed:

**A shard's breach message was being discarded.** A budget error reaching the coordinator as a
per-shard failure was aggregated into `"Internal error in fanout operation 'mrange'"`, throwing away
the limit name and both numbers — the entire content of the error, per §2.1. Budget errors now carry
a dedicated `ErrorKind::QueryLimit` (classified by the shared `"TSDB: query exceeded ts-"` prefix,
since the messages are dynamic) and surface verbatim via `abort_error`, exactly as key-permission
denials already did. Waiting on the remaining shards is pointless once the limit is blown.

**`TS.MDEL` gets no coordinator re-check.** By the time `reply()` runs, every shard has already
executed its delete; failing there reported an error over a delete that had fully happened, so the
caller believed nothing was removed while the keyspace said otherwise. That is worse than no check —
it is the invisible data loss the audit's error-rather-than-truncate policy for `TS.MDEL` exists to
prevent. The clustered delete is therefore bounded by the *per-shard share*, which each shard charges
pre-flight in `postings_for_selectors`; the undivided global limit cannot be applied to a mutation
after the fact without a two-phase count-then-delete protocol, which is out of scope. The read
commands keep the re-check, where it is free of this hazard.

Tests: `tests/test_ts_query_limits_cme.py` (new). The load-bearing case is
`test_coordinator_catches_a_total_no_shard_exceeded`: 3 shards × 3 series with a limit of 8 gives
each shard a share of `ceil(8/3) = 3`, so every shard matches exactly its share and none trips — the
breach exists only in the sum, which is the skew case the re-check is for. Also covered: the
`K × num_shards` amplification the audit names, all eight fanout commands as a matrix, the scan
budget staying undivided, `TS.MDEL` deleting nothing when rejected, and warn/zero modes.

### 2.8 Yielding and off-thread execution (closes F9 incrementally)

Two stages, the first cheap and the second structural:

**2.8a `RM_Yield` in the hot loops.** Add a thin `Context::yield_to_clients(busy_reply)` wrapper
in `src/common/context.rs` over the raw `ValkeyModule_Yield` binding (the `valkey-module` crate does
not wrap it). Call it from the same amortized checkpoints as the deadline check (every 4096 scan
iterations and every 4096 materialized samples), guarded by a `ts-query-yield-interval` config
(default: yield after 100 ms of elapsed time, `0` = never). `RM_Yield` lets the server process
other clients' commands (replies with `-BUSY` for non-allowed commands), which converts a server-wide
stall into a slow single query. Constraints:

- Yield only when no postings lock is held. The scan loop in `terms.rs` runs *under* the postings
  read lock, and `RM_Yield` can run other module commands that take the write lock. So the scan-loop
  checkpoint may only check the deadline; the **materialization** loop (after `resolve_series_keys`
  releases the guard) is where yields go. Document this on the checkpoint call site.
- `orx_parallel` workers are not the main thread; yield only from the main thread. The
  `handle_non_grouped` fan-out therefore yields *between* batches, not inside workers: chunk `metas`
  into batches of, say, 256 series, yield between batches, and let the atomic sample budget short-
  circuit the remaining batches after a breach.
- Yielding is unsafe while the module holds open `SeriesGuard`s if another command can delete those
  keys. Verify against the existing `block_on_keys.rs` / stale-id machinery before enabling by
  default; if unsafe, keep the flag default at `0` and document.

**As implemented, and what the verification actually found.** The config is
`ts-query-yield-interval-ms` (default `0`); `ClientYielder` in `src/common/context.rs` paces calls
to the existing `yield_gil` wrapper, and only on the main thread. The three constraints resolved like this:

*The `SeriesGuard` question is the important one, and it resolves in favor of yielding.* A
`SeriesGuard` is a raw `*const TimeSeries` into the keyspace with a purely compile-time lifetime
(`series/guard.rs`), and materialization holds one per matched series — so anything freeing a
`TimeSeries` mid-yield would leave them dangling. `COMMAND INFO` on Valkey 9.0.4 shows just twelve
commands flagged `allow-busy` (`auth`, `discard`, `hello`, `multi`, `quit`, `replconf`, `reset`,
`shutdown`, `unwatch`, `watch`, `function|kill`, `script|kill`); `del`, `unlink`,
`flushall`, `set` and `config|set` are all excluded, and no `TS.*` command is registered
`allow-busy`. Measured directly: with `busy-reply-threshold 1`, a `DEL` issued during a yielding
`TS.MRANGE` returned `BUSY TSDB: a time series query is in progress` — the module's own busy
reply — while with yielding off the same `DEL` executed normally.

*The module's own background work cannot fire either.* `background_tasks.rs` drives trim,
stale-id removal and index optimization from a `#[cron_event_handler]`, and the sole
`RM_CreateTimer` callback is the fanout request timeout. Both are *time* events; `RM_Yield`
drives only file events. This matters more than the command question — `process_series_trim`
frees chunks and `remove_stale_series_ids_incremental` takes the postings write lock.

*The scan loop still does not yield*, as the plan requires: it runs under the postings read lock,
and that call site checks the deadline only.

The yield sits between batches of `YIELD_BATCH_SERIES` (256) series in `handle_non_grouped`,
reached through a `BatchBoundary` trait so the batching is unit-testable without the FFI call.
`handle_grouping` is *not* batched — its parallel unit is the group, and the expensive
pre-reduction per-series read is not separable without restructuring the reducer.

The default stays `0`. The safety argument is now measured rather than assumed, but it still
rests on host behavior this module cannot enforce and on a version-specific `allow-busy` set, so
turning it on remains an operator decision.

Tests: Rust unit tests pin that the batched path returns exactly what the single fan-out returns
and that a doomed query stops instead of yielding again; pytest (`TestQueryYield`) pins
result equivalence end-to-end, config bounds, and composition with the sample budget. The `-BUSY`
race is *not* automated — the query would need to run for hundreds of milliseconds to make it
reliable, and the dataset that requires is far too large for the suite (measured: 2000 series x
200 samples answers in ~4 ms). It is the manual measurement recorded above.

**2.8b Blocking-client execution for filtered reads.** Follow the `ts_read.rs` / `ts_outliers.rs`
pattern: resolve keys on the main thread (cheap, index only, ACL check), block the client, do
materialization on the thread pool via `ThreadSafeReplyContext`, unblock with the reply. This is the
proper fix and removes the need for 2.8a on the read path, but `Context` is not `Send` and every
`SeriesGuard` is tied to it, so it requires copying sample data out under the main thread or
adopting the same snapshot approach `fanout_client_command.rs` uses. Scope it as its own follow-on
after 2.1–2.7 are in and measured; `TS.MDEL` stays on the main thread (it mutates keyspace).

> **As implemented: by the deferred read path, not by this plan.** A non-clustered
> `TS.MRANGE`/`TS.MREVRANGE` copies the compressed chunks it needs under the command
> (`RangeSnapshot`), blocks the client, and decodes, aggregates and replies on its own executor
> lane without the GIL. It does so when the request carries enough work to pay for the round trip or
> other clients are competing for the main thread, so there is no option to set. The query's
> `QueryBudget` follows it onto the lane, so the sample budget and the deadline apply there too,
> and a breach is reported to the blocked client.
>
> An earlier version of this work added its own offload behind `ts-query-offload-min-series`, with
> a whole-series `TimeSeries::snapshot()`. Both were dropped in favor of the path above.
>
> **What still runs on the main thread:** a query a snapshot cannot answer
> (`is_snapshot_answerable`) and one that finds the lane full, where 2.8a is the only relief, and a
> query inside `MULTI` or a script, which has none. 2.8a must not yield there: the server asserts
> that no client command is processed during `EXEC`, and aborts. `TS.MDEL` stays there regardless, because it mutates the keyspace.

### 2.9 Cost-based pre-flight rejection (audit §5.4, optional)

`LabelFilter::cost()` in `filters.rs` and label cardinality in `posting_stats.rs` already exist.
Multiply them per matcher, sum per command, and reject above `ts-query-cost-budget` with a message
that names the label, its cardinality, and the suggested fix (add a literal prefix, use `startswith`).
This is a heuristic gate in front of 2.4's exact budget. Ship it last, `warn`-only, and only promote to
`enforce` if the slow-filter log shows it would have caught real queries that the scan budget did not.

---

## 3. Sequencing and PR boundaries

| PR | Contents | Depends on | Behavior change for valid queries | Status |
|---|---|---|---|---|
| 1 | 2.1 config + `QueryBudget` + errors | — | none | **done** |
| 2 | 2.2 stage-1 caps + planner guard | 1 | rejects >32 matchers or >1 KB regex | **done** |
| 3 | 2.3 matched-series cap (warn-only default) | 1 | none in warn mode | **done** |
| 4 | 2.4 scan budget + deadline in scan loop | 1, 3 (signature) | none in warn mode | **done** |
| 5 | 2.5 sample budget in mrange | 1 | none in warn mode | **done** |
| 6 | 2.6 observability | 3, 4, 5 | none | **done** |
| 7 | 2.7 cluster propagation | 3, 4, 5 | none | **done** |
| 8 | 2.8a yield | 5 | none (flag default off; safety now measured) | **done** |
| 9 | 2.8b blocking reads | 8 | latency profile only | **done** by the deferred read path |
| 10 | 2.9 cost pre-flight | 4, 6 | none in warn mode | outstanding |

PRs 1–5 are the minimum to mark the `proposal.md` row closed for caps and timeout. PR 8 closes the
`RM_Yield` clause.

Still outstanding across the done rows, both flagged in place above: the §2.4 benchmark for the
regex-no-prefix shape (the batching argument is reasoned, not measured), and the §5 benchmark and
live-reproduction numbers that are meant to set the enforce-mode defaults. Every limit ships
`warn`-only, so no default depends on those numbers yet — but step 4 of §4 does.

---

## 4. Rollout

1. Land PRs 1–7 with `ts-query-limit-mode warn`. Every limit is evaluated and counted, none is
   enforced except the stage-1 caps (2.2), which have no realistic false-positive case.
2. Run the compat fuzzer and the full pytest suite in both modes. The fuzzer needs the subject in
   `ts-compatibility-mode strict` (see memory); add a run with `ts-query-limit-mode enforce` and
   the defaults from 2.1 to confirm no fuzz-generated query trips a limit spuriously.
3. Gather one release of `INFO ts_query_limits` counters and slow-filter logs from real deployments.
4. Flip `ts-query-limit-mode` default to `enforce` and set `ts-max-matched-series` to `100000` and
   `ts-max-query-samples` based on observed p99 × safety factor. Note in the changelog that
   `COUNT` is per-series and the sample budget is the total.

---

## 5. Test and benchmark plan

- **Unit (Rust)**: `query_budget.rs` charge/deadline/warn semantics; planner guard; scan budget with
  a synthetic high-cardinality label; sample budget under `orx_parallel`; cardinality check before
  any key open (assert via a counting `get_timeseries` shim or by checking that the stale-id list
  stays empty).
- **Integration (pytest)**: every filtered command × every limit: error text, `CONFIG SET` to 0
  disables, `warn` mode logs and succeeds. Cluster variants in the `*_cme` files.
- **Benchmarks**: extend `benches/` with (a) `=~".*zzz"` against 1M distinct values, (b)
  `TS.MRANGE` over 10k series × 10k samples, (c) the same with limits set just above the workload.
  Report p50/p95 and peak RSS before and after PRs 4 and 5. The audit's §8 evidence matrix is
  currently "not benchmarked" for every open finding; these numbers close that gap and set the
  enforce-mode defaults.
- **Live reproduction**: run the audit's canonical queries against a loaded single node and a 3-shard
  cluster before and after, capturing main-thread stall time with `redis-cli --latency` from a second
  client. This is the acceptance test for the `proposal.md` row.

---

## 6. Explicit non-goals

- Streaming replies for `TS.MRANGE` (audit §5.5). The shared atomic sample budget gives the same
  memory bound without restructuring the fan-out.
- A global concurrent-memory budget across commands. Per-command caps plus `maxmemory` are the
  first pass; revisit if counters show concurrency multiplying past the per-command bound.
- Truncate-with-marker semantics for `TS.QUERYINDEX` and label commands. Error everywhere in this
  pass.
- Rewriting `TS.MDEL` to run off-thread.
