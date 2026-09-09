//! Per-command resource budget for filtered queries.
//!
//! Every command that accepts a `FILTER` / series-selector argument can be made arbitrarily
//! expensive by a caller who chooses a low-selectivity filter: see
//! `docs/topics/filter-dos-audit.md` for the threat and
//! `docs/topics/filter-dos-remediation-plan.md` for the remediation this type belongs to.
//!
//! The budget is built once per command from the live configuration and threaded down the
//! query pipeline. Four quantities are bounded, because cost accumulates at four different
//! places and a limit at one of them does nothing for the others:
//!
//! | Charged where | Bounded quantity | Config |
//! |---|---|---|
//! | Planning, per candidate label value examined | scan work | `ts-query-scan-budget` |
//! | After planning, on the posting bitmap's cardinality | matched series | `ts-max-matched-series` |
//! | Materialization, per sample or row emitted | resident memory | `ts-max-query-samples` |
//! | Amortized checkpoints in both hot loops | wall clock | `ts-query-timeout-ms` |
//!
//! The scan budget is the one that cannot be substituted for. A regex matcher with no literal
//! prefix visits every distinct value of a label — millions of regex executions — and may
//! match nothing at all, so a cap on the *result* never sees it coming.
//!
//! # Warn mode
//!
//! Under [`QueryLimitMode::Warn`], the default, a breach is recorded and logged but the
//! command still runs to completion. This is what makes the limits deployable: an operator
//! can size them from their own traffic before switching to `enforce`. Callers do not branch
//! on the mode — they propagate the `Result` as usual, and in warn mode the charge methods
//! simply return `Ok`.
//!
//! # Threading
//!
//! Every counter is atomic and every method takes `&self`, so one budget can be shared by the
//! `orx_parallel` fan-out in `mrange.rs` as well as by the single-threaded planner. That is a
//! deliberate choice over cheaper `Cell` counters: a partly-`Cell` budget would not be `Sync`,
//! and the sample charge — the one that most needs to be shared — happens inside the parallel
//! workers.
//!
//! Those workers cannot return a `Result` through the `orx_parallel` combinators. They charge
//! and ignore the result; the driver calls [`QueryBudget::check_breach`] once after collecting
//! and turns the recorded first breach into the command's error.

use crate::common::logging::{log_notice, log_warning};
use crate::config::{
    QueryLimitMode, are_query_limits_enforced, max_matched_series, max_query_samples,
    query_scan_budget, query_timeout, slow_filter_log_threshold,
};
use crate::labels::filters::SeriesSelector;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use valkey_module::ValkeyError;

/// How often a hot loop checks the wall-clock deadline, as an iteration mask.
///
/// A `Instant::now()` is tens of nanoseconds; a scan iteration is a regex execution. Checking
/// every 4096 iterations keeps the deadline's resolution far finer than any timeout worth
/// configuring while amortizing its cost to nothing.
pub const CHECKPOINT_INTERVAL: u64 = 4096;
const CHECKPOINT_MASK: u64 = CHECKPOINT_INTERVAL - 1;

/// Which budget a command exceeded.
///
/// The discriminants are stable because they are stored in an atomic; `0` is reserved for
/// "no breach recorded".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LimitKind {
    MatchedSeries = 1,
    QuerySamples = 2,
    ScanBudget = 3,
    Timeout = 4,
}

const NO_BREACH: u8 = 0;

static MATCHED_SERIES_REJECTIONS: AtomicU64 = AtomicU64::new(0);
static QUERY_SAMPLES_REJECTIONS: AtomicU64 = AtomicU64::new(0);
static SCAN_BUDGET_REJECTIONS: AtomicU64 = AtomicU64::new(0);
static TIMEOUT_REJECTIONS: AtomicU64 = AtomicU64::new(0);
static FILTERS_PER_COMMAND_REJECTIONS: AtomicU64 = AtomicU64::new(0);
static REGEX_LENGTH_REJECTIONS: AtomicU64 = AtomicU64::new(0);
static WARN_ONLY_BREACHES: AtomicU64 = AtomicU64::new(0);

/// Snapshot of process-wide query-limit events, exposed in `INFO ts_query_limits`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueryLimitCounters {
    pub matched_series_rejections: u64,
    pub query_samples_rejections: u64,
    pub scan_budget_rejections: u64,
    pub timeout_rejections: u64,
    pub filters_per_command_rejections: u64,
    pub regex_length_rejections: u64,
    pub warn_only_breaches: u64,
}

pub fn query_limit_counters() -> QueryLimitCounters {
    QueryLimitCounters {
        matched_series_rejections: MATCHED_SERIES_REJECTIONS.load(Ordering::Relaxed),
        query_samples_rejections: QUERY_SAMPLES_REJECTIONS.load(Ordering::Relaxed),
        scan_budget_rejections: SCAN_BUDGET_REJECTIONS.load(Ordering::Relaxed),
        timeout_rejections: TIMEOUT_REJECTIONS.load(Ordering::Relaxed),
        filters_per_command_rejections: FILTERS_PER_COMMAND_REJECTIONS.load(Ordering::Relaxed),
        regex_length_rejections: REGEX_LENGTH_REJECTIONS.load(Ordering::Relaxed),
        warn_only_breaches: WARN_ONLY_BREACHES.load(Ordering::Relaxed),
    }
}

/// Record an unconditional parser rejection.
pub fn record_filters_per_command_rejection() {
    FILTERS_PER_COMMAND_REJECTIONS.fetch_add(1, Ordering::Relaxed);
}

/// Record an unconditional raw-regex-length rejection.
pub fn record_regex_length_rejection() {
    REGEX_LENGTH_REJECTIONS.fetch_add(1, Ordering::Relaxed);
}

impl LimitKind {
    /// The configuration parameter that sets this limit. Named in the error so an operator
    /// who hits it knows which knob to turn.
    pub fn config_name(self) -> &'static str {
        match self {
            LimitKind::MatchedSeries => "ts-max-matched-series",
            LimitKind::QuerySamples => "ts-max-query-samples",
            LimitKind::ScanBudget => "ts-query-scan-budget",
            LimitKind::Timeout => "ts-query-timeout-ms",
        }
    }

    /// How the observed quantity is described in the error: "matched 412873", "elapsed 5312ms".
    fn observed_label(self) -> &'static str {
        match self {
            LimitKind::MatchedSeries => "matched",
            LimitKind::QuerySamples => "materialized",
            LimitKind::ScanBudget => "examined",
            LimitKind::Timeout => "elapsed",
        }
    }

    /// The unit suffix on both numbers, if any.
    fn unit(self) -> &'static str {
        match self {
            LimitKind::Timeout => "ms",
            _ => "",
        }
    }

    fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(LimitKind::MatchedSeries),
            2 => Some(LimitKind::QuerySamples),
            3 => Some(LimitKind::ScanBudget),
            4 => Some(LimitKind::Timeout),
            _ => None,
        }
    }

    /// Bit for this kind in the warn-once mask.
    fn warn_bit(self) -> u8 {
        1 << (self as u8)
    }

    fn rejection_counter(self) -> &'static AtomicU64 {
        match self {
            LimitKind::MatchedSeries => &MATCHED_SERIES_REJECTIONS,
            LimitKind::QuerySamples => &QUERY_SAMPLES_REJECTIONS,
            LimitKind::ScanBudget => &SCAN_BUDGET_REJECTIONS,
            LimitKind::Timeout => &TIMEOUT_REJECTIONS,
        }
    }
}

/// The limits a budget enforces, resolved from configuration.
///
/// Split out from [`QueryBudget`] so that a caller can override them: tests construct them
/// directly, and the cluster coordinator will divide them into per-shard shares to ship in
/// the fanout request, so that "max" means the same thing on one node and on twelve.
///
/// `0` means "no limit" for each of the three counts; `None` means no deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryLimits {
    pub max_matched_series: u64,
    pub max_samples: u64,
    pub scan_budget: u64,
    pub timeout: Option<Duration>,
}

impl QueryLimits {
    /// The limits currently configured on this node.
    pub fn from_config() -> Self {
        Self {
            max_matched_series: max_matched_series(),
            max_samples: max_query_samples(),
            scan_budget: query_scan_budget(),
            timeout: query_timeout(),
        }
    }

    /// Limits that never trip. Used by internal callers that are not serving a client
    /// command (background maintenance, replication apply) and by tests.
    pub const fn unlimited() -> Self {
        Self {
            max_matched_series: 0,
            max_samples: 0,
            scan_budget: 0,
            timeout: None,
        }
    }

    /// True when no limit is set at all, so a budget built from these can skip its
    /// bookkeeping entirely.
    pub fn is_unlimited(&self) -> bool {
        self.max_matched_series == 0
            && self.max_samples == 0
            && self.scan_budget == 0
            && self.timeout.is_none()
    }
}

impl Default for QueryLimits {
    fn default() -> Self {
        Self::unlimited()
    }
}

/// What a command actually consumed. Snapshot of a [`QueryBudget`]'s counters, for the
/// slow-filter log and `TS.DEBUG`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueryStats {
    /// Candidate label values examined while planning.
    pub scanned_values: u64,
    /// Series the selectors matched, as reported to [`QueryBudget::check_matched`].
    pub matched_series: u64,
    /// Samples or rows materialized.
    pub samples: u64,
    /// Wall-clock time since the budget was created.
    pub elapsed: Duration,
    /// The first limit exceeded, if any. Set in warn mode too.
    pub breach: Option<LimitKind>,
}

/// A single filtered command's resource budget. See the module documentation.
#[derive(Debug)]
pub struct QueryBudget {
    limits: QueryLimits,
    started: Instant,
    deadline: Option<Instant>,
    enforcing: bool,
    scanned: AtomicU64,
    matched: AtomicU64,
    samples: AtomicU64,
    /// The first [`LimitKind`] exceeded, or [`NO_BREACH`]. Written once, by whichever thread
    /// wins the compare-exchange.
    breach_kind: AtomicU8,
    breach_limit: AtomicU64,
    breach_observed: AtomicU64,
    /// Bitmask of kinds already logged, so a breach inside a hot loop logs once rather than
    /// once per iteration.
    warned: AtomicU8,
    filter_summary: Option<String>,
}

impl QueryBudget {
    /// The budget for a command starting now, from the live configuration.
    pub fn from_config() -> Self {
        Self::with_limits(QueryLimits::from_config(), are_query_limits_enforced())
    }

    /// The budget for a selector-bearing command, retaining compact query context for the
    /// optional slow-filter notice.
    pub fn from_config_for_filters(filters: &[SeriesSelector]) -> Self {
        let mut budget = Self::from_config();
        budget.filter_summary = filter_summary(filters);
        budget
    }

    /// A budget that never trips. For callers that are not serving a client command, and for
    /// tests of code paths that are not about limits.
    pub fn unlimited() -> Self {
        Self::with_limits(QueryLimits::unlimited(), false)
    }

    /// A budget with explicit limits, bypassing configuration. `enforcing` selects
    /// [`QueryLimitMode::Enforce`] over the default `Warn`.
    pub fn with_limits(limits: QueryLimits, enforcing: bool) -> Self {
        let started = Instant::now();
        Self {
            deadline: limits.timeout.map(|t| started + t),
            limits,
            started,
            enforcing,
            scanned: AtomicU64::new(0),
            matched: AtomicU64::new(0),
            samples: AtomicU64::new(0),
            breach_kind: AtomicU8::new(NO_BREACH),
            breach_limit: AtomicU64::new(0),
            breach_observed: AtomicU64::new(0),
            warned: AtomicU8::new(0),
            filter_summary: None,
        }
    }

    pub fn with_limits_for_filters(
        limits: QueryLimits,
        enforcing: bool,
        filters: &[SeriesSelector],
    ) -> Self {
        let mut budget = Self::with_limits(limits, enforcing);
        budget.filter_summary = filter_summary(filters);
        budget
    }

    pub fn limits(&self) -> QueryLimits {
        self.limits
    }

    pub fn mode(&self) -> QueryLimitMode {
        if self.enforcing {
            QueryLimitMode::Enforce
        } else {
            QueryLimitMode::Warn
        }
    }

    /// Charge `n` candidate label values against the scan budget.
    ///
    /// Callers in a tight loop may batch: charging 4096 once is equivalent to charging 1 four
    /// thousand times, and the budget is shared across every matcher in the command so that
    /// sending more matchers does not buy more allowance.
    #[inline]
    pub fn charge_scan(&self, n: u64) -> Result<(), ValkeyError> {
        let observed = self.scanned.fetch_add(n, Ordering::Relaxed) + n;
        self.check_count(LimitKind::ScanBudget, self.limits.scan_budget, observed)
    }

    /// Charge `n` materialized samples or rows.
    #[inline]
    pub fn charge_samples(&self, n: u64) -> Result<(), ValkeyError> {
        let observed = self.samples.fetch_add(n, Ordering::Relaxed) + n;
        self.check_count(LimitKind::QuerySamples, self.limits.max_samples, observed)
    }

    /// Take back `n` samples charged for work that is about to be done, and charged, again.
    pub fn refund_samples(&self, n: u64) {
        self.samples.fetch_sub(n, Ordering::Relaxed);
    }

    /// Record how many series the selectors matched and check it against
    /// `ts-max-matched-series`.
    ///
    /// Unlike the charge methods this *sets* rather than accumulates: it is called once per
    /// command, with a bitmap cardinality, before any key is opened.
    pub fn check_matched(&self, matched: u64) -> Result<(), ValkeyError> {
        self.matched.store(matched, Ordering::Relaxed);
        self.check_count(
            LimitKind::MatchedSeries,
            self.limits.max_matched_series,
            matched,
        )
    }

    /// Fail if the wall-clock deadline has passed.
    ///
    /// Prefer [`QueryBudget::checkpoint`] inside a loop: this call is only cheap relative to
    /// the work it guards.
    #[inline]
    pub fn check_deadline(&self) -> Result<(), ValkeyError> {
        let Some(deadline) = self.deadline else {
            return Ok(());
        };
        let now = Instant::now();
        if now < deadline {
            return Ok(());
        }
        let elapsed_ms = now.duration_since(self.started).as_millis() as u64;
        let limit_ms = self
            .limits
            .timeout
            .map(|t| t.as_millis() as u64)
            .unwrap_or(0);
        self.record_breach(LimitKind::Timeout, limit_ms, elapsed_ms)
    }

    /// Deadline check, amortized over a loop. Pass the loop's iteration counter; the deadline
    /// is read once every [`CHECKPOINT_INTERVAL`] iterations.
    ///
    /// The check is skipped entirely when no deadline is configured, so an untimed query pays
    /// one predictable branch per iteration.
    #[inline]
    pub fn checkpoint(&self, iteration: u64) -> Result<(), ValkeyError> {
        if self.deadline.is_some() && iteration & CHECKPOINT_MASK == 0 {
            return self.check_deadline();
        }
        Ok(())
    }

    /// The first breach recorded, as an error, or `Ok` if there was none.
    ///
    /// For the parallel materialization path, whose workers cannot propagate a `Result`: they
    /// charge and discard, the driver calls this once after collecting. In warn mode this
    /// returns `Ok` even after a breach, exactly as the charge methods do.
    pub fn check_breach(&self) -> Result<(), ValkeyError> {
        if !self.enforcing {
            return Ok(());
        }
        match self.breach() {
            Some(kind) => Err(self.breach_error(kind)),
            None => Ok(()),
        }
    }

    /// The first limit exceeded, if any. Set in both modes, so this is not the same question
    /// as "did the command fail".
    pub fn breach(&self) -> Option<LimitKind> {
        LimitKind::from_u8(self.breach_kind.load(Ordering::Relaxed))
    }

    /// True when any budget has been exceeded. Lets a parallel worker abandon its remaining
    /// work early instead of finishing a query that is already doomed.
    #[inline]
    pub fn is_exhausted(&self) -> bool {
        self.breach_kind.load(Ordering::Relaxed) != NO_BREACH
    }

    /// Whether a worker should abandon remaining work. Warn-mode breaches are recorded but
    /// must not change the command's result.
    #[inline]
    pub fn should_abort(&self) -> bool {
        self.enforcing && self.is_exhausted()
    }

    /// Time left before the deadline, or `None` when no deadline is set. Zero once passed.
    ///
    /// The cluster coordinator ships this to shards so that they stop on their own rather
    /// than running to completion after the coordinator has already given up waiting.
    pub fn deadline_remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(Instant::now()))
    }

    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    pub fn stats(&self) -> QueryStats {
        QueryStats {
            scanned_values: self.scanned.load(Ordering::Relaxed),
            matched_series: self.matched.load(Ordering::Relaxed),
            samples: self.samples.load(Ordering::Relaxed),
            elapsed: self.elapsed(),
            breach: self.breach(),
        }
    }

    /// Shared tail of the three count-based limits. `limit == 0` means unlimited.
    #[inline]
    fn check_count(&self, kind: LimitKind, limit: u64, observed: u64) -> Result<(), ValkeyError> {
        if limit == 0 || observed <= limit {
            return Ok(());
        }
        self.record_breach(kind, limit, observed)
    }

    /// Record a breach, log it the first time this kind trips, and produce the error if
    /// enforcing.
    #[cold]
    fn record_breach(&self, kind: LimitKind, limit: u64, observed: u64) -> Result<(), ValkeyError> {
        // Only the first breach is kept: it is the one that caused the command to stop, and
        // in warn mode it is the one worth reporting. The CAS makes the winner the sole
        // writer of the accompanying numbers, so they can never describe a different kind.
        if self
            .breach_kind
            .compare_exchange(NO_BREACH, kind as u8, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            self.breach_limit.store(limit, Ordering::Relaxed);
            self.breach_observed.store(observed, Ordering::Relaxed);
            if self.enforcing {
                kind.rejection_counter().fetch_add(1, Ordering::Relaxed);
            } else {
                WARN_ONLY_BREACHES.fetch_add(1, Ordering::Relaxed);
            }
        }

        if !self.enforcing {
            // Warn once per kind. A scan-budget breach is reached inside a loop that keeps
            // running in warn mode, so logging per charge would flood the log with one line
            // per label value.
            let bit = kind.warn_bit();
            if self.warned.fetch_or(bit, Ordering::Relaxed) & bit == 0 {
                log_warning(format!(
                    "TSDB: query would have been rejected by {} ({}), but ts-query-limit-mode is \
                     warn, so the command was allowed to complete",
                    kind.config_name(),
                    describe_breach(kind, limit, observed)
                ));
            }
            return Ok(());
        }

        Err(self.breach_error(kind))
    }

    /// The error for a recorded breach. Reports both numbers, because an operator who hits a
    /// limit needs the configured value and the observed one to decide whether to fix the
    /// query or raise the limit.
    fn breach_error(&self, kind: LimitKind) -> ValkeyError {
        let limit = self.breach_limit.load(Ordering::Relaxed);
        let observed = self.breach_observed.load(Ordering::Relaxed);
        ValkeyError::String(format!(
            "TSDB: query exceeded {} ({})",
            kind.config_name(),
            describe_breach(kind, limit, observed)
        ))
    }
}

impl Drop for QueryBudget {
    fn drop(&mut self) {
        let Some(threshold) = slow_filter_log_threshold() else {
            return;
        };
        let stats = self.stats();
        if stats.elapsed < threshold {
            return;
        }
        log_notice(format!(
            "TSDB: slow filtered query filters={} matched={} scanned={} materialized={} elapsed_ms={} breach={}",
            self.filter_summary.as_deref().unwrap_or("<none>"),
            stats.matched_series,
            stats.scanned_values,
            stats.samples,
            stats.elapsed.as_millis(),
            stats.breach.map_or("none", LimitKind::config_name),
        ));
    }
}

impl Default for QueryBudget {
    fn default() -> Self {
        Self::unlimited()
    }
}

/// The filters as the slow-filter notice prints them. `None`, without rendering anything, while
/// that log is disabled.
fn filter_summary(filters: &[SeriesSelector]) -> Option<String> {
    if filters.is_empty() || slow_filter_log_threshold().is_none() {
        return None;
    }
    Some(
        filters
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" "),
    )
}

/// `limit 100000, matched 412873` — the parenthesized half of every breach message, shared so
/// the log line and the client error cannot describe the same breach differently.
fn describe_breach(kind: LimitKind, limit: u64, observed: u64) -> String {
    let unit = kind.unit();
    format!(
        "limit {limit}{unit}, {} {observed}{unit}",
        kind.observed_label()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(matched: u64, samples: u64, scan: u64) -> QueryLimits {
        QueryLimits {
            max_matched_series: matched,
            max_samples: samples,
            scan_budget: scan,
            timeout: None,
        }
    }

    #[test]
    fn unlimited_budget_never_trips() {
        let budget = QueryBudget::unlimited();
        assert!(budget.charge_scan(u64::MAX / 2).is_ok());
        assert!(budget.charge_samples(u64::MAX / 2).is_ok());
        assert!(budget.check_matched(u64::MAX / 2).is_ok());
        assert!(budget.check_deadline().is_ok());
        assert!(budget.check_breach().is_ok());
        assert!(!budget.is_exhausted());
        assert_eq!(budget.breach(), None);
        assert!(QueryLimits::unlimited().is_unlimited());
    }

    #[test]
    fn scan_budget_trips_when_exceeded_and_not_before() {
        let budget = QueryBudget::with_limits(limits(0, 0, 10), true);
        // The budget is a total, so charges accumulate across calls the way separate
        // matchers in one command do.
        assert!(budget.charge_scan(6).is_ok());
        assert!(
            budget.charge_scan(4).is_ok(),
            "exactly at the limit is fine"
        );
        let err = budget.charge_scan(1).expect_err("11 > 10 must trip");
        let msg = format!("{err:?}");
        assert!(msg.contains("ts-query-scan-budget"), "{msg}");
        assert!(msg.contains("limit 10"), "{msg}");
        assert!(msg.contains("examined 11"), "{msg}");
        assert_eq!(budget.breach(), Some(LimitKind::ScanBudget));
        assert!(budget.is_exhausted());
    }

    #[test]
    fn matched_series_and_sample_limits_are_independent() {
        let budget = QueryBudget::with_limits(limits(100, 5, 0), true);
        assert!(budget.check_matched(100).is_ok());
        let err = budget.charge_samples(6).expect_err("6 > 5 must trip");
        assert!(format!("{err:?}").contains("ts-max-query-samples"));
        assert_eq!(budget.breach(), Some(LimitKind::QuerySamples));

        let budget = QueryBudget::with_limits(limits(100, 5, 0), true);
        let err = budget.check_matched(101).expect_err("101 > 100 must trip");
        let msg = format!("{err:?}");
        assert!(msg.contains("ts-max-matched-series"), "{msg}");
        assert!(msg.contains("matched 101"), "{msg}");
    }

    /// The whole point of warn mode: the breach is recorded and visible, but nothing fails.
    #[test]
    fn warn_mode_records_the_breach_without_failing() {
        let budget = QueryBudget::with_limits(limits(1, 1, 1), false);
        assert!(budget.charge_scan(1_000).is_ok());
        assert!(budget.charge_samples(1_000).is_ok());
        assert!(budget.check_matched(1_000).is_ok());
        assert!(budget.check_breach().is_ok(), "warn mode never errors");

        // ...but the breach is still observable, which is what makes the mode useful for
        // sizing the limits before enforcing them.
        assert!(budget.is_exhausted());
        assert_eq!(budget.breach(), Some(LimitKind::ScanBudget));
        let stats = budget.stats();
        assert_eq!(stats.scanned_values, 1_000);
        assert_eq!(stats.samples, 1_000);
        assert_eq!(stats.matched_series, 1_000);
        assert_eq!(stats.breach, Some(LimitKind::ScanBudget));
    }

    #[test]
    fn only_the_first_breach_is_kept() {
        let budget = QueryBudget::with_limits(limits(1, 1, 1), false);
        assert!(budget.charge_samples(9).is_ok());
        assert!(budget.charge_scan(9).is_ok());
        assert_eq!(
            budget.breach(),
            Some(LimitKind::QuerySamples),
            "the first limit exceeded is the one reported"
        );
        // And the numbers describe that same kind, not the later one.
        let budget2 = QueryBudget::with_limits(limits(1, 1, 1), true);
        assert!(budget2.charge_samples(9).is_err());
        let msg = format!("{:?}", budget2.check_breach().unwrap_err());
        assert!(msg.contains("ts-max-query-samples"), "{msg}");
        assert!(msg.contains("materialized 9"), "{msg}");
    }

    #[test]
    fn deadline_trips_once_elapsed() {
        let budget = QueryBudget::with_limits(
            QueryLimits {
                timeout: Some(Duration::from_millis(0)),
                ..QueryLimits::unlimited()
            },
            true,
        );
        let err = budget
            .check_deadline()
            .expect_err("a zero-length deadline is already past");
        let msg = format!("{err:?}");
        assert!(msg.contains("ts-query-timeout-ms"), "{msg}");
        assert!(
            msg.contains("ms"),
            "durations are reported with a unit: {msg}"
        );
        assert_eq!(budget.breach(), Some(LimitKind::Timeout));
    }

    #[test]
    fn checkpoint_only_samples_the_clock_periodically() {
        let budget = QueryBudget::with_limits(
            QueryLimits {
                timeout: Some(Duration::from_millis(0)),
                ..QueryLimits::unlimited()
            },
            true,
        );
        // Iteration 0 lands on the interval boundary and sees the passed deadline.
        assert!(budget.checkpoint(0).is_err());
        // Iterations between boundaries do not read the clock at all.
        assert!(budget.checkpoint(1).is_ok());
        assert!(budget.checkpoint(CHECKPOINT_INTERVAL - 1).is_ok());
        assert!(budget.checkpoint(CHECKPOINT_INTERVAL).is_err());
    }

    #[test]
    fn checkpoint_is_free_without_a_deadline() {
        let budget = QueryBudget::with_limits(limits(0, 0, 0), true);
        for i in 0..(CHECKPOINT_INTERVAL * 2) {
            assert!(budget.checkpoint(i).is_ok());
        }
    }

    #[test]
    fn deadline_remaining_is_none_without_a_timeout_and_saturates_at_zero() {
        assert_eq!(QueryBudget::unlimited().deadline_remaining(), None);

        let expired = QueryBudget::with_limits(
            QueryLimits {
                timeout: Some(Duration::from_millis(0)),
                ..QueryLimits::unlimited()
            },
            true,
        );
        assert_eq!(expired.deadline_remaining(), Some(Duration::ZERO));

        let live = QueryBudget::with_limits(
            QueryLimits {
                timeout: Some(Duration::from_secs(60)),
                ..QueryLimits::unlimited()
            },
            true,
        );
        let remaining = live.deadline_remaining().expect("a deadline is set");
        assert!(remaining > Duration::ZERO && remaining <= Duration::from_secs(60));
    }

    /// A budget is shared by the parallel materialization workers, so it has to be `Sync`.
    /// This is why the counters are atomics rather than cells.
    #[test]
    fn budget_is_shareable_across_threads() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<QueryBudget>();

        let budget = QueryBudget::with_limits(limits(0, 100, 0), true);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..50 {
                        // Workers discard the result; the driver checks once at the end.
                        let _ = budget.charge_samples(1);
                    }
                });
            }
        });
        assert_eq!(budget.stats().samples, 200);
        assert!(budget.check_breach().is_err(), "200 > 100");
    }

    #[test]
    fn limit_kinds_round_trip_through_their_discriminants() {
        for kind in [
            LimitKind::MatchedSeries,
            LimitKind::QuerySamples,
            LimitKind::ScanBudget,
            LimitKind::Timeout,
        ] {
            assert_eq!(LimitKind::from_u8(kind as u8), Some(kind));
            assert!(kind.config_name().starts_with("ts-"));
        }
        assert_eq!(LimitKind::from_u8(NO_BREACH), None);
        assert_eq!(LimitKind::from_u8(99), None);
    }
}
