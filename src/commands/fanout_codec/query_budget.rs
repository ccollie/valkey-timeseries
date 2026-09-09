use super::generated::{QueryBudgetShare, QueryBudgetUsage};
use crate::config::are_query_limits_enforced;
use crate::labels::filters::SeriesSelector;
use crate::series::query_budget::{QueryBudget, QueryLimits};
use std::time::Duration;
use valkey_module::ValkeyResult;

fn shard_share(limit: u64, target_count: usize) -> u64 {
    if limit == 0 {
        0
    } else {
        limit.div_ceil(target_count.max(1) as u64)
    }
}

fn share_for_targets(budget: &QueryBudget, target_count: usize) -> QueryBudgetShare {
    let limits = budget.limits();
    QueryBudgetShare {
        max_matched_series: shard_share(limits.max_matched_series, target_count),
        max_samples: shard_share(limits.max_samples, target_count),
        // Distinct-value scans happen independently on every shard; this is deliberately
        // not divided like global result cardinality and samples.
        scan_budget: limits.scan_budget,
        deadline_remaining_ms: budget
            .deadline_remaining()
            .map(|remaining| remaining.as_millis().min(u64::MAX as u128) as u64),
    }
}

pub fn budget_from_share(
    share: Option<QueryBudgetShare>,
    filters: &[SeriesSelector],
) -> QueryBudget {
    let Some(share) = share else {
        return QueryBudget::from_config_for_filters(filters);
    };
    QueryBudget::with_limits_for_filters(
        QueryLimits {
            max_matched_series: share.max_matched_series,
            max_samples: share.max_samples,
            scan_budget: share.scan_budget,
            timeout: share.deadline_remaining_ms.map(Duration::from_millis),
        },
        are_query_limits_enforced(),
        filters,
    )
}

pub fn usage(budget: &QueryBudget) -> QueryBudgetUsage {
    let stats = budget.stats();
    QueryBudgetUsage {
        matched_series: stats.matched_series,
        samples: stats.samples,
    }
}

/// The coordinator's side of a fan-out's budget: the undivided limits, and what the nodes say
/// their shares consumed.
#[derive(Debug, Default)]
pub struct FanoutBudget {
    budget: QueryBudget,
    target_count: usize,
    usage: QueryBudgetUsage,
}

impl FanoutBudget {
    pub fn for_filters(filters: &[SeriesSelector]) -> Self {
        Self {
            budget: QueryBudget::from_config_for_filters(filters),
            ..Default::default()
        }
    }

    pub fn set_target_count(&mut self, target_count: usize) {
        self.target_count = target_count;
    }

    /// The share each target is sent.
    pub fn share(&self) -> Option<QueryBudgetShare> {
        Some(share_for_targets(&self.budget, self.target_count))
    }

    /// Add what one target consumed.
    pub fn add_usage(&mut self, usage: Option<QueryBudgetUsage>) {
        if let Some(usage) = usage {
            let total = &mut self.usage;
            total.matched_series = total.matched_series.saturating_add(usage.matched_series);
            total.samples = total.samples.saturating_add(usage.samples);
        }
    }

    /// Check the summed usage against the undivided limits. Call once, before replying: shares
    /// are rounded up, so shards within theirs can still exceed the limit together.
    pub fn check(&self) -> ValkeyResult<()> {
        self.budget.check_matched(self.usage.matched_series)?;
        self.budget.charge_samples(self.usage.samples)?;
        self.budget.check_deadline()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_limits_are_rounded_up_but_scan_budget_is_per_shard() {
        let budget = QueryBudget::with_limits(
            QueryLimits {
                max_matched_series: 10,
                max_samples: 2,
                scan_budget: 99,
                timeout: None,
            },
            true,
        );
        let share = share_for_targets(&budget, 3);
        assert_eq!(share.max_matched_series, 4);
        assert_eq!(share.max_samples, 1);
        assert_eq!(share.scan_budget, 99);
    }

    #[test]
    fn merged_usage_is_checked_against_the_undivided_limit() {
        let mut fanout = FanoutBudget {
            budget: QueryBudget::with_limits(
                QueryLimits {
                    max_matched_series: 10,
                    ..QueryLimits::unlimited()
                },
                true,
            ),
            ..Default::default()
        };
        fanout.set_target_count(3);
        assert_eq!(fanout.share().unwrap().max_matched_series, 4);
        let used = |matched_series| {
            Some(QueryBudgetUsage {
                matched_series,
                samples: 0,
            })
        };
        fanout.add_usage(used(4));
        fanout.add_usage(used(4));
        fanout.add_usage(None);
        assert!(fanout.check().is_ok());
        // Each shard is within its share, but the total is not within the limit.
        fanout.add_usage(used(4));
        let err = fanout.check().expect_err("12 > 10");
        assert!(format!("{err:?}").contains("ts-max-matched-series"));
    }
}
