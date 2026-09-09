use super::fanout_codec::{KeyListResponse, MetaQueryRequest};
use super::fanout_codec::{deserialize_match_filter_options, serialize_match_filter_options};
use super::utils::get_multi_command_targets;
use crate::commands::fanout_codec::query_budget::{FanoutBudget, budget_from_share, usage};
use crate::common::replies::{ReplyContext, reply_with_slice};
use crate::fanout::{FanoutClientCommand, FanoutTarget, NodeInfo};
use crate::fanout::{FanoutCommandResult, FanoutContext};
use crate::series::index::series_keys_by_selectors;
use crate::series::request_types::MatchFilterOptions;
use std::collections::BTreeSet;
use valkey_module::{Context, Status, ValkeyResult};

#[derive(Debug, Default)]
pub struct QueryIndexFanoutCommand {
    options: MatchFilterOptions,
    /// Optional hash tags that scope only the coordinator's fan-out.
    tags: Vec<String>,
    keys: BTreeSet<Vec<u8>>,
    budget: FanoutBudget,
}

impl QueryIndexFanoutCommand {
    pub fn new(options: MatchFilterOptions, tags: Vec<String>) -> Self {
        let budget = FanoutBudget::for_filters(&options.matchers);
        Self {
            budget,
            options,
            tags,
            keys: BTreeSet::new(),
        }
    }
}

crate::fanout::fanout_operation!(QUERY_INDEX_FANOUT, QueryIndexFanoutCommand);

impl FanoutClientCommand for QueryIndexFanoutCommand {
    type Request = MetaQueryRequest;
    type Response = KeyListResponse;

    fn name() -> &'static str {
        "cmd:index_query"
    }

    fn get_local_response(
        ctx: &FanoutContext,
        req: MetaQueryRequest,
    ) -> ValkeyResult<KeyListResponse> {
        let share = req.budget;
        let options = deserialize_match_filter_options(req.range, Some(req.filters))?;
        // The protobuf message owns each key separately.
        let budget = budget_from_share(share, &options.matchers);
        let keys = series_keys_by_selectors(ctx, &options.matchers, options.date_range, &budget)?;
        Ok(KeyListResponse {
            keys: keys.into_vecs(),
            usage: Some(usage(&budget)),
        })
    }

    fn generate_request(&self) -> MetaQueryRequest {
        let (range, filters) = serialize_match_filter_options(&self.options);
        MetaQueryRequest {
            range,
            filters,
            budget: self.budget.share(),
        }
    }

    fn set_target_count(&mut self, target_count: usize) {
        self.budget.set_target_count(target_count);
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        get_multi_command_targets(ctx, &self.tags)
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.budget.add_usage(resp.usage);
        self.keys.extend(resp.keys);
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        if let Err(err) = self.budget.check() {
            return ctx.reply(Err(err));
        }
        ctx.reply_with_array(self.keys.len());
        for key in self.keys.iter() {
            reply_with_slice(ctx, key);
        }
        Status::Ok
    }
}
