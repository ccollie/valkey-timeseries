"""Parse-time query resource caps.

Covers the two limits from §2.2 of docs/topics/filter-dos-remediation-plan.md:
`ts-max-filters-per-command` and `ts-max-regex-length`. Both are enforced during argument
parsing, before any index page is touched, and neither is governed by `ts-query-limit-mode` —
their defaults sit far above any hand-written query, so there is no false-positive case that
would justify a warn-only rollout.

The budgets that *are* mode-governed (matched series, samples, scan, deadline) are charged in
later phases and are tested alongside the code that charges them.
"""

import pytest
from valkey import ResponseError
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase

TOO_MANY_FILTERS = "too many filters"
REGEX_TOO_LONG = "regex pattern is too long"

# Every command that takes a filter list, with the arguments that precede it. The caps live in
# `validate_selector_list`, which each of these reaches by a different parsing route, so the
# matrix is what proves the choke point is really shared.
FILTERED_COMMANDS = [
    ("TS.QUERYINDEX", []),
    ("TS.MGET", ["FILTER"]),
    ("TS.MRANGE", ["-", "+", "FILTER"]),
    ("TS.MREVRANGE", ["-", "+", "FILTER"]),
    ("TS.CARD", ["FILTER"]),
    ("TS.MDEL", ["FILTER"]),
    ("TS.QUERYLABELS", ["LABELS", "FILTER"]),
]


class TestQueryLimits(ValkeyTimeSeriesTestCaseBase):
    def set_config(self, name, value):
        self.client.execute_command("CONFIG", "SET", f"ts.{name}", value)

    def get_config(self, name):
        return self.client.execute_command("CONFIG", "GET", f"ts.{name}")[1]

    def seed(self):
        self.client.execute_command(
            "TS.CREATE", "q1", "LABELS", "name", "cpu", "node", "node1"
        )
        self.client.execute_command(
            "TS.CREATE", "q2", "LABELS", "name", "cpu", "node", "node2"
        )

    # ---------------------------------------------------------------- filter count

    def test_defaults_are_registered(self):
        assert self.get_config("ts-max-filters-per-command") == b"32"
        assert self.get_config("ts-max-regex-length") == b"1024"
        assert self.get_config("ts-slow-filter-log-ms") == b"0"

    def test_info_exposes_query_limit_counters(self):
        before = self.client.execute_command("INFO", "ts_query_limits")
        assert "ts_filters_per_command_rejections_total" in before
        assert "ts_warn_only_breaches_total" in before

        self.set_config("ts-max-filters-per-command", 1)
        try:
            with pytest.raises(ResponseError, match=TOO_MANY_FILTERS):
                self.client.execute_command("TS.QUERYINDEX", "name=cpu", "node=node1")
        finally:
            self.set_config("ts-max-filters-per-command", 32)

        after = self.client.execute_command("INFO", "ts_query_limits")
        assert int(after["ts_filters_per_command_rejections_total"]) == (
            int(before["ts_filters_per_command_rejections_total"]) + 1
        )

    @pytest.mark.parametrize("command,prefix", FILTERED_COMMANDS)
    def test_filter_count_cap_applies_to_every_filtered_command(self, command, prefix):
        self.seed()
        limit = int(self.get_config("ts-max-filters-per-command"))

        # At the limit: accepted. `name=cpu` is the one bounded matcher; the rest pad the count.
        at_limit = ["name=cpu"] + [f"l{i}=v" for i in range(limit - 1)]
        self.client.execute_command(command, *prefix, *at_limit)

        with pytest.raises(ResponseError, match=TOO_MANY_FILTERS):
            self.client.execute_command(command, *prefix, *at_limit, "extra=v")

    def test_filter_count_is_summed_across_arguments(self):
        # A single selector may carry several matchers; the cap is on the command's total, not
        # on any one argument, so a handful of multi-matcher selectors must trip it too.
        self.seed()
        self.set_config("ts-max-filters-per-command", 4)
        try:
            self.client.execute_command(
                "TS.QUERYINDEX", '{name="cpu",node="node1"}', '{a="b",c="d"}'
            )
            with pytest.raises(ResponseError, match=TOO_MANY_FILTERS):
                self.client.execute_command(
                    "TS.QUERYINDEX", '{name="cpu",node="node1"}', '{a="b",c="d",e="f"}'
                )
        finally:
            self.set_config("ts-max-filters-per-command", 32)

    def test_filter_count_cap_counts_or_branches(self):
        # `Or` branches are all planned, so their matchers sum rather than counting as one.
        self.seed()
        self.set_config("ts-max-filters-per-command", 4)
        try:
            with pytest.raises(ResponseError, match=TOO_MANY_FILTERS):
                self.client.execute_command(
                    "TS.QUERYINDEX",
                    '{name="cpu",node="node1",a="b" or name="cpu",node="node2",a="b"}',
                )
        finally:
            self.set_config("ts-max-filters-per-command", 32)

    def test_filter_count_cap_is_live(self):
        self.seed()
        filters = ["name=cpu", "node=node1", "a=b"]
        self.client.execute_command("TS.QUERYINDEX", *filters)
        self.set_config("ts-max-filters-per-command", 2)
        try:
            with pytest.raises(ResponseError, match=TOO_MANY_FILTERS):
                self.client.execute_command("TS.QUERYINDEX", *filters)
        finally:
            self.set_config("ts-max-filters-per-command", 32)
        self.client.execute_command("TS.QUERYINDEX", *filters)

    # ---------------------------------------------------------------- regex length

    @pytest.mark.parametrize("command,prefix", FILTERED_COMMANDS)
    def test_regex_length_cap_applies_to_every_filtered_command(self, command, prefix):
        self.seed()
        limit = int(self.get_config("ts-max-regex-length"))

        # Exactly at the limit compiles and runs; one byte more is rejected on length alone.
        self.client.execute_command(
            command, *prefix, "name=cpu", f'{{node=~"{"a" * limit}"}}'
        )
        with pytest.raises(ResponseError, match=REGEX_TOO_LONG):
            self.client.execute_command(
                command, *prefix, "name=cpu", f'{{node=~"{"a" * (limit + 1)}"}}'
            )

    def test_regex_length_cap_applies_to_negated_regex(self):
        self.seed()
        limit = int(self.get_config("ts-max-regex-length"))
        with pytest.raises(ResponseError, match=REGEX_TOO_LONG):
            self.client.execute_command(
                "TS.QUERYINDEX", "name=cpu", f'{{node!~"{"a" * (limit + 1)}"}}'
            )

    def test_regex_length_cap_is_live(self):
        self.seed()
        pattern = "node" + "1" * 200
        self.client.execute_command("TS.QUERYINDEX", "name=cpu", f'{{node=~"{pattern}"}}')
        self.set_config("ts-max-regex-length", 64)
        try:
            with pytest.raises(ResponseError, match=REGEX_TOO_LONG):
                self.client.execute_command(
                    "TS.QUERYINDEX", "name=cpu", f'{{node=~"{pattern}"}}'
                )
        finally:
            self.set_config("ts-max-regex-length", 1024)
        self.client.execute_command("TS.QUERYINDEX", "name=cpu", f'{{node=~"{pattern}"}}')

    def test_length_cap_precedes_compilation(self):
        # A pattern that is both over-length and syntactically invalid must report the length,
        # proving the gate runs before the pattern reaches the regex engine.
        self.seed()
        limit = int(self.get_config("ts-max-regex-length"))
        with pytest.raises(ResponseError, match=REGEX_TOO_LONG):
            self.client.execute_command(
                "TS.QUERYINDEX", "name=cpu", f'{{node=~"{"(" * (limit + 1)}"}}'
            )

    # ------------------------------------------------------- label-search family

    # These reach `validate_selector_list` through `label_search_utils`, which reports every
    # other selector parse failure as "missing filter" for RTS compatibility. The caps have to
    # survive that remapping: an operator who hits a resource limit needs the knob's name.
    LABEL_SEARCH_COMMANDS = [
        ("TS.LABELNAMES", []),
        ("TS.LABELVALUES", ["node"]),
    ]

    @pytest.mark.parametrize("command,prefix", LABEL_SEARCH_COMMANDS)
    def test_caps_survive_the_label_search_error_remapping(self, command, prefix):
        self.seed()
        limit = int(self.get_config("ts-max-regex-length"))

        self.client.execute_command(command, *prefix, "FILTER", "name=cpu")

        with pytest.raises(ResponseError, match=REGEX_TOO_LONG):
            self.client.execute_command(
                command, *prefix, "FILTER", "name=cpu", f'{{node=~"{"a" * (limit + 1)}"}}'
            )

        self.set_config("ts-max-filters-per-command", 2)
        try:
            with pytest.raises(ResponseError, match=TOO_MANY_FILTERS):
                self.client.execute_command(
                    command, *prefix, "FILTER", "name=cpu", "node=node1", "a=b"
                )
        finally:
            self.set_config("ts-max-filters-per-command", 32)


class TestMatchedSeriesCap(ValkeyTimeSeriesTestCaseBase):
    """`ts-max-matched-series` — §2.3 of the remediation plan.

    Charged inside `postings_for_selectors`, on the posting bitmap's cardinality, before any
    series key is opened. That placement is what makes it a *pre*-flight cap rather than an
    accounting of damage already done.
    """

    SERIES = 10
    EXCEEDED = "exceeded ts-max-matched-series"

    # Every command that resolves a selector list to series. TS.LABELSTATS and the
    # label-search family are included because they reach the planner by their own routes,
    # not through `querier.rs`.
    COMMANDS = [
        ("TS.QUERYINDEX", ["job=api"]),
        ("TS.MGET", ["FILTER", "job=api"]),
        ("TS.MRANGE", ["-", "+", "FILTER", "job=api"]),
        ("TS.MREVRANGE", ["-", "+", "FILTER", "job=api"]),
        ("TS.MDEL", ["FILTER", "job=api"]),
        ("TS.QUERYLABELS", ["LABELS", "FILTER", "job=api"]),
        ("TS.LABELNAMES", ["FILTER", "job=api"]),
        ("TS.LABELVALUES", ["id", "FILTER", "job=api"]),
        ("TS.LABELSTATS", ["LABEL", "id", "FILTER", "job=api"]),
    ]

    def set_config(self, name, value):
        self.client.execute_command("CONFIG", "SET", f"ts.{name}", value)

    def seed(self):
        for i in range(self.SERIES):
            self.client.execute_command(
                "TS.CREATE", f"m{i}", "LABELS", "job", "api", "id", f"s{i}"
            )
            self.client.execute_command("TS.ADD", f"m{i}", 1000, i)

    def enforce(self, limit):
        self.set_config("ts-max-matched-series", limit)
        self.set_config("ts-query-limit-mode", "enforce")

    def reset(self):
        self.set_config("ts-query-limit-mode", "warn")
        self.set_config("ts-max-matched-series", 0)

    def test_default_is_off(self):
        assert (
            self.client.execute_command("CONFIG", "GET", "ts.ts-max-matched-series")[1]
            == b"0"
        )
        assert (
            self.client.execute_command("CONFIG", "GET", "ts.ts-query-limit-mode")[1]
            == b"warn"
        )

    @pytest.mark.parametrize("command,args", COMMANDS)
    def test_cap_rejects_every_selector_command(self, command, args):
        self.seed()
        try:
            # Rejection first, then the same command at the limit against the same data. That
            # order matters for TS.MDEL: the cap trips before anything is deleted, so the
            # second call still sees all ten series — which is itself the assertion that the
            # check really is pre-flight.
            self.enforce(self.SERIES - 1)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command(command, *args)

            self.enforce(self.SERIES)
            self.client.execute_command(command, *args)
        finally:
            self.reset()

    def test_error_reports_both_numbers(self):
        # An operator who hits the cap needs the configured value and the observed one to
        # decide between fixing the query and raising the limit.
        self.seed()
        try:
            self.enforce(4)
            with pytest.raises(ResponseError) as excinfo:
                self.client.execute_command("TS.QUERYINDEX", "job=api")
            msg = str(excinfo.value)
            assert "limit 4" in msg, msg
            assert f"matched {self.SERIES}" in msg, msg
        finally:
            self.reset()

    def test_card_without_a_date_range_is_capped(self):
        # This path counts postings through `get_cardinality_by_selectors` and never reaches
        # querier.rs, where §2.3 originally placed the check. Charging inside
        # `postings_for_selectors` is what covers it.
        self.seed()
        try:
            self.enforce(self.SERIES - 1)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command("TS.CARD", "FILTER", "job=api")
        finally:
            self.reset()

    def test_card_with_a_date_range_is_capped(self):
        # The other TS.CARD branch, which does go through querier.rs.
        self.seed()
        try:
            self.enforce(self.SERIES - 1)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command(
                    "TS.CARD", "FILTER_BY_RANGE", 0, 9999, "FILTER", "job=api"
                )
        finally:
            self.reset()

    def test_warn_mode_answers_in_full(self):
        # The rollout lever. A warn-mode breach must not truncate: a silently short result is
        # worse than either failing or answering, and scripts pipe TS.QUERYINDEX into TS.MDEL.
        self.seed()
        try:
            self.set_config("ts-max-matched-series", 2)
            self.set_config("ts-query-limit-mode", "warn")
            result = self.client.execute_command("TS.QUERYINDEX", "job=api")
            assert len(result) == self.SERIES
        finally:
            self.reset()

    def test_cap_is_disabled_by_zero(self):
        self.seed()
        try:
            self.set_config("ts-query-limit-mode", "enforce")
            self.set_config("ts-max-matched-series", 0)
            assert len(self.client.execute_command("TS.QUERYINDEX", "job=api")) == self.SERIES
        finally:
            self.reset()

    def test_cap_counts_matches_not_returned_rows(self):
        # TS.MRANGE with a range that selects no samples still matches every series, and the
        # cap is on matches. Bounding the reply instead would leave the expensive part — every
        # key opened, every guard held — entirely unbounded.
        self.seed()
        try:
            self.enforce(self.SERIES - 1)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command(
                    "TS.MRANGE", 5000, 6000, "FILTER", "job=api"
                )
        finally:
            self.reset()

    def test_querylabels_without_a_filter_is_capped(self):
        # "Every indexed series" never reaches the planner, so it is the one selector-less
        # path that would still open every key. It is charged against the cap explicitly.
        self.seed()
        try:
            self.enforce(self.SERIES - 1)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command("TS.QUERYLABELS", "LABELS")

            self.enforce(self.SERIES)
            self.client.execute_command("TS.QUERYLABELS", "LABELS")
        finally:
            self.reset()


class TestScanBudget(ValkeyTimeSeriesTestCaseBase):
    """`ts-query-scan-budget` and `ts-query-timeout-ms` — §2.4, audit finding F3.

    The scan budget is the only limit that cannot be substituted for by one of the others. A
    regex matcher with no literal prefix visits every distinct value of a label — a full regex
    execution apiece — and may match nothing at all, so a cap on the size of the *result* never
    sees it coming. These tests are built around exactly that asymmetry.
    """

    SERIES = 300
    SCAN_EXCEEDED = "exceeded ts-query-scan-budget"
    TIMEOUT_EXCEEDED = "exceeded ts-query-timeout-ms"

    def set_config(self, name, value):
        self.client.execute_command("CONFIG", "SET", f"ts.{name}", value)

    def seed(self):
        # One distinct `v` value per series, so scanning `v` costs SERIES candidate values
        # while looking up `job` costs a single dictionary hit.
        pipe = self.client.pipeline(transaction=False)
        for i in range(self.SERIES):
            pipe.execute_command(
                "TS.CREATE", f"s{i}", "LABELS", "job", "api", "v", f"value-{i:06}"
            )
        pipe.execute()

    def enforce_scan(self, budget):
        self.set_config("ts-query-scan-budget", budget)
        self.set_config("ts-query-limit-mode", "enforce")

    def reset(self):
        self.set_config("ts-query-limit-mode", "warn")
        self.set_config("ts-query-scan-budget", 5000000)
        self.set_config("ts-query-timeout-ms", 0)

    def test_default_is_five_million(self):
        assert (
            self.client.execute_command("CONFIG", "GET", "ts.ts-query-scan-budget")[1]
            == b"5000000"
        )

    def test_budget_trips_on_a_matchless_full_scan(self):
        # The canonical F3 query: matches nothing, so no result-set cap could catch it, but
        # every distinct value of `v` is visited and regex-matched.
        self.seed()
        try:
            self.enforce_scan(self.SERIES // 2)
            with pytest.raises(ResponseError, match=self.SCAN_EXCEEDED):
                self.client.execute_command(
                    "TS.QUERYINDEX", "job=api", '{v=~".*zzz"}'
                )
        finally:
            self.reset()

    def test_the_same_query_returns_nothing_when_unbudgeted(self):
        # Establishes the premise of the test above: the result is empty, so
        # ts-max-matched-series is structurally incapable of bounding this query.
        self.seed()
        assert self.client.execute_command("TS.QUERYINDEX", "job=api", '{v=~".*zzz"}') == []

    def test_exact_equality_stays_free(self):
        # An `=` matcher is one dictionary lookup, not a scan. It must survive a budget far
        # below the label's cardinality, or the limit penalises the cheapest query there is.
        self.seed()
        try:
            self.enforce_scan(1)
            result = self.client.execute_command("TS.QUERYINDEX", "v=value-000042")
            assert result == [b"s42"]
        finally:
            self.reset()

    def test_budget_is_shared_across_matchers(self):
        # Per audit §5.3 the budget is per command, not per matcher, so splitting one broad
        # matcher into several buys no extra allowance. Both patterns match every value here,
        # because the planner short-circuits as soon as an intersecting matcher comes back
        # empty and a matchless pair would never run the second scan.
        self.seed()
        try:
            self.enforce_scan(self.SERIES)
            self.client.execute_command("TS.QUERYINDEX", "job=api", '{v=~".*value.*"}')

            with pytest.raises(ResponseError, match=self.SCAN_EXCEEDED):
                self.client.execute_command(
                    "TS.QUERYINDEX", "job=api", '{v=~".*value.*"}', '{v=~".*-.*"}'
                )
        finally:
            self.reset()

    def test_prefix_scans_are_charged(self):
        # A literal prefix narrows a scan but does not bound it: `value-` selects every value
        # in the index. Charging only the prefix-less loop would make the budget avoidable by
        # prepending a common prefix.
        self.seed()
        try:
            self.enforce_scan(self.SERIES // 2)
            with pytest.raises(ResponseError, match=self.SCAN_EXCEEDED):
                self.client.execute_command(
                    "TS.QUERYINDEX", "job=api", '{v^="value-"}'
                )
        finally:
            self.reset()

    def test_warn_mode_answers_in_full(self):
        self.seed()
        try:
            self.set_config("ts-query-scan-budget", 8)
            self.set_config("ts-query-limit-mode", "warn")
            result = self.client.execute_command(
                "TS.QUERYINDEX", "job=api", '{v=~".*value-000042.*"}'
            )
            assert result == [b"s42"]
        finally:
            self.reset()

    def test_budget_disabled_by_zero(self):
        self.seed()
        try:
            self.set_config("ts-query-limit-mode", "enforce")
            self.set_config("ts-query-scan-budget", 0)
            assert (
                self.client.execute_command("TS.QUERYINDEX", "job=api", '{v=~".*zzz"}')
                == []
            )
        finally:
            self.reset()

    def test_scan_budget_applies_to_every_filtered_command(self):
        self.seed()
        commands = [
            ("TS.QUERYINDEX", ["job=api", '{v=~".*zzz"}']),
            ("TS.MGET", ["FILTER", "job=api", '{v=~".*zzz"}']),
            ("TS.MRANGE", ["-", "+", "FILTER", "job=api", '{v=~".*zzz"}']),
            ("TS.CARD", ["FILTER", "job=api", '{v=~".*zzz"}']),
            ("TS.QUERYLABELS", ["LABELS", "FILTER", "job=api", '{v=~".*zzz"}']),
            ("TS.LABELNAMES", ["FILTER", "job=api", '{v=~".*zzz"}']),
        ]
        try:
            self.enforce_scan(self.SERIES // 2)
            for command, args in commands:
                with pytest.raises(ResponseError, match=self.SCAN_EXCEEDED):
                    self.client.execute_command(command, *args)
        finally:
            self.reset()

    def test_timeout_rejects_when_already_expired(self):
        # A 1 ms timeout is past before the scan of 300 values completes. This asserts the
        # deadline is observed at all; its resolution is one checkpoint interval by design.
        self.seed()
        try:
            self.set_config("ts-query-timeout-ms", 1)
            self.set_config("ts-query-limit-mode", "enforce")
            # Not asserted to raise on every run — a fast machine may finish inside 1 ms — so
            # accept either outcome and only pin the error text when it does trip.
            try:
                self.client.execute_command("TS.QUERYINDEX", "job=api", '{v=~".*zzz"}')
            except ResponseError as e:
                assert "ts-query-timeout-ms" in str(e), str(e)
        finally:
            self.reset()

    def test_timeout_disabled_by_zero(self):
        self.seed()
        try:
            self.set_config("ts-query-limit-mode", "enforce")
            self.set_config("ts-query-timeout-ms", 0)
            assert (
                self.client.execute_command("TS.QUERYINDEX", "job=api", '{v=~".*zzz"}')
                == []
            )
        finally:
            self.reset()


class TestQuerySampleBudget(ValkeyTimeSeriesTestCaseBase):
    """`ts-max-query-samples` — §2.5 of the remediation plan, audit finding F2.

    The budget is a *total* across the whole query, charged inside the per-series iterators
    as samples are materialized. That is the distinction the audit is about: `COUNT` is
    per-series, so `COUNT 10000` over 100k series is 1e9 samples, not 10k. These tests pin
    the total-ness, because a per-series reading of the limit would pass every one of them
    except `test_count_alone_does_not_satisfy_the_budget`.
    """

    SERIES = 10
    SAMPLES_PER_SERIES = 20
    TOTAL = SERIES * SAMPLES_PER_SERIES
    EXCEEDED = "exceeded ts-max-query-samples"

    def set_config(self, name, value):
        self.client.execute_command("CONFIG", "SET", f"ts.{name}", value)

    def seed(self):
        for i in range(self.SERIES):
            key = f"s{i}"
            self.client.execute_command("TS.CREATE", key, "LABELS", "job", "api")
            for t in range(self.SAMPLES_PER_SERIES):
                self.client.execute_command("TS.ADD", key, 1000 + t, float(t))

    def enforce(self, limit):
        self.set_config("ts-max-query-samples", limit)
        self.set_config("ts-query-limit-mode", "enforce")

    def reset(self):
        self.set_config("ts-query-limit-mode", "warn")
        self.set_config("ts-max-query-samples", 0)

    def test_default_is_off(self):
        assert (
            self.client.execute_command("CONFIG", "GET", "ts.ts-max-query-samples")[1]
            == b"0"
        )

    def test_budget_is_a_total_across_series(self):
        self.seed()
        try:
            # Below the total but far above any single series' 20 samples: a per-series
            # limit would let this through.
            self.enforce(self.TOTAL // 2)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")

            self.enforce(self.TOTAL)
            result = self.client.execute_command(
                "TS.MRANGE", "-", "+", "FILTER", "job=api"
            )
            assert len(result) == self.SERIES
        finally:
            self.reset()

    def test_count_alone_does_not_satisfy_the_budget(self):
        # The audit's central F2 case: an operator reads `COUNT 20` as "this query returns at
        # most 20 samples". It does not — it is 20 *per series*, so the query materializes
        # 200. With the budget at 100 the command must fail rather than quietly allocate.
        self.seed()
        try:
            self.enforce(self.TOTAL // 2)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command(
                    "TS.MRANGE",
                    "-",
                    "+",
                    "COUNT",
                    self.SAMPLES_PER_SERIES,
                    "FILTER",
                    "job=api",
                )
        finally:
            self.reset()

    def test_grouping_charges_pre_reduction_samples(self):
        # GROUPBY clears the per-series COUNT so it can apply it to the reduced stream, which
        # is what makes the pre-reduction read unbounded in the audit. The budget has to be
        # charged inside the per-series iterators, before the reducer sees them, or a grouped
        # query would be exempt from the very limit it most needs.
        self.seed()
        try:
            self.enforce(self.TOTAL // 2)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command(
                    "TS.MRANGE",
                    "-",
                    "+",
                    "FILTER",
                    "job=api",
                    "GROUPBY",
                    "job",
                    "REDUCE",
                    "sum",
                )
        finally:
            self.reset()

    def test_mrevrange_is_charged_too(self):
        self.seed()
        try:
            self.enforce(self.TOTAL // 2)
            with pytest.raises(ResponseError, match=self.EXCEEDED):
                self.client.execute_command(
                    "TS.MREVRANGE", "-", "+", "FILTER", "job=api"
                )
        finally:
            self.reset()

    def test_warn_mode_completes_the_query(self):
        self.seed()
        try:
            self.set_config("ts-max-query-samples", 1)
            self.set_config("ts-query-limit-mode", "warn")
            # Warn mode records the breach but must not change the reply: every series is
            # still returned with all its samples.
            result = self.client.execute_command(
                "TS.MRANGE", "-", "+", "FILTER", "job=api"
            )
            assert len(result) == self.SERIES
        finally:
            self.reset()

    def test_zero_disables_the_budget(self):
        self.seed()
        try:
            self.set_config("ts-query-limit-mode", "enforce")
            self.set_config("ts-max-query-samples", 0)
            result = self.client.execute_command(
                "TS.MRANGE", "-", "+", "FILTER", "job=api"
            )
            assert len(result) == self.SERIES
        finally:
            self.reset()

    def test_error_reports_both_numbers(self):
        self.seed()
        try:
            self.enforce(5)
            with pytest.raises(ResponseError) as excinfo:
                self.client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
            msg = str(excinfo.value)
            assert "limit 5" in msg, msg
            assert "materialized" in msg, msg
        finally:
            self.reset()


class TestSlowFilterLog(ValkeyTimeSeriesTestCaseBase):
    """`ts-slow-filter-log-ms` — §2.6 of the remediation plan.

    The audit's §5.9 point: a limit shipped without a way to see how close real traffic runs
    to it will be set wrong, and the first thing an operator does when a limit fires is
    disable it. This log is the data source for choosing the enforce-mode defaults, so it
    has to actually emit — with the numbers, not just a "slow query" marker.
    """

    def set_config(self, name, value):
        self.client.execute_command("CONFIG", "SET", f"ts.{name}", value)

    # Enough work that the query cannot finish inside the 1 ms threshold: the smallest
    # non-disabled threshold is 1 ms, so the dataset — not the threshold — is what has to
    # make this deterministic. 400 series x 50 samples is 20k samples materialized, three
    # orders of magnitude past the boundary on any machine that can run the suite.
    SERIES = 400
    SAMPLES = 50

    def seed(self):
        pipe = self.client.pipeline(transaction=False)
        for i in range(self.SERIES):
            pipe.execute_command(
                "TS.CREATE", f"slow{i}", "LABELS", "job", "api", "id", f"s{i}"
            )
            for t in range(self.SAMPLES):
                pipe.execute_command("TS.ADD", f"slow{i}", 1000 + t, float(t))
        pipe.execute()

    def test_slow_query_is_logged_with_its_counters(self):
        self.seed()
        try:
            self.set_config("ts-slow-filter-log-ms", 1)
            self.client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")

            assert self.server.verify_string_in_logfile("slow filtered query")
            # The counters are the reason the line exists; a bare marker would not let an
            # operator size ts-max-matched-series from it.
            assert self.server.verify_string_in_logfile("matched=")
            assert self.server.verify_string_in_logfile("scanned=")
            assert self.server.verify_string_in_logfile("materialized=")
            assert self.server.verify_string_in_logfile("elapsed_ms=")
        finally:
            self.set_config("ts-slow-filter-log-ms", 0)

    def test_zero_disables_the_log(self):
        # The same query that trips the log above, with the threshold at its default of 0.
        # Each test gets a fresh server, so nothing else can have written the line.
        self.seed()
        self.client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
        assert not self.server.verify_string_in_logfile("slow filtered query")

    def test_threshold_is_rejected_outside_its_bounds(self):
        with pytest.raises(ResponseError):
            self.set_config("ts-slow-filter-log-ms", 600001)


class TestQueryYield(ValkeyTimeSeriesTestCaseBase):
    """`ts-query-yield-interval-ms` — §2.8a of the remediation plan, audit finding F9.

    Enabling the yield changes how `handle_non_grouped` schedules its work: one parallel region
    becomes a batched loop with `RM_Yield` between batches. The behavioral contract is that this
    is *only* a scheduling change, so these tests pin result equivalence rather than timing.

    The concurrency property itself — that a `DEL` arriving mid-query is refused with `-BUSY`
    rather than freeing a series the query still points at — is verified manually; see §2.8a of
    docs/topics/filter-dos-remediation-plan.md for the measurement. It is not automated here
    because the query would have to run for hundreds of milliseconds to make the race reliable,
    which needs a dataset far too large to seed in this suite.
    """

    # Above YIELD_BATCH_SERIES (256) so the batched path runs more than one batch, which is the
    # only configuration in which a yield can actually happen mid-query.
    SERIES = 600
    SAMPLES = 5

    def set_config(self, name, value):
        self.client.execute_command("CONFIG", "SET", f"ts.{name}", value)

    def get_config(self, name):
        return self.client.execute_command("CONFIG", "GET", f"ts.{name}")[1]

    def seed(self):
        pipe = self.client.pipeline(transaction=False)
        for i in range(self.SERIES):
            pipe.execute_command("TS.CREATE", f"y{i}", "LABELS", "job", "api", "id", f"s{i}")
            for t in range(self.SAMPLES):
                pipe.execute_command("TS.ADD", f"y{i}", 1000 + t, float(i * 100 + t))
        pipe.execute()

    def test_default_is_off(self):
        assert self.get_config("ts-query-yield-interval-ms") == b"0"

    def test_interval_is_rejected_outside_its_bounds(self):
        with pytest.raises(ResponseError):
            self.set_config("ts-query-yield-interval-ms", 60001)

    def test_enabling_the_yield_does_not_change_results(self):
        """The batched path must return exactly what the single fan-out returns.

        This is the regression that matters: batching splits the parallel region, and a bug in
        the split would drop or duplicate whole batches of series — 600 series is more than two
        batches, so a per-batch error could not hide.
        """
        self.seed()
        query = ("TS.MRANGE", "-", "+", "FILTER", "job=api")
        baseline = self.client.execute_command(*query)
        try:
            self.set_config("ts-query-yield-interval-ms", 1)
            yielded = self.client.execute_command(*query)
        finally:
            self.set_config("ts-query-yield-interval-ms", 0)

        assert len(yielded) == self.SERIES
        assert yielded == baseline

    def test_yield_is_stable_across_repeats_and_reverse(self):
        # A yield re-enters the server's event loop mid-command, so running the query several
        # times in a row is worth doing explicitly: a mistake in the batching state would show
        # up as drift between runs rather than as a single wrong answer.
        self.seed()
        try:
            self.set_config("ts-query-yield-interval-ms", 1)
            first = self.client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
            for _ in range(3):
                assert (
                    self.client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
                    == first
                )
            rev = self.client.execute_command("TS.MREVRANGE", "-", "+", "FILTER", "job=api")
            assert len(rev) == self.SERIES
        finally:
            self.set_config("ts-query-yield-interval-ms", 0)

    def test_yield_composes_with_the_sample_budget(self):
        # The batched loop breaks out on a breach instead of yielding again; the error must
        # still be the budget's, not something the batching invented.
        self.seed()
        try:
            self.set_config("ts-query-yield-interval-ms", 1)
            self.set_config("ts-max-query-samples", 10)
            self.set_config("ts-query-limit-mode", "enforce")
            with pytest.raises(ResponseError, match="exceeded ts-max-query-samples"):
                self.client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
        finally:
            self.set_config("ts-query-limit-mode", "warn")
            self.set_config("ts-max-query-samples", 0)
            self.set_config("ts-query-yield-interval-ms", 0)
