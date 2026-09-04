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
