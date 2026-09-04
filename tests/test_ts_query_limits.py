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
