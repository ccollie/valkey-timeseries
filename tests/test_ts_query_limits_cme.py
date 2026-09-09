"""Cluster composition of the query resource budgets — §2.7 of
docs/topics/filter-dos-remediation-plan.md, audit finding F8.

The property under test is that a limit means the same thing on one node and on twelve. The
coordinator divides `ts-max-matched-series` and `ts-max-query-samples` into per-shard shares,
ships them in the fanout request, and then re-checks the merged totals against the *undivided*
limit. That second check is the one these tests are really about: without it, per-shard
enforcement of K leaves the coordinator holding K x num_shards, which is precisely the
amplification the audit describes.

The scan budget is deliberately *not* divided — scan work happens independently on each shard
and does not sum at the coordinator — so it is asserted separately.
"""

import pytest
from valkey import ResponseError, ValkeyCluster, Valkey

from valkey_timeseries_test_case import ValkeyTimeSeriesClusterTestCase
from valkeytestframework.conftest import resource_port_tracker


class TestQueryLimitsClusterCME(ValkeyTimeSeriesClusterTestCase):
    # Three series per primary, so every shard matches the same count and no shard is the
    # one that trips. Only the coordinator's sum can catch the breach.
    PER_PRIMARY = 3

    MATCHED_EXCEEDED = "exceeded ts-max-matched-series"
    SAMPLES_EXCEEDED = "exceeded ts-max-query-samples"

    def set_config_everywhere(self, name, value):
        """CONFIG SET is node-local, so a cluster-wide limit has to be set on every primary.

        The coordinator's own value is what bounds the merged result; the shards' values
        matter only as the fallback for a peer that receives no budget in the request.
        """
        for i in range(self.CLUSTER_SIZE):
            self.new_client_for_primary(i).execute_command(
                "CONFIG", "SET", f"ts.{name}", value
            )

    def enforce(self, name, value):
        self.set_config_everywhere(name, value)
        self.set_config_everywhere("ts-query-limit-mode", "enforce")

    def reset(self):
        self.set_config_everywhere("ts-query-limit-mode", "warn")
        self.set_config_everywhere("ts-max-matched-series", 0)
        self.set_config_everywhere("ts-max-query-samples", 0)
        self.set_config_everywhere("ts-query-scan-budget", 5000000)

    def tag_per_primary(self, cluster_client: ValkeyCluster):
        """One hash tag per primary, discovered at runtime.

        The tag -> slot -> node mapping depends on how the harness splits the slot range,
        so hard-coded tags could land two "different" shards on one primary and silently
        turn this into a single-shard test.
        """
        by_node = {}
        for i in range(1000):
            tag = f"tag{i}"
            node = cluster_client.get_node_from_key("{%s}" % tag)
            by_node.setdefault((node.host, node.port), tag)
            if len(by_node) == self.CLUSTER_SIZE:
                break
        assert len(by_node) == self.CLUSTER_SIZE, (
            f"expected one tag per primary, found {len(by_node)}"
        )
        return list(by_node.values())

    def seed(self, cluster_client, samples_per_series=1):
        """`PER_PRIMARY` series on each primary, all matching `job=api`."""
        tags = self.tag_per_primary(cluster_client)
        total = 0
        for tag in tags:
            for i in range(self.PER_PRIMARY):
                key = "{%s}s%d" % (tag, i)
                cluster_client.execute_command(
                    "TS.CREATE", key, "LABELS", "job", "api", "id", f"{tag}-{i}"
                )
                for t in range(samples_per_series):
                    cluster_client.execute_command("TS.ADD", key, 1000 + t, float(t))
                total += 1
        return total

    # ------------------------------------------------------------------ matched series

    def test_coordinator_catches_a_total_no_shard_exceeded(self):
        """The skew case §2.7 exists for.

        With 3 shards x 3 series and a limit of `total - 1`, each shard's share is
        `ceil(8/3) = 3` and every shard matches exactly 3 — so no shard trips its own
        share. The breach exists only in the sum, and only the coordinator can see it.
        """
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        total = self.seed(cluster_client)
        assert total == self.CLUSTER_SIZE * self.PER_PRIMARY

        try:
            self.enforce("ts-max-matched-series", total - 1)
            with pytest.raises(ResponseError, match=self.MATCHED_EXCEEDED):
                client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")

            # At the limit the same query succeeds, which is what proves the failure above
            # was the cap and not the fanout itself.
            self.enforce("ts-max-matched-series", total)
            result = client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
            assert len(result) == total
        finally:
            self.reset()

    def test_limit_is_not_multiplied_by_shard_count(self):
        """The regression the audit names: per-shard enforcement of K yielding K x shards.

        If each shard enforced the *undivided* limit locally, a limit equal to `PER_PRIMARY`
        would let every shard through and the coordinator would return all 9 series. The
        limit has to mean 3 globally, not 3 per shard.
        """
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        total = self.seed(cluster_client)

        try:
            self.enforce("ts-max-matched-series", self.PER_PRIMARY)
            with pytest.raises(ResponseError, match=self.MATCHED_EXCEEDED):
                client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
        finally:
            self.reset()

    @pytest.mark.parametrize(
        "command,args",
        [
            ("TS.QUERYINDEX", ["job=api"]),
            ("TS.MGET", ["FILTER", "job=api"]),
            ("TS.MRANGE", ["-", "+", "FILTER", "job=api"]),
            ("TS.MREVRANGE", ["-", "+", "FILTER", "job=api"]),
            ("TS.CARD", ["FILTER", "job=api"]),
            ("TS.QUERYLABELS", ["LABELS", "FILTER", "job=api"]),
            ("TS.LABELNAMES", ["FILTER", "job=api"]),
            ("TS.LABELVALUES", ["id", "FILTER", "job=api"]),
        ],
    )
    def test_every_fanout_command_composes_the_cap(self, command, args):
        """Each of these is a separate `FanoutClientCommand` with its own request message,
        so the budget share and the coordinator re-check are wired eight times over. This
        matrix is what keeps a newly added fanout command from quietly skipping it.
        """
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        total = self.seed(cluster_client)

        try:
            self.enforce("ts-max-matched-series", total - 1)
            with pytest.raises(ResponseError, match=self.MATCHED_EXCEEDED):
                client.execute_command(command, *args)

            self.enforce("ts-max-matched-series", total)
            client.execute_command(command, *args)
        finally:
            self.reset()

    def test_mdel_is_capped_before_anything_is_deleted(self):
        """TS.MDEL is enforced by the per-shard share, and that check is pre-flight.

        Unlike the read commands, TS.MDEL gets no coordinator-side re-check of the merged
        total: by the time the coordinator merges, every shard has already deleted, and
        failing then would report an error over a delete that fully happened — invisible
        data loss, and strictly worse than not checking. So the binding limit here is the
        share each shard receives, charged before any key is opened.

        The limit is `PER_PRIMARY` so the share (`ceil(3/3) = 1`) is below what each shard
        matches; the second call is the actual assertion, proving the rejected delete
        removed nothing.
        """
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        total = self.seed(cluster_client)

        try:
            self.enforce("ts-max-matched-series", self.PER_PRIMARY)
            with pytest.raises(ResponseError, match=self.MATCHED_EXCEEDED):
                client.execute_command("TS.MDEL", "FILTER", "job=api")

            # Nothing was deleted by the rejected call: all nine series are still here.
            self.enforce("ts-max-matched-series", total)
            assert client.execute_command("TS.MDEL", "FILTER", "job=api") == total
        finally:
            self.reset()

    # ------------------------------------------------------------------ samples

    def test_sample_budget_is_a_global_total(self):
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        samples_each = 4
        total_series = self.seed(cluster_client, samples_per_series=samples_each)
        total_samples = total_series * samples_each

        try:
            self.enforce("ts-max-query-samples", total_samples // 2)
            with pytest.raises(ResponseError, match=self.SAMPLES_EXCEEDED):
                client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")

            self.enforce("ts-max-query-samples", total_samples)
            result = client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
            assert len(result) == total_series
        finally:
            self.reset()

    # ------------------------------------------------------------------ scan budget

    def test_scan_budget_is_per_shard_not_divided(self):
        """Scan work does not sum at the coordinator, so the budget ships undivided.

        A budget of N must therefore allow a query whose *per-shard* scan fits in N, even
        though three shards each spend up to N. Dividing it would make the effective
        allowance shrink as the cluster grows, which is the opposite of what an operator
        setting a scan budget expects.
        """
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        self.seed(cluster_client)

        try:
            # Each shard scans its own PER_PRIMARY distinct `id` values; a budget above that
            # but well below the cluster-wide total must still pass.
            self.enforce("ts-query-scan-budget", self.PER_PRIMARY + 1)
            client.execute_command("TS.QUERYINDEX", "job=api", '{id=~".*-0"}')
        finally:
            self.reset()

    # ------------------------------------------------------------------ modes

    def test_warn_mode_completes_across_the_cluster(self):
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        total = self.seed(cluster_client)

        try:
            self.set_config_everywhere("ts-max-matched-series", 1)
            self.set_config_everywhere("ts-query-limit-mode", "warn")
            result = client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
            assert len(result) == total
        finally:
            self.reset()

    def test_zero_disables_the_cap(self):
        cluster_client = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        total = self.seed(cluster_client)

        try:
            self.set_config_everywhere("ts-query-limit-mode", "enforce")
            self.set_config_everywhere("ts-max-matched-series", 0)
            result = client.execute_command("TS.MRANGE", "-", "+", "FILTER", "job=api")
            assert len(result) == total
        finally:
            self.reset()
