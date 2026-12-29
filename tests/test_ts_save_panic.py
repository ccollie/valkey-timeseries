"""A panic while a series is being saved must fail the save.

The panic barrier around the type's `rdb_save` keeps the server up, but the server only learns that
a module value was not written if the IO is marked as failed. Without that it closes the half-written
value, reports success and replaces the last good RDB or AOF with one that does not load.
Driven by `TS._DEBUG PANIC_ON_SERIES_SAVE` (debug mode only)."""

import os

import pytest
from valkey import ResponseError

from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_equal, wait_for_true

KEYS = [b"save:a", b"save:b"]


class TestSeriesSavePanic(ValkeyTimeSeriesTestCaseDebugMode):
    def panic_on_save(self, on):
        assert self.client.execute_command("TS._DEBUG", "PANIC_ON_SERIES_SAVE", int(on)) == b"OK"

    def create_series(self):
        for key in KEYS:
            self.client.execute_command("TS.CREATE", key, "LABELS", "key", key)
            for ts in range(1, 11):
                self.client.execute_command("TS.ADD", key, ts, ts)

    def assert_series_intact(self, client):
        assert sorted(client.keys("*")) == KEYS
        for key in KEYS:
            samples = client.execute_command("TS.RANGE", key, "-", "+")
            assert [ts for ts, _ in samples] == list(range(1, 11))

    def read_rdb(self):
        directory = self.client.config_get("dir")["dir"]
        name = self.client.config_get("dbfilename")["dbfilename"]
        with open(os.path.join(directory, name), "rb") as f:
            return f.read()

    def wait_for_persistence(self, field, value):
        wait_for_equal(lambda: self.client.info("persistence")[field], value, timeout=30)

    def assert_restart_keeps_series(self):
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        self.assert_series_intact(self.client)

    def test_bgsave_fails_and_keeps_the_last_good_rdb(self):
        self.create_series()
        self.client.save()
        good = self.read_rdb()

        self.panic_on_save(True)
        self.client.bgsave()
        self.wait_for_persistence("rdb_bgsave_in_progress", 0)
        assert self.client.info("persistence")["rdb_last_bgsave_status"] == "err"
        assert self.read_rdb() == good
        self.assert_restart_keeps_series()

    def test_save_fails_without_stopping_the_server(self):
        self.create_series()
        self.client.save()
        good = self.read_rdb()

        self.panic_on_save(True)
        with pytest.raises(ResponseError):
            self.client.save()
        assert self.read_rdb() == good
        self.assert_series_intact(self.client)

        # The failure is not sticky.
        self.panic_on_save(False)
        self.client.save()
        self.assert_restart_keeps_series()

    # Without the preamble the series goes through `aof_rewrite`, which serializes it to a string
    # first: a rewrite that only skipped the key would drop it without failing.
    @pytest.mark.parametrize("preamble", ["yes", "no"])
    def test_aof_rewrite_fails_and_keeps_the_last_good_aof(self, preamble):
        self.client.config_set("aof-use-rdb-preamble", preamble)
        self.client.config_set("appendonly", "yes")
        self.wait_for_persistence("aof_rewrite_in_progress", 0)
        self.create_series()

        self.panic_on_save(True)
        self.client.bgrewriteaof()
        self.wait_for_persistence("aof_rewrite_scheduled", 0)
        self.wait_for_persistence("aof_rewrite_in_progress", 0)
        assert self.client.info("persistence")["aof_last_bgrewrite_status"] == "err"

        self.server.args["appendonly"] = "yes"
        self.server.args["aof-use-rdb-preamble"] = preamble
        self.assert_restart_keeps_series()

    def test_dump_is_refused_by_restore(self):
        """`DUMP` cannot report a failed save, so what is pinned is that the server survives it and
        that the payload does not restore."""
        self.create_series()
        self.panic_on_save(True)
        payload = self.client.dump(KEYS[0])
        with pytest.raises(ResponseError, match="Bad data format"):
            self.client.restore("save:copy", 0, payload)
        self.assert_series_intact(self.client)

    def test_full_sync_fails_without_stopping_the_replica(self):
        self.client.config_set("repl-diskless-sync-delay", 0)
        self.create_series()
        self.panic_on_save(True)

        replica, replica_client = self.create_server(
            testdir=self.testdir,
            server_path=self.server.valkey_path,
            args={"loadmodule": self.server.args["loadmodule"]},
        )
        full_syncs = self.client.info("stats")["sync_full"]
        replica_client.execute_command("REPLICAOF", self.server.bind_ip, self.server.port)
        # A second attempt means the first one failed and the replica lived to ask again.
        wait_for_true(lambda: self.client.info("stats")["sync_full"] >= full_syncs + 2, timeout=30)
        assert replica.is_alive()

        self.panic_on_save(False)
        wait_for_equal(
            lambda: replica_client.info("replication")["master_link_status"], "up", timeout=30
        )
        self.assert_series_intact(replica_client)

    def test_switch_needs_debug_mode(self):
        self.create_series()
        self.panic_on_save(True)
        self.client.config_set("ts.debug-mode", "no")
        self.client.save()

    @pytest.mark.parametrize("args", [(), (2,), ("yes",), (1, 1)])
    def test_switch_rejects_bad_arguments(self, args):
        with pytest.raises(ResponseError):
            self.client.execute_command("TS._DEBUG", "PANIC_ON_SERIES_SAVE", *args)
