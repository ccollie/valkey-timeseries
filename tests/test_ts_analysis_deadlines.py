"""Deadlines and the horizon cap across the analysis commands that run on the pool.

TIMEOUT firing was only exercised for AUTOFORECAST, TREND, DECOMPOSE and PERIODS, and the live
`ts-forecast-max-horizon` setting only for FORECAST. These cover the rest. Each timeout case uses
a 1 ms deadline on work that takes far longer, so getting the timeout error at all shows the reply
did not wait for the job, whatever the speed of the machine.
"""
import pytest
from valkey import ResponseError

from common import wait_for_analysis_pool_idle
from data_helpers import create_large_seasonal_series, create_linear_series
from valkey_timeseries_test_case import (
    ValkeyTimeSeriesTestCaseBase,
    ValkeyTimeSeriesTestCaseDebugMode,
)
from valkeytestframework.conftest import resource_port_tracker

TIMED_OUT = "timed out before the result was ready"
HORIZON_CONFIG = "ts.ts-forecast-max-horizon"


class TestAnalysisDeadlines(ValkeyTimeSeriesTestCaseBase):

    # Each takes roughly a second on 20k samples (release build, M-series laptop). A fast
    # job can finish and unblock the client before the server processes a 1 ms deadline, so
    # the work must be slow, not just "not instant".
    @pytest.mark.parametrize("argv", [
        ["TS.FORECAST", "s", "-", "+", "MODELS", "AutoTBATS(44)", "HORIZON", 5],
        ["TS.BACKTEST", "s", "-", "+", "MODELS", "MSTL(44,635)", "HORIZON", 24, "N_FOLDS", 5],
        ["TS.FEATURES", "s", "-", "+", "FEATURE",
         "augmented_dickey_fuller,fourier_entropy,pacf:1000,partial_autocorrelation:999"],
    ], ids=lambda argv: argv[0])
    def test_timeout_fires(self, argv):
        create_large_seasonal_series(self.client, "s", count=20000)
        with pytest.raises(ResponseError, match=TIMED_OUT):
            self.client.execute_command(*argv, "TIMEOUT", 1)
        assert self.client.ping()
        wait_for_analysis_pool_idle(self.client)

    @pytest.mark.parametrize("argv", [
        ["TS.AUTOFORECAST", "s", "-", "+", "MODELS", "ETS", "HORIZON"],
        ["TS.BACKTEST", "s", "-", "+", "MODELS", "Naive", "N_FOLDS", 2, "HORIZON"],
    ], ids=lambda argv: argv[0])
    def test_horizon_cap_follows_config_set(self, argv):
        create_linear_series(self.client, "s", count=200)
        default = self.client.execute_command("CONFIG", "GET", HORIZON_CONFIG)[1]
        try:
            self.client.execute_command("CONFIG", "SET", HORIZON_CONFIG, "5")
            with pytest.raises(ResponseError, match="horizon must not exceed 5"):
                self.client.execute_command(*argv, 6)
            assert self.client.execute_command(*argv, 5)
        finally:
            self.client.execute_command("CONFIG", "SET", HORIZON_CONFIG, default)


class LanePlacementMixin:
    """Tells whether a command's work ran on the analysis lane or on the main thread.

    An armed panic fails the next job on the lane and nothing else: a command that goes there
    answers with an internal error, and one that runs inline answers as usual and leaves it
    armed. That does not depend on how long anything takes. The slowlog cannot tell the two
    apart: a blocked command is charged for the time its job ran on the lane.
    """

    def assert_only_the_last_runs_on_the_lane(self, inline, background):
        self.arm_analysis_job_panic(self.client)
        for argv in inline:
            assert self.client.execute_command(*argv), argv
        with pytest.raises(ResponseError, match="internal error"):
            self.client.execute_command(*background)


class TestTrendInlineThreshold(LanePlacementMixin, ValkeyTimeSeriesTestCaseDebugMode):
    """TS.TREND leaves the main thread past about 1 ms of work, not 20 ms.

    The default fit costs about 0.4 ms plus 2.4 us a sample, so it runs inline only up to 400
    samples; a 2,000-sample range (about 5 ms, release build) used to run inline too.
    """

    def test_range_between_the_old_and_new_threshold_stays_off_the_main_thread(self):
        create_large_seasonal_series(self.client, "small", count=400)
        create_large_seasonal_series(self.client, "s", count=2000)
        self.assert_only_the_last_runs_on_the_lane(
            inline=[
                ["TS.TREND", "small", "-", "+"],
                # A script cannot block its client, so the same fit runs inline there.
                ["EVAL", "return redis.call('TS.TREND', 's', '-', '+')", 0],
            ],
            background=["TS.TREND", "s", "-", "+"],
        )

    def test_the_same_range_answers_with_the_fit(self):
        create_large_seasonal_series(self.client, "s", count=2000)
        result = self.client.execute_command("TS.TREND", "s", "-", "+")
        fitted = dict(zip(result[::2], result[1::2]))[b"fitted_trend"]
        assert len(fitted) == 2000

    def test_small_range_still_runs_inline_and_ignores_the_deadline(self):
        create_large_seasonal_series(self.client, "s", count=300)
        assert self.client.execute_command("TS.TREND", "s", "-", "+", "TIMEOUT", 1)


class TestStationarityLagsRouting(LanePlacementMixin, ValkeyTimeSeriesTestCaseDebugMode):
    """TS.STATIONARITY counts the lags it runs in its work, not just the samples.

    ADF's lag search refits its regression at every lag, so its cost is cubic in the lags:
    `TEST adf LAGS 100` over 3,000 samples is ~0.6 s (release build, anofox-forecast 0.23)
    against ~3 ms for the default lags. The work used to be the sample count alone, so that
    call ran inline, on the main thread, like the cheap one.
    """

    COUNT = 3_000

    def test_many_lags_over_a_range_that_used_to_be_inline_go_to_the_pool(self):
        create_large_seasonal_series(self.client, "s", count=self.COUNT)
        default_lags = ["TS.STATIONARITY", "s", "-", "+", "TEST", "adf"]
        many_lags = [*default_lags, "LAGS", 100]
        self.assert_only_the_last_runs_on_the_lane(
            inline=[
                default_lags,
                # A script cannot block its client, so the same test runs inline there.
                ["EVAL",
                 "return redis.call('TS.STATIONARITY','s','-','+','TEST','adf','LAGS',100)", 0],
            ],
            background=many_lags,
        )
        # The panic is spent, so the same call now answers from the lane.
        result = self.client.execute_command(*many_lags)
        assert dict(zip(result[::2], result[1::2]))[b"test"] == b"adf"
