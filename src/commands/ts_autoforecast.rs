use crate::analysis::forecasting::{is_arima_family, normalize_model_name};
use crate::analysis::seasonality::{MIN_SEASONAL_PERIOD, dominant_period};
use crate::commands::CommandArgIterator;
use crate::commands::analysis_runner::{
    AnalysisTimeout, WorkLimits, parse_timeout, run_analysis_in_background,
};
use crate::commands::command_parser::{
    parse_forecast_confidence_level, parse_forecast_horizon_value, parse_store_clause,
};
use crate::commands::forecast_utils::{
    ForecastOutput, parse_timeseries_for_forecast, reply_with_forecast_output, run_forecast,
    store_anchor, write_forecast_samples,
};
use crate::commands::store_target::{StoreTarget, report_store_key_positions};
use crate::commands::utils::reply_with_double_array;
use crate::common::context::is_blocking_denied;
use crate::common::replies::{ReplyContext, reply_with_str};
use anofox_forecast::core::TimeSeries as ForecastTimeSeries;
use anofox_forecast::models::auto_forecast::{AutoForecast, AutoForecastConfig};
use valkey_module::{Context, NextArg, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

struct AutoForecastOptions {
    horizon: usize,
    level: Option<f64>,
    metrics: bool,
    store: Option<StoreTarget>,
    config: AutoForecastConfig,
    auto_seasonality: bool,
    timeout: AnalysisTimeout,
}

impl Default for AutoForecastOptions {
    fn default() -> Self {
        Self {
            horizon: 5,
            level: None,
            metrics: false,
            store: None,
            config: AutoForecastConfig::default(),
            auto_seasonality: false,
            timeout: AnalysisTimeout::default(),
        }
    }
}

acl_categories!(TS_AUTOFORECAST, "ts.autoforecast", "write timeseries");
/// ```text
/// TS.AUTOFORECAST key fromTimestamp toTimestamp
///     HORIZON <horizon>
///     [SEASONALITY <period>]
///     [MODELS <family1>,<family2> ...]
///     [LEVEL <confidence_level>]
///     [METRICS]
///     [STORE destinationKey
///         [MERGE]
///         [RETENTION retentionPeriod]
///         [ENCODING encoding]
///         [CHUNK_SIZE chunkSize]
///         [DUPLICATE_POLICY duplicatePolicy]
///         [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS decimalDigits]
///         [METRIC metric]
///         [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
///     ]
///```
/// `TS.AUTOFORECAST` fits all enabled auto models (AutoARIMA, AutoETS, AutoTheta)
/// and selects the best one based on cross-validation error.
#[valkey_module_macros::command({
    name: "ts.autoforecast",
    flags: [Write, DenyOOM, GetkeysApi],
    summary: "Forecast a time series, automatically selecting the best-fitting model.",
    complexity: "O(N*M) where N is the number of samples in the range and M is the number of candidate models.",
    since: "1.0.0",
    arity: -5,
    key_spec: [
        {
            flags: [ReadOnly, Access],
            begin_search: Index({ index: 1 }),
            find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
        },
        {
            notes: "Optional destination series written by the STORE clause.",
            flags: [ReadWrite, Update],
            begin_search: Keyword({ keyword: "STORE", startfrom: 4 }),
            find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
        }
    ]
})]
pub(crate) fn ts_autoforecast_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 5 {
        return Err(ValkeyError::WrongArity);
    }

    if report_store_key_positions(ctx, &args) {
        return Ok(ValkeyValue::NoReply);
    }

    let source_key = args[1].as_slice().to_vec();
    let mut args = args.into_iter().skip(1).peekable();

    let series = parse_timeseries_for_forecast(ctx, &mut args)?;
    let mut options = parse_autoforecast_args(ctx, &source_key, &mut args)?;
    let sample_count = series.primary_values().len();
    if let Some(period) = options.config.seasonal_period
        && period > sample_count
    {
        return Err(ValkeyError::String(format!(
            "TSDB: SEASONALITY period {period} exceeds the {sample_count} samples in the range"
        )));
    }
    // Validate the STORE step and final timestamp before the model search.
    let anchor = options
        .store
        .as_ref()
        .map(|_| store_anchor(&series, options.horizon))
        .transpose()?;

    // Only where the client cannot be blocked: elsewhere the search runs on the lane, and an
    // AUTO period is detected there rather than on the main thread.
    let work = if is_blocking_denied(ctx) {
        check_unblockable_search(&series, &mut options)?
    } else {
        search_work(
            sample_count,
            options.config.seasonal_period,
            options.config.include_arima,
        )
    };

    let timeout = options.timeout;
    run_analysis_in_background(
        ctx,
        work,
        UNBLOCKABLE,
        timeout,
        move || {
            let mut options = options;
            let store = options.store.take();
            let output = fit_best_model(&series, options)?;
            Ok((output, store))
        },
        move |actx, (mut output, store)| {
            // With STORE the forecast is persisted first; a failed write is the
            // command's failure, since the caller asked for the samples, not the reply.
            // Unlike the other STORE commands the reply stays the forecast (it names the
            // model the search picked), with the number of samples written added as `stored`.
            if let (Some(target), Some(anchor)) = (store.as_ref(), anchor) {
                match write_forecast_samples(actx, target, output.forecast.primary(), anchor)? {
                    Some(written) => output.stored = Some(written),
                    // Timed out: the client already has its error, and nothing was written.
                    None => return Ok(ValkeyValue::NoReply),
                }
            }
            reply_with_forecast_output(&actx.reply_ctx(), &output);
            Ok(ValkeyValue::NoReply)
        },
    )
}

/// The model search always runs on the lane where the client can be blocked. Where it cannot, it
/// runs on the main thread, so its estimated cost ([`search_work`]) is held to about 1 s there,
/// and seasonal ARIMA is refused outright ([`check_unblockable_search`]).
const UNBLOCKABLE: WorkLimits = WorkLimits::background_only(1_000_000, "µs (estimated)");

/// The search's cost a sample without a seasonal period, upper bounds on what was measured
/// (release build, anofox-forecast 0.23): 50–300 µs with ARIMA among the families (it is the
/// expensive one), ~36 µs without.
const SEARCH_US_PER_SAMPLE: usize = 250;
const SEARCH_US_PER_SAMPLE_WITHOUT_ARIMA: usize = 50;

/// Estimated microseconds of model search over `samples` with `seasonal_period`, for searches
/// other than seasonal ARIMA, which no estimate bounds. A seasonal period adds to the cost a
/// sample: little up to 24, where seasonal ETS stays cheap (tens of ms at 500 samples), ~100 µs
/// a period unit past it (2.2 s at 500 samples and period 44).
fn search_work(samples: usize, seasonal_period: Option<usize>, include_arima: bool) -> usize {
    let base = if include_arima {
        SEARCH_US_PER_SAMPLE
    } else {
        SEARCH_US_PER_SAMPLE_WITHOUT_ARIMA
    };
    let seasonal = match seasonal_period {
        Some(p) if p > 24 => p.saturating_mul(100),
        Some(p) => p * 20,
        None => 0,
    };
    samples.saturating_mul(base.saturating_add(seasonal))
}

/// Holds a search where the client cannot be blocked, which runs on the main thread, to what
/// [`UNBLOCKABLE`] allows. `SEASONALITY AUTO` is resolved here, so the estimate counts the
/// period the search will use; the range is checked first, since detecting it costs a pass.
///
/// Seasonal ARIMA is refused at any size: in anofox-forecast 0.23 each cross-validation fold
/// reruns R's stepwise `auto.arima`, which took 2 s to nearly 3 minutes on a few hundred
/// samples depending on the period and the path it takes, with no option to bound it.
fn check_unblockable_search(
    series: &ForecastTimeSeries,
    options: &mut AutoForecastOptions,
) -> ValkeyResult<usize> {
    let values = series.primary_values();
    let arima = options.config.include_arima;
    UNBLOCKABLE.check_unblockable(search_work(values.len(), None, arima))?;
    if options.auto_seasonality && options.config.seasonal_period.is_none() {
        options.config.seasonal_period = dominant_period(values);
        options.auto_seasonality = false;
    }
    let period = options.config.seasonal_period.filter(|&p| p > 1);
    if arima && period.is_some() {
        return Err(ValkeyError::Str(
            "TSDB: seasonal ARIMA cannot run inside MULTI, a script or a module call, where its \
             search would hold the server for minutes; run the command outside of it, or leave \
             ARIMA out of MODELS",
        ));
    }
    let work = search_work(values.len(), period, arima);
    UNBLOCKABLE.check_unblockable(work)?;
    Ok(work)
}

fn parse_autoforecast_args(
    ctx: &Context,
    source_key: &[u8],
    args: &mut CommandArgIterator,
) -> ValkeyResult<AutoForecastOptions> {
    let mut options = AutoForecastOptions::default();
    let mut horizon_set = false;

    while let Some(arg) = args.next() {
        hashify::fnc_map_ignore_case!(
                arg.as_slice(),
                "HORIZON" => {
                    options.horizon = parse_forecast_horizon_value(args)?;
                    horizon_set = true;
                },
                "SEASONALITY" => {
                    // parse seasonality value
                    if let Some(str) = args.peek()
                        && str.as_slice().eq_ignore_ascii_case(b"AUTO") {
                            options.auto_seasonality = true;
                            args.next(); // consume AUTO
                            continue;
                        }
                    let period = args.next_i64().map_err(|_| {
                        ValkeyError::Str("TSDB: SEASONALITY must be AUTO or an integer period")
                    })?;
                    if period < MIN_SEASONAL_PERIOD as i64 {
                        return Err(ValkeyError::Str("TSDB: SEASONALITY period must be at least 2"));
                    }
                    options.config.seasonal_period = Some(period as usize);
                },
                "MODELS" => {
                    let models = args.next_str().map_err(|_| ValkeyError::Str("TSDB: Missing value for MODELS"))?;
                    parse_models(models, &mut options.config)?;
                },
                "LEVEL" => {
                    let value = parse_forecast_confidence_level(args)?;
                    options.level = Some(value);
                },
                "METRICS" => {
                    options.metrics = true;
                },
                "TIMEOUT" => {
                    options.timeout.set(parse_timeout(args)?);
                },
                "STORE" => {
                    let store = parse_store_clause(args)?;
                    options.store = Some(StoreTarget::new(ctx, source_key, store)?);
                },
            _ => {
                return Err(ValkeyError::String(format!("TSDB: Unknown argument: {}", arg)));
            }
        );
    }

    if !horizon_set {
        return Err(ValkeyError::Str("TSDB: HORIZON is required"));
    }

    Ok(options)
}

/// Run the automatic model search and forecast with the best model.
fn fit_best_model(
    series: &ForecastTimeSeries,
    mut options: AutoForecastOptions,
) -> ValkeyResult<ForecastOutput> {
    if options.config.seasonal_period.is_none() && options.auto_seasonality {
        options.config.seasonal_period = dominant_period(series.primary_values());
    }

    let seasonal_period = options.config.seasonal_period;

    let mut model = AutoForecast::with_config(options.config.clone());

    // { model: "ARIMA", horizon: 5, forecast: [...], lower_interval: [...], upper_interval: [...] }
    let mut output = run_forecast(
        series,
        &mut model,
        options.horizon,
        options.level,
        options.metrics,
        seasonal_period,
        // anofox builds the candidates itself, so an ARIMA winner is not wrapped at build time.
        |model| model.selected_model_name().is_some_and(is_arima_family),
    )?;

    // selected_model_name() must be called AFTER fit_predict so the best model is known
    let model_name = model
        .selected_model_name()
        .map(|s| s.to_string())
        .unwrap_or_else(|| "unknown".to_string());
    output.model_name = normalize_model_name(&model_name).to_string();
    Ok(output)
}

pub(super) fn reply_with_interval_array(ctx: &ReplyContext, name: &'static str, values: &[f64]) {
    reply_with_str(ctx, name);
    reply_with_double_array(ctx, values);
}

fn parse_models(model_str: &str, config: &mut AutoForecastConfig) -> ValkeyResult<()> {
    // A repeated MODELS clause replaces the full candidate set.
    config.include_arima = false;
    config.include_ets = false;
    config.include_theta = false;
    config.include_tbats = false;
    config.include_mfles = false;
    config.include_mstl = false;

    for family in model_str.split(',') {
        let model = family.trim().to_uppercase();
        match model.as_str() {
            "ARIMA" | "AUTOARIMA" => {
                config.include_arima = true;
            }
            "ETS" | "AUTOETS" => {
                config.include_ets = true;
            }
            "THETA" | "AUTOTHETA" => {
                config.include_theta = true;
            }
            "TBATS" => {
                config.include_tbats = true;
            }
            "MFLES" => {
                config.include_mfles = true;
            }
            "MSTL" => {
                config.include_mstl = true;
            }
            _ => {
                return Err(ValkeyError::String(format!(
                    "TSDB: unknown auto-forecast model: {}",
                    family
                )));
            }
        }
    }

    if !config.include_arima
        && !config.include_ets
        && !config.include_theta
        && !config.include_tbats
        && !config.include_mfles
        && !config.include_mstl
    {
        return Err(ValkeyError::Str(
            "TSDB: at least one valid model must be specified in MODELS",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_models_replaces_every_family_but_preserves_seasonality() {
        let mut config = AutoForecastConfig {
            seasonal_period: Some(12),
            ..AutoForecastConfig::default()
        };

        parse_models("TBATS,MFLES,MSTL", &mut config).unwrap();
        parse_models("ARIMA", &mut config).unwrap();

        assert!(config.include_arima);
        assert!(!config.include_ets);
        assert!(!config.include_theta);
        assert!(!config.include_tbats);
        assert!(!config.include_mfles);
        assert!(!config.include_mstl);
        assert_eq!(config.seasonal_period, Some(12));
    }

    #[test]
    fn unblockable_search_without_a_period_holds_4_000_samples_or_20_000_without_arima() {
        let fits = |samples, arima| {
            UNBLOCKABLE
                .check_unblockable(search_work(samples, None, arima))
                .is_ok()
        };
        assert!(fits(4_000, true) && !fits(4_001, true));
        assert!(fits(20_000, false) && !fits(20_001, false));
    }

    #[test]
    fn a_long_period_costs_far_more_a_sample_than_a_short_one() {
        // Seasonal ETS: tens of ms at period 24, seconds at 44 (500 samples).
        let fits = |period| {
            UNBLOCKABLE
                .check_unblockable(search_work(500, Some(period), false))
                .is_ok()
        };
        assert!(fits(24) && !fits(44));
        assert!(search_work(500, Some(44), false) > 5 * search_work(500, Some(24), false));
    }

    #[test]
    fn search_work_saturates() {
        assert_eq!(search_work(usize::MAX, Some(usize::MAX), true), usize::MAX);
    }
}
