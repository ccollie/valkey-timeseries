use crate::analysis::forecasting::infer_frequency_from_samples;
use crate::commands::command_parser::{
    parse_duration_arg, parse_store_clause, parse_timestamp_range, read_series_range,
};
use crate::commands::store_target::{StoreTarget, report_store_key_positions};
use crate::commands::{CommandArgIterator, parse_timestamp, parse_value_arg};
use crate::common::replies::reply_with_samples;
use crate::common::{Sample, Timestamp};
use crate::error_consts;
use crate::series::get_timeseries;
use std::collections::BTreeSet;
use std::time::Duration;
use valkey_module::{Context, NextArg, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

const MAX_FILLGAPS_GRID_POINTS: i128 = 100_000;

acl_categories!(TS_FILLGAPS, "ts.fillgaps", "write timeseries");
/// ```text
/// TS.FILLGAPS key startTimestamp endTimestamp
///   [VALUE value]
///   [FREQUENCY duration|"auto"]
///   [ALIGN alignment_timestamp|start|-]
///   [STORE destinationKey
///     [MERGE]
///     [RETENTION retentionPeriod]
///     [ENCODING <compressed|uncompressed|gorilla|chimp>]
///     [CHUNK_SIZE chunkSize]
///     [DUPLICATE_POLICY duplicatePolicy]
///     [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS decimalDigits]
///     [METRIC metric]
///     [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
///   ]
///```
/// Fills missing timestamps in the time series with a fill value (default is NaN)
/// between startTimestamp and endTimestamp (inclusive).
///
/// If FREQUENCY is not specified, the frequency is inferred from the existing data.
///
/// If ALIGN is specified, timestamps are snapped to a frequency grid anchored at the
/// given alignment reference. Use `ALIGN 0` to align to epoch, `ALIGN <timestamp>` for
/// a custom reference, or `ALIGN start` (or `-`) to align to startTimestamp.
/// Only timestamps within [startTimestamp, endTimestamp] are filled.
///
/// The source series itself is never modified. Without STORE, the filled gap
/// samples are returned as an array of [timestamp, value] pairs and are not
/// persisted anywhere. With STORE, the filled gap samples are written to the
/// destination key and the number of samples written is returned.
#[valkey_module_macros::command({
    name: "ts.fillgaps",
    flags: [Write, DenyOOM, GetkeysApi],
    summary: "Fill missing timestamps in a time series over a range.",
    complexity: "O(N) where N is the number of timestamps in the range.",
    since: "1.0.0",
    arity: -4,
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
pub fn ts_fillgaps_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 4 {
        return Err(ValkeyError::WrongArity);
    }

    if report_store_key_positions(ctx, &args) {
        return Ok(ValkeyValue::NoReply);
    }

    let mut args = args.into_iter().skip(1).peekable();

    let key = args.next_arg()?;
    let date_range = parse_timestamp_range(&mut args)?;
    // Get the series (must exist)
    // Read-only: the source is never written (a STORE destination must be another key). No
    // module-side ACL check: the key spec covers `key` (see TS.RANGE).
    let series = get_timeseries(ctx, &key, None)?;

    let (start_ts, end_ts) = date_range.get_series_range(&series, None, false);

    // Get existing samples in the range
    let existing_samples = read_series_range(&series, start_ts, end_ts)?;

    let mut frequency: Option<Duration> = None;
    let mut align_timestamp: Option<Timestamp> = None;
    let mut fill_value = f64::NAN;
    let mut destination = None;

    // Parse optional arguments
    while let Some(arg) = args.next() {
        hashify::fnc_map_ignore_case!(
            arg.as_slice(),
            "FREQUENCY" => {
                let freq_arg = args.next_arg()?;
                if freq_arg.eq_ignore_ascii_case(b"auto") {
                    // Infer frequency from existing samples
                    frequency = Some(infer_frequency_from_samples(&existing_samples)?);
                } else {
                    frequency = Some(parse_duration_arg(&freq_arg)?);
                }
            },
            "ALIGN" => {
                align_timestamp = Some(parse_align(&mut args, start_ts)?);
            },
            "VALUE" => {
                let value_arg = args.next_arg()?;
                fill_value = parse_value_arg(&value_arg)?;
            },
            "STORE" => {
                let store = parse_store_clause(&mut args)?;
                destination = Some(StoreTarget::new(ctx, key.as_slice(), store)?);
            },
            _ => {
                return Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT));
            }
        );
    }

    // Determine frequency
    let frequency = match frequency {
        Some(dur) => dur,
        None => {
            // Infer frequency from existing samples
            infer_frequency_from_samples(&existing_samples)
        }?,
    };

    if frequency.is_zero() {
        return Err(ValkeyError::String(
            "TSDB: frequency must be positive".to_string(),
        ));
    }

    let aligned_start = calc_range_start(start_ts, align_timestamp, frequency);
    let freq_ms = frequency.as_millis() as i64;
    // Bound the work before allocating the lookup set or the output. Use i128 so
    // an extreme timestamp range cannot overflow while computing the grid size.
    if aligned_start <= end_ts {
        let grid_points =
            (i128::from(end_ts) - i128::from(aligned_start)) / i128::from(freq_ms) + 1;
        if grid_points > MAX_FILLGAPS_GRID_POINTS {
            return Err(ValkeyError::String(format!(
                "TSDB: TS.FILLGAPS range exceeds the maximum of {MAX_FILLGAPS_GRID_POINTS} timestamps"
            )));
        }
    }

    // Generate expected timestamps and find gaps
    let existing_timestamps: BTreeSet<Timestamp> =
        existing_samples.iter().map(|s| s.timestamp).collect();
    let mut gap_samples = Vec::new();
    let mut current_ts = aligned_start;
    while current_ts <= end_ts {
        if current_ts >= start_ts && !existing_timestamps.contains(&current_ts) {
            gap_samples.push(Sample::new(current_ts, fill_value));
        }

        match current_ts.checked_add(freq_ms) {
            Some(next) => current_ts = next,
            None => break,
        }
    }

    if let Some(dest) = destination {
        // Also with no gaps: overwrite mode then empties an existing destination, which must
        // hold exactly the gaps found.
        let written = dest.write(ctx, &gap_samples)?;
        return Ok(ValkeyValue::from(written));
    }

    // No STORE clause: the filled gaps are returned to the caller only; the
    // source series is left untouched.
    reply_with_samples(ctx, gap_samples.iter().cloned());

    Ok(ValkeyValue::NoReply)
}

fn parse_align(args: &mut CommandArgIterator, start_ts: Timestamp) -> ValkeyResult<Timestamp> {
    // ALIGN token already seen
    let alignment_str = args.next_str()?.to_lowercase();
    // accept "start", "-", or a timestamp as alignment options
    if alignment_str == "start" || alignment_str == "-" {
        return Ok(start_ts);
    }
    parse_timestamp(&alignment_str)
        .map_err(|_| ValkeyError::Str("TSDB: invalid ALIGN timestamp value"))
}

/// The last grid point at or before `start_ts` on the grid through `align_timestamp` with step
/// `freq`. It may precede the range (even be negative); the caller only emits grid points
/// inside it, so the offset is kept rather than clamped.
fn calc_range_start(
    start_ts: Timestamp,
    align_timestamp: Option<Timestamp>,
    freq: Duration,
) -> Timestamp {
    let Some(align_ts) = align_timestamp else {
        return start_ts;
    };
    let delta = freq.as_millis() as i128;
    let offset = (i128::from(start_ts) - i128::from(align_ts)).rem_euclid(delta);
    (i128::from(start_ts) - offset).max(i128::from(Timestamp::MIN)) as Timestamp
}

#[cfg(test)]
mod tests {
    use super::calc_range_start;
    use std::time::Duration;

    #[test]
    fn grid_start_keeps_the_alignment_offset() {
        let second = Duration::from_millis(1000);
        // Grid 500, 1500, ... over a range starting at 0: the point before the range is -500.
        assert_eq!(calc_range_start(0, Some(500), second), -500);
        assert_eq!(calc_range_start(2300, Some(500), second), 1500);
        assert_eq!(calc_range_start(1500, Some(500), second), 1500);
        assert_eq!(calc_range_start(2300, None, second), 2300);
    }
}
