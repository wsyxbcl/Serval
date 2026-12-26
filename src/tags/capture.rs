//! CLI prompts, table preparation and CSV output for independent captures.

use super::{
    NumericFilteringHandler, NumericSelectValidator, choose_deployment_level, deployment_labels,
};
use crate::schema::{
    DATETIME_COLUMN, DEPLOYMENT_ID_COLUMN, EVENT_ID_COLUMN, LEGACY_DATETIME_COLUMN, PATH_COLUMN,
    exclude_failed_reads,
};
use crate::utils::{TagType, csv_projection_columns, reject_duplicate_csv_columns};
use anyhow::Context;
use itertools::izip;
use polars::{lazy::dsl::StrptimeOptions, prelude::*};
use rustyline::{Editor, Event, EventHandler};
use serval_core::{capture, deployment};
use std::{
    fs,
    path::{Path, PathBuf},
};

/// Where the independence gap is measured from.
#[derive(Clone, Copy, Debug, PartialEq, clap::ValueEnum)]
pub enum MeasureFrom {
    /// The timer resets at every record (default).
    LastRecord,
    /// The timer resets only at records already kept as independent.
    LastIndependent,
}

/// What independence is analysed by.
#[derive(Clone, Copy, Debug, PartialEq, clap::ValueEnum)]
pub enum CaptureTarget {
    Species,
    Individual,
}

impl CaptureTarget {
    fn camtrap_column(self) -> &'static str {
        match self {
            Self::Species => "scientificName",
            Self::Individual => "individualID",
        }
    }
}

/// Options of `capture`. Each `None` is asked on a terminal, otherwise its default is used
/// (30 minutes, last record, species, the detected deployment level).
pub struct CaptureOptions {
    pub event: bool,
    pub no_exclude: bool,
    pub camtrap_dp: bool,
    pub min_gap: Option<i32>,
    pub measure_from: Option<MeasureFrom>,
    pub by: Option<CaptureTarget>,
    pub deployment_level: Option<i32>,
}

/// Borrow the sorted columns directly so capture does not need a second
/// copy of the table or a dictionary of integer deployment and target keys.
fn capture_events(
    observations: &DataFrame,
    target: &str,
    eligible: &BooleanChunked,
    gap_minutes: i32,
    measure_from: MeasureFrom,
) -> anyhow::Result<capture::CaptureResult> {
    let times = observations.column(DATETIME_COLUMN)?.datetime()?;
    let ticks_per_minute = match times.time_unit() {
        TimeUnit::Milliseconds => 60_000,
        TimeUnit::Microseconds => 60_000_000,
        TimeUnit::Nanoseconds => 60_000_000_000,
    };
    let gap = i64::from(gap_minutes)
        .checked_mul(ticks_per_minute)
        .context("Capture interval exceeds the timestamp range")?;
    let method = match measure_from {
        MeasureFrom::LastRecord => capture::MeasureFrom::LastRecord,
        MeasureFrom::LastIndependent => capture::MeasureFrom::LastIndependent,
    };
    let rows = izip!(
        eligible.iter(),
        observations.column("deployment")?.str()?.iter(),
        observations.column(target)?.str()?.iter(),
        times.physical().iter()
    )
    .map(|(eligible, deployment, target, time)| {
        eligible?.then_some(((deployment?, target?), time?))
    });
    Ok(capture::assign_sorted(rows, gap, method)?)
}

fn explicit_deployment_ids(df: &DataFrame) -> anyhow::Result<Option<Column>> {
    if df.get_column_index(DEPLOYMENT_ID_COLUMN).is_none() {
        return Ok(None);
    }
    // IDs are opaque. Check for whitespace-only cells without changing nonblank IDs.
    let ids = df.column(DEPLOYMENT_ID_COLUMN)?.str()?;
    let populated = |id: &str| !id.trim().is_empty();
    let missing = ids.iter().filter(|id| !id.is_some_and(populated)).count();
    if missing == ids.len() {
        return Ok(None);
    }
    let ids = if missing == 0 {
        ids.clone()
    } else {
        crate::ui::warning(&format!(
            "Skipping {missing} row(s) without deploymentID in a partially populated deploymentID column."
        ));
        ids.iter()
            .map(|id| id.filter(|value| populated(value)))
            .collect()
    };
    Ok(Some(ids.with_name("deployment".into()).into_column()))
}

const OBSERVATION_LEVEL: &str = "observationLevel";

// Do not normalize valid identifiers or rewrite missing markers in the event table.
fn camtrap_present(value: &str) -> bool {
    !value.trim().is_empty() && !matches!(value, "NA" | "NaN" | "nan")
}

fn require_camtrap_column(df: &DataFrame, name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        df.get_column_index(name).is_some(),
        "Missing {name} column in Camtrap DP input."
    );
    Ok(())
}

fn camtrap_read_options(
    path: &Path,
    options: CsvReadOptions,
    by: Option<CaptureTarget>,
) -> anyhow::Result<CsvReadOptions> {
    // Inspect only the header so older exports can omit the level or the unused target.
    let header = options
        .clone()
        .with_n_rows(Some(0))
        .try_into_reader_with_file_path(Some(path.to_owned()))?
        .finish()?;
    reject_duplicate_csv_columns(&header)?;
    let mut columns = vec!["observationID", DEPLOYMENT_ID_COLUMN, "eventStart"];
    for name in &columns {
        require_camtrap_column(&header, name)?;
    }
    if let Some(target) = by {
        require_camtrap_column(&header, target.camtrap_column())?;
    }
    for name in [OBSERVATION_LEVEL, "scientificName", "individualID"] {
        if header.get_column_index(name).is_some() {
            columns.push(name);
        }
    }
    Ok(options.with_columns(csv_projection_columns(&columns)))
}

fn read_capture_table(
    path: &Path,
    camtrap_dp: bool,
    by: Option<CaptureTarget>,
) -> anyhow::Result<DataFrame> {
    // Read IDs such as "001" as text and parse timestamps after selecting rows.
    let mut options = CsvReadOptions::default().with_infer_schema_length(Some(0));
    if camtrap_dp {
        options = camtrap_read_options(path, options, by)?;
    }
    let df = options
        .try_into_reader_with_file_path(Some(path.to_owned()))?
        .finish()?;
    reject_duplicate_csv_columns(&df)?;
    Ok(df)
}

/// Keep event-only and legacy tables unchanged. In a mixed table a source
/// event must never bridge two media captures or become their representative.
fn mixed_media_mask(df: &DataFrame) -> anyhow::Result<Option<BooleanChunked>> {
    if df.get_column_index(OBSERVATION_LEVEL).is_none() {
        return Ok(None);
    }
    let levels = df.column(OBSERVATION_LEVEL)?.str()?;
    let event_count = levels.equal("event").num_trues();
    if event_count == 0 {
        return Ok(None);
    }
    let media = levels.equal_missing("media");
    if !media.any() {
        return Ok(None);
    }
    let skipped = media.num_falses();
    crate::ui::warning_with_details(
        &format!(
            "Mixed observation levels. Using media only. Skipped {skipped} rows ({event_count} event-level)."
        ),
        serde_json::json!({
            "code": "camtrap_mixed_observation_levels",
            "selected_level": "media",
            "skipped_event_rows": event_count,
            "skipped_rows": skipped,
        }),
    );
    Ok(Some(media))
}

pub fn get_temporal_independence(
    csv_path: PathBuf,
    output_dir: PathBuf,
    options: CaptureOptions,
) -> anyhow::Result<()> {
    // Temporal independence analysis
    let CaptureOptions {
        event,
        no_exclude,
        camtrap_dp,
        min_gap,
        measure_from,
        by,
        deployment_level,
    } = options;

    let ask = crate::ui::can_ask();
    let by = by.or_else(|| (!ask).then_some(CaptureTarget::Species));
    let mut df = read_capture_table(&csv_path, camtrap_dp, by)
        .with_context(|| format!("Failed to read or parse CSV file {}", csv_path.display()))?;
    if !camtrap_dp {
        df = exclude_failed_reads(df)?;
    }
    anyhow::ensure!(df.height() > 0, "No observations available for capture");
    if !camtrap_dp {
        // Old tags.csv files call the column datetime_original.
        if df.column(DATETIME_COLUMN).is_err() {
            let _ = df.rename(LEGACY_DATETIME_COLUMN, DATETIME_COLUMN.into());
        }
        anyhow::ensure!(
            df.column(DATETIME_COLUMN)?.null_count() == 0,
            "Datetime column contains empty values, please fill them before proceeding."
        );
        df = df
            .lazy()
            .with_column(col(DATETIME_COLUMN).str().to_datetime(
                None,
                None,
                StrptimeOptions::default(),
                lit("raise"),
            ))
            .collect()
            .map_err(anyhow::Error::from)
            .context("Parsing observation datetime (expected yyyy-MM-dd HH:mm:ss)")?;
    }

    // Parameters: from the flags, else asked on a terminal, else the defaults.
    let mut rl = Editor::new()?;
    rl.bind_sequence(
        Event::Any,
        EventHandler::Conditional(Box::new(NumericFilteringHandler)), // Force numerical input
    );
    const DEFAULT_MIN_DELTA_TIME: i32 = 30;
    let min_delta_time: i32 = match min_gap {
        Some(minutes) if minutes >= 1 => minutes,
        Some(minutes) => {
            return Err(anyhow::anyhow!(
                "--min-gap must be at least 1 minute, got {minutes}"
            ));
        }
        None if ask => {
            // Empty input accepts the default; the validator otherwise requires a positive number.
            rl.set_helper(Some(NumericSelectValidator {
                min: 1,
                max: i32::MAX,
                allow_empty: true,
            }));
            let readline = rl.readline(
                "Minimum time gap in minutes for two records to count as independent [default 30]: ",
            );
            let trimmed = readline?.trim().to_string();
            if trimmed.is_empty() {
                DEFAULT_MIN_DELTA_TIME
            } else {
                trimmed
                    .parse()
                    .map_err(|_| anyhow::anyhow!("Invalid input: please enter a valid number"))?
            }
        }
        None => DEFAULT_MIN_DELTA_TIME,
    };
    if min_delta_time > 10080 {
        // 1 week
        println!("Note: {min_delta_time} minutes is unusually large (> 1 week)",);
    }
    let measure_from = match measure_from {
        Some(measure_from) => measure_from,
        None if ask => {
            rl.set_helper(Some(NumericSelectValidator {
                min: 1,
                max: 2,
                allow_empty: true,
            }));
            let readline = rl.readline(
                "\nMeasure that time gap from the previous:\n  1) independent record  - the timer resets only at records already kept as independent\n  2) record (default)    - the timer resets at every record\nEnter 1 or 2 [default 2]: ");
            match readline?.trim().parse() {
                Ok(1) => MeasureFrom::LastIndependent,
                _ => MeasureFrom::LastRecord, // "2" or empty default
            }
        }
        None => MeasureFrom::LastRecord,
    };
    let by = match by {
        Some(by) => by,
        None if ask => {
            rl.set_helper(Some(NumericSelectValidator {
                min: 1,
                max: 2,
                allow_empty: true,
            }));
            let readline = rl.readline(
                "\nAnalyze independence by:\n  1) species (default)\n  2) individual ID\nEnter 1 or 2 [default 1]: ");
            match readline?.trim().parse() {
                Ok(2) => CaptureTarget::Individual,
                _ => CaptureTarget::Species, // "1" or empty default
            }
        }
        None => CaptureTarget::Species,
    };
    let target = match by {
        CaptureTarget::Species => TagType::Species,
        CaptureTarget::Individual => TagType::Individual,
    };
    let explicit_ids = if camtrap_dp {
        None
    } else {
        explicit_deployment_ids(&df)?
    };
    if let Some(level) = deployment_level
        && (camtrap_dp || explicit_ids.is_some())
    {
        crate::ui::warning(&format!(
            "Ignoring --deployment-level {level} because deploymentID takes precedence over paths."
        ));
    }
    let id_column = if camtrap_dp {
        "observationID"
    } else {
        PATH_COLUMN
    };
    let media_mask = if camtrap_dp {
        mixed_media_mask(&df)?
    } else {
        None
    };
    let mut df_deployment = if camtrap_dp {
        let target_col = by.camtrap_column();
        // An interactive target may only have been selected after reading the header.
        require_camtrap_column(&df, target_col)?;
        let time_expr = col("eventStart")
            .cast(DataType::String)
            .str()
            .replace_all(lit("T"), lit(" "), true)
            .str()
            .replace_all(lit(r"(\.\d+)?([+-]\d{2}:?\d{2}|Z)?$"), lit(""), false)
            .str()
            .strptime(
                DataType::Datetime(TimeUnit::Milliseconds, None),
                StrptimeOptions {
                    format: Some("%Y-%m-%d %H:%M:%S".into()),
                    strict: false,
                    exact: true,
                    cache: true,
                },
                lit("raise"),
            )
            .alias(DATETIME_COLUMN);
        let df_deployment = df
            .lazy()
            .select([
                col(id_column),
                col(DEPLOYMENT_ID_COLUMN).alias("deployment"),
                time_expr,
                col(target_col).alias(target.col_name()),
            ])
            .collect()?;
        // An invalid time on an ignored source event cannot block media analysis.
        let times = df_deployment.column(DATETIME_COLUMN)?;
        let num_unparsed = match &media_mask {
            Some(mask) => (&times.is_null() & mask).num_trues(),
            None => times.null_count(),
        };
        if num_unparsed > 0 {
            return Err(anyhow::anyhow!(
                "{num_unparsed} eventStart value(s) could not be parsed: expected ISO-8601 like 2023-12-08T10:47:39+0800."
            ));
        }
        df_deployment
    } else {
        // A legacy "deployment" label may already have lost its parent path.
        // Only an explicit deploymentID can identify a deployment across batches.
        let deployment = if let Some(ids) = explicit_ids {
            ids
        } else {
            let paths = df.column(PATH_COLUMN)?.str()?;
            let level = choose_deployment_level(
                &mut rl,
                deployment::analyze(paths.iter().flatten()),
                deployment_level,
            )?;
            deployment_labels(&df, &level)?
        };
        let mut df = df;
        df.with_column(deployment)?;
        df.select([
            PATH_COLUMN,
            "deployment",
            DATETIME_COLUMN,
            target.col_name(),
        ])?
    };

    // Excluded observations stay in the events table with a null ID. For
    // counts alone they can be discarded before sorting.
    let ids = df_deployment.column(id_column)?.str()?;
    let deployments = df_deployment.column("deployment")?.str()?;
    let targets = df_deployment.column(target.col_name())?.str()?;
    let mut eligible: BooleanChunked = izip!(ids.iter(), deployments.iter(), targets.iter())
        .map(|(id, deployment, target)| {
            let present = |v: &str| !camtrap_dp || camtrap_present(v);
            id.is_some_and(present)
                && deployment.is_some_and(present)
                && capture::classify_target(target.filter(|v| present(v))).is_eligible(no_exclude)
        })
        .collect();
    if let Some(mask) = media_mask {
        eligible = eligible & mask;
    }
    df_deployment.with_column(eligible.with_name("eligible".into()).into_column())?;
    let sort_keys = ["deployment", target.col_name(), DATETIME_COLUMN];
    let mut selected = df_deployment.lazy();
    if !event {
        // Without per-row IDs, only the first observation at each instant is needed.
        selected = selected
            .filter(col("eligible"))
            .unique_stable(Some(cols(sort_keys)), UniqueKeepStrategy::First);
    }
    let mut observations = selected.collect()?.sort(
        sort_keys,
        SortMultipleOptions::default().with_maintain_order(true),
    )?;
    let eligible = observations.drop_in_place("eligible")?;
    let result = capture_events(
        &observations,
        target.col_name(),
        eligible.bool()?,
        min_delta_time,
        measure_from,
    )?;
    if result.first_rows.is_empty() && measure_from == MeasureFrom::LastIndependent {
        anyhow::bail!("No records remain after filtering empty/default tags.");
    }
    let first_rows = IdxCa::from_iter_values(
        "first_rows".into(),
        result.first_rows.into_iter().map(|index| index as IdxSize),
    );
    let mut df_capture_independent = observations.take(&first_rows)?;
    println!("{df_capture_independent}");

    let method = match measure_from {
        MeasureFrom::LastIndependent => "LIR",
        MeasureFrom::LastRecord => "LR",
    };
    let output_suffix = format!(
        "_{}_{min_delta_time}m_{method}.csv",
        target.to_string().to_lowercase(),
    );
    fs::create_dir_all(output_dir.clone())?;
    let filename = format!("temporal-independence{output_suffix}");
    let mut file = std::fs::File::create(output_dir.join(filename.clone()))?;
    CsvWriter::new(&mut file)
        .include_bom(true)
        .with_datetime_format(Some("%Y-%m-%d %H:%M:%S".into()))
        .finish(&mut df_capture_independent)?;
    crate::ui::output("csv", &output_dir.join(&filename), None);

    if event {
        observations.with_column(Column::new(EVENT_ID_COLUMN.into(), result.event_by_row))?;
        let filename = format!("events{output_suffix}");
        let mut file = std::fs::File::create(output_dir.join(filename.clone()))?;
        CsvWriter::new(&mut file)
            .include_bom(true)
            .with_datetime_format(Some("%Y-%m-%d %H:%M:%S".into()))
            .finish(&mut observations)?;
        crate::ui::output("csv", &output_dir.join(&filename), None);
    }

    let mut df_count_independent = df_capture_independent
        .clone()
        .lazy()
        .group_by_stable([col("deployment"), col(target.col_name())])
        .agg([col(target.col_name()).count().alias("count")])
        .collect()?;
    println!("{df_count_independent}");

    let filename = format!("count_by_deployment{output_suffix}");
    let mut file = std::fs::File::create(output_dir.join(&filename))?;
    CsvWriter::new(&mut file)
        .include_bom(true)
        .with_datetime_format(Some("%Y-%m-%d %H:%M:%S".into()))
        .finish(&mut df_count_independent)?;
    crate::ui::output("csv", &output_dir.join(&filename), None);

    if target == TagType::Species {
        let mut df_count_independent_species = df_capture_independent
            .clone()
            .lazy()
            .group_by_stable([col(TagType::Species.col_name())])
            .agg([col(TagType::Species.col_name()).count().alias("count")])
            .collect()?;
        println!("{df_count_independent_species}");

        let filename = format!("count_all{output_suffix}");
        let mut file = std::fs::File::create(output_dir.join(&filename))?;
        CsvWriter::new(&mut file)
            .include_bom(true)
            .with_datetime_format(Some("%Y-%m-%d %H:%M:%S".into()))
            .finish(&mut df_count_independent_species)?;
        crate::ui::output("csv", &output_dir.join(&filename), None);
    }
    Ok(())
}
