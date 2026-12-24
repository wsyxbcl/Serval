//! Temporal independence within each (deployment, species or individual) group.
//!
//! Callers resolve timestamps, identify deployments and decide which rows to
//! exclude. Both methods number events in (deployment key, target key, time)
//! order. The legacy CLI rolling window can visit groups in a different order.

/// Default classification of a species or individual before any user override.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetStatus {
    Missing,
    /// The case-sensitive prefix that matched the original label.
    Excluded(&'static str),
    Eligible,
}

impl TargetStatus {
    /// An override can include quality tags. Missing targets never form a group.
    pub fn is_eligible(self, include_excluded: bool) -> bool {
        match self {
            Self::Missing => false,
            Self::Excluded(_) => include_excluded,
            Self::Eligible => true,
        }
    }
}

/// Ignore whitespace only when checking for a missing target. Preserve the
/// original spelling and leading spaces for prefix matching and grouping.
pub fn classify_target(target: Option<&str>) -> TargetStatus {
    const PREFIXES: [&str; 5] = ["Blank", "Useless data", "Unidentified", "Unknown", "Blur"];
    let Some(target) = target.filter(|value| !value.trim().is_empty()) else {
        return TargetStatus::Missing;
    };
    for prefix in PREFIXES {
        if target.starts_with(prefix) {
            return TargetStatus::Excluded(prefix);
        }
    }
    TargetStatus::Eligible
}

/// Assign each distinct deployment and target a key in the desired sort order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CaptureRow {
    pub deployment_key: u32,
    pub target_key: u32,
    /// Milliseconds relative to a common origin for all observations.
    pub time_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MeasureFrom {
    /// Each observation restarts the interval.
    LastRecord,
    /// Only the start of a new event restarts the interval.
    LastIndependent,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CaptureResult {
    /// One entry per input row. IDs start at 1 and are local to this calculation.
    pub event_by_row: Vec<Option<u32>>,
    /// Original row index of each event's first observation, in event ID order.
    pub first_rows: Vec<usize>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CaptureError {
    NonPositiveGap,
    UnsortedInput,
    TooManyEvents,
}

impl std::fmt::Display for CaptureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NonPositiveGap => "capture interval must be positive",
            Self::UnsortedInput => "observations must be sorted by group and time",
            Self::TooManyEvents => "capture event IDs exceed the u32 range",
        })
    }
}

impl std::error::Error for CaptureError {}

/// Sort observations once when comparing multiple intervals or methods.
/// Rebuild the index when the input, grouping or exclusions change.
///
/// ```
/// use serval_core::capture::{CaptureIndex, CaptureRow, MeasureFrom};
///
/// let minute = 60_000;
/// let rows = [0, 20, 40, 70].map(|time| Some(CaptureRow {
///     deployment_key: 1,
///     target_key: 1,
///     time_ms: time * minute,
/// }));
/// let index = CaptureIndex::new(&rows);
/// let lr = index.assign_events(30 * minute, MeasureFrom::LastRecord)?;
/// let lir = index.assign_events(30 * minute, MeasureFrom::LastIndependent)?;
/// assert_eq!(lr.first_rows, [0, 3]);
/// assert_eq!(lir.first_rows, [0, 2, 3]);
/// let shorter = index.assign_events(20 * minute, MeasureFrom::LastRecord)?;
/// assert_eq!(shorter.first_rows, [0, 1, 2, 3]);
/// # Ok::<(), serval_core::capture::CaptureError>(())
/// ```
pub struct CaptureIndex {
    row_count: usize,
    ordered: Vec<(CaptureRow, usize)>,
}

impl CaptureIndex {
    /// Input may be unsorted. Use `None` for excluded or invalid observations.
    pub fn new(rows: &[Option<CaptureRow>]) -> Self {
        let mut ordered: Vec<_> = rows
            .iter()
            .enumerate()
            .filter_map(|(index, row)| row.map(|row| (row, index)))
            .collect();
        // Break ties by input position so simultaneous photos share an event
        // and the first input row represents it in the independent table.
        ordered.sort_unstable_by_key(|(row, index)| {
            (row.deployment_key, row.target_key, row.time_ms, *index)
        });
        Self {
            row_count: rows.len(),
            ordered,
        }
    }

    /// The interval is in milliseconds, matching [`CaptureRow::time_ms`].
    /// A gap equal to the threshold starts a new event in either mode.
    pub fn assign_events(
        &self,
        min_gap_ms: i64,
        measure_from: MeasureFrom,
    ) -> Result<CaptureResult, CaptureError> {
        let rows = self
            .ordered
            .iter()
            .map(|(row, index)| (*index, (row.deployment_key, row.target_key), row.time_ms));
        assign_indexed(rows, self.row_count, min_gap_ms, measure_from)
    }
}

/// Scan an already sorted table without allocating another index. Each valid
/// row supplies its group key and timestamp. The timestamp and gap must use
/// the same units, so callers can retain the native precision of a time column.
/// Excluded rows keep their positions and do not advance the clock.
pub fn assign_sorted<K: Ord>(
    rows: impl ExactSizeIterator<Item = Option<(K, i64)>>,
    min_gap_ticks: i64,
    measure_from: MeasureFrom,
) -> Result<CaptureResult, CaptureError> {
    let row_count = rows.len();
    let valid = rows
        .enumerate()
        .filter_map(|(index, row)| row.map(|(group, time)| (index, group, time)));
    assign_indexed(valid, row_count, min_gap_ticks, measure_from)
}

fn assign_indexed<K: Ord>(
    rows: impl Iterator<Item = (usize, K, i64)>,
    row_count: usize,
    min_gap_ticks: i64,
    measure_from: MeasureFrom,
) -> Result<CaptureResult, CaptureError> {
    if min_gap_ticks <= 0 {
        return Err(CaptureError::NonPositiveGap);
    }

    let mut event_by_row = vec![None; row_count];
    let mut first_rows = Vec::new();
    let mut event_id = 0_u32;
    let mut previous = None;
    let mut reference = 0;
    for (index, group, time) in rows {
        let new_group = match &previous {
            None => true,
            Some((key, last_time)) if (&group, time) < (key, *last_time) => {
                return Err(CaptureError::UnsortedInput);
            }
            Some((key, _)) => group != *key,
        };
        let independent = new_group || time.abs_diff(reference) >= min_gap_ticks as u64;
        if independent {
            event_id = event_id.checked_add(1).ok_or(CaptureError::TooManyEvents)?;
            first_rows.push(index);
        }
        if independent || measure_from == MeasureFrom::LastRecord {
            reference = time;
        }
        event_by_row[index] = Some(event_id);
        previous = Some((group, time));
    }
    Ok(CaptureResult {
        event_by_row,
        first_rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_status_reports_the_original_case_sensitive_prefix() {
        for value in [None, Some(""), Some(" \t\u{3000}")] {
            assert_eq!(classify_target(value), TargetStatus::Missing);
        }
        for prefix in ["Blank", "Useless data", "Unidentified", "Unknown", "Blur"] {
            let label = format!("{prefix} detail");
            assert_eq!(
                classify_target(Some(&label)),
                TargetStatus::Excluded(prefix)
            );
        }
        assert_eq!(
            classify_target(Some("Blanket")),
            TargetStatus::Excluded("Blank")
        );
        for label in ["blank", " Blank", "Fox"] {
            assert_eq!(classify_target(Some(label)), TargetStatus::Eligible);
        }
    }

    #[test]
    fn assigns_each_observation_and_keeps_the_first_row_at_a_tie() {
        let row = |deployment_key, target_key, time_ms| {
            Some(CaptureRow {
                deployment_key,
                target_key,
                time_ms,
            })
        };
        let index = CaptureIndex::new(&[
            row(2, 1, 0),
            row(1, 1, 40),
            None,
            row(1, 2, 0),
            row(1, 1, 0),
            row(1, 1, 0),
            row(1, 1, 20),
        ]);
        let lr = index.assign_events(30, MeasureFrom::LastRecord).unwrap();
        assert_eq!(lr.first_rows, [4, 3, 0]);
        assert_eq!(
            lr.event_by_row,
            [Some(3), Some(1), None, Some(2), Some(1), Some(1), Some(1)]
        );

        let lir = index
            .assign_events(30, MeasureFrom::LastIndependent)
            .unwrap();
        assert_eq!(lir.first_rows, [4, 1, 3, 0]);
        assert_eq!(
            lir.event_by_row,
            [Some(4), Some(2), None, Some(3), Some(1), Some(1), Some(1)]
        );
    }

    #[test]
    fn sorted_scan_rejects_decreasing_groups_or_times_across_skipped_rows() {
        for rows in [
            [Some(("B", 10)), None, Some(("A", 20))],
            [Some(("A", 20)), None, Some(("A", 10))],
        ] {
            assert_eq!(
                assign_sorted(rows.into_iter(), 30, MeasureFrom::LastRecord),
                Err(CaptureError::UnsortedInput)
            );
        }
    }

    #[test]
    fn sorted_scan_handles_exact_and_overflowing_signed_gaps() {
        // The first gap equals i64::MAX and the second exceeds it by one.
        let rows = [
            Some(("A", i64::MIN)),
            None,
            Some(("A", -1)),
            Some(("A", i64::MAX)),
        ];
        for method in [MeasureFrom::LastRecord, MeasureFrom::LastIndependent] {
            let result = assign_sorted(rows.into_iter(), i64::MAX, method).unwrap();
            assert_eq!(result.first_rows, [0, 2, 3]);
            assert_eq!(result.event_by_row, [Some(1), None, Some(2), Some(3)]);
        }
    }

    #[test]
    fn excluded_rows_keep_their_positions_even_without_events() {
        let index = CaptureIndex::new(&[None, None]);
        let result = index.assign_events(1, MeasureFrom::LastRecord).unwrap();
        assert!(result.first_rows.is_empty());
        assert_eq!(result.event_by_row, [None, None]);
        assert_eq!(
            index.assign_events(0, MeasureFrom::LastRecord),
            Err(CaptureError::NonPositiveGap)
        );
    }
}
