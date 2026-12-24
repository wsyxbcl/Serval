//! Temporal independence within each (deployment, species or individual) group.
//!
//! Callers resolve timestamps, identify deployments and decide which rows to
//! exclude. Both methods number events in (deployment key, target key, time)
//! order. The legacy CLI rolling window can visit groups in a different order.

/// Assign each distinct deployment and target a key in the desired sort order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CaptureRow {
    pub deployment_key: u32,
    pub target_key: u32,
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
    TooManyEvents,
}

impl std::fmt::Display for CaptureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NonPositiveGap => "capture interval must be positive",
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

    /// A gap equal to the threshold starts a new event in either mode.
    pub fn assign_events(
        &self,
        min_gap_ms: i64,
        measure_from: MeasureFrom,
    ) -> Result<CaptureResult, CaptureError> {
        if min_gap_ms <= 0 {
            return Err(CaptureError::NonPositiveGap);
        }

        let mut event_by_row = vec![None; self.row_count];
        let mut first_rows = Vec::new();
        let mut event_id = 0_u32;

        for group in self.ordered.chunk_by(|(a, _), (b, _)| {
            a.deployment_key == b.deployment_key && a.target_key == b.target_key
        }) {
            let mut reference_ms = None;
            for &(row, index) in group {
                let independent =
                    reference_ms.is_none_or(|time| row.time_ms.abs_diff(time) >= min_gap_ms as u64);
                if independent {
                    event_id = event_id.checked_add(1).ok_or(CaptureError::TooManyEvents)?;
                    first_rows.push(index);
                }
                if independent || measure_from == MeasureFrom::LastRecord {
                    reference_ms = Some(row.time_ms);
                }
                event_by_row[index] = Some(event_id);
            }
        }

        Ok(CaptureResult {
            event_by_row,
            first_rows,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
