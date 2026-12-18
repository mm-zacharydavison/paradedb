// Copyright (c) 2023-2026 ParadeDB, Inc.
//
// This file is part of ParadeDB - Postgres for Search and Analytics
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

//! A query that keeps each document whose `i64` fast field value is inside any range of a
//! sorted list of ranges. It reads the column one time, in blocks, and tests each value with a
//! binary search over the range starts.
//!
//! An OR of N range queries reads the column N times. This query reads it one time.

use std::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use tantivy::columnar::{Cardinality, Column, ColumnType};
use tantivy::query::{
    AllScorer, BoundsRange, ConstScorer, EmptyScorer, EnableScoring, Explanation,
    FastFieldRangeWeight, Query, Scorer, Weight,
};
use tantivy::schema::Field;
use tantivy::{
    DocId, DocSet, DocSetCost, DriveCost, ProbeCost, Score, SeekDangerResult, SegmentReader,
    TERMINATED, TantivyError, Term, i64_to_u64, u64_to_i64,
};

/// The number of documents that one block of the scan reads.
const BLOCK_SIZE: u32 = 4096;

/// Sorts the ranges and merges the ranges that overlap or touch.
/// Each input range is `[lower, upper]`, both inclusive, in `i64`.
pub fn normalize_ranges(mut ranges: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    ranges.retain(|(lower, upper)| lower <= upper);
    ranges.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::with_capacity(ranges.len());
    for (lower, upper) in ranges {
        match merged.last_mut() {
            Some((_, last_upper)) if lower <= last_upper.saturating_add(1) => {
                *last_upper = (*last_upper).max(upper);
            }
            _ => merged.push((lower, upper)),
        }
    }
    merged
}

#[derive(Clone, Debug)]
pub struct RangeSetQuery {
    field: Field,
    field_name: String,
    /// Sorted, merged, inclusive ranges in `i64`.
    ranges: Arc<Vec<(i64, i64)>>,
}

impl RangeSetQuery {
    /// `ranges` must come from [`normalize_ranges`].
    pub fn new(field: Field, field_name: String, ranges: Vec<(i64, i64)>) -> Self {
        Self {
            field,
            field_name,
            ranges: Arc::new(ranges),
        }
    }
}

impl Query for RangeSetQuery {
    fn weight(&self, _enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(RangeSetWeight {
            field: self.field,
            field_name: self.field_name.clone(),
            ranges: self.ranges.clone(),
        }))
    }
}

struct RangeSetWeight {
    field: Field,
    field_name: String,
    ranges: Arc<Vec<(i64, i64)>>,
}

impl Weight for RangeSetWeight {
    fn uses_fast_fields(&self) -> bool {
        true
    }

    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let Some((column, _)) = reader
            .fast_fields()
            .u64_lenient_for_type(Some(&[ColumnType::I64]), &self.field_name)?
        else {
            return Ok(Box::new(EmptyScorer));
        };

        let column_min = column.min_value();
        let column_max = column.max_value();

        // Keep only the ranges that touch the values of this segment, in the u64 value space of
        // the column. The i64 to u64 mapping keeps the order.
        let ranges: Vec<RangeInclusive<u64>> = self
            .ranges
            .iter()
            .map(|&(lower, upper)| i64_to_u64(lower)..=i64_to_u64(upper))
            .filter(|range| *range.end() >= column_min && *range.start() <= column_max)
            .map(|range| (*range.start()).max(column_min)..=(*range.end()).min(column_max))
            .collect();

        if ranges.is_empty() {
            return Ok(Box::new(EmptyScorer));
        }

        if ranges.len() == 1 {
            let range = &ranges[0];
            if *range.start() == column_min
                && *range.end() == column_max
                && column.index.get_cardinality() == Cardinality::Full
            {
                return Ok(Box::new(ConstScorer::new(
                    AllScorer::new(reader.max_doc()),
                    boost,
                )));
            }

            // One range: use the range query of Tantivy, which has a faster scan for one range
            // and uses a binary search on a segment that is sorted by the field.
            let lower = u64_to_i64(*range.start());
            let upper = u64_to_i64(*range.end());
            let weight = FastFieldRangeWeight::new(BoundsRange::new(
                Bound::Included(Term::from_field_i64(self.field, lower)),
                Bound::Included(Term::from_field_i64(self.field, upper)),
            ));
            return weight.scorer(reader, boost);
        }

        Ok(Box::new(ConstScorer::new(
            RangeSetDocSet::new(column, ranges),
            boost,
        )))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut scorer = self.scorer(reader, 1.0)?;
        if scorer.doc() > doc || scorer.seek(doc) != doc {
            return Err(TantivyError::InvalidArgument(format!(
                "Document #({doc}) does not match"
            )));
        }
        Ok(Explanation::new("Const", scorer.score()))
    }
}

/// The sorted, merged ranges in the u64 value space of a column.
struct RangeSet {
    starts: Vec<u64>,
    ends: Vec<u64>,
    lowest: u64,
    highest: u64,
}

impl RangeSet {
    fn new(ranges: Vec<RangeInclusive<u64>>) -> Self {
        let starts: Vec<u64> = ranges.iter().map(|range| *range.start()).collect();
        let ends: Vec<u64> = ranges.iter().map(|range| *range.end()).collect();
        let lowest = starts[0];
        let highest = *ends.last().unwrap();
        Self {
            starts,
            ends,
            lowest,
            highest,
        }
    }

    #[inline]
    fn contains(&self, value: u64) -> bool {
        if value < self.lowest || value > self.highest {
            return false;
        }
        // The count of starts that are at most `value`. It is at least 1, because
        // `value >= lowest`.
        let index = self.starts.partition_point(|&start| start <= value);
        value <= self.ends[index - 1]
    }
}

struct RangeSetDocSet {
    column: Column<u64>,
    ranges: RangeSet,
    num_docs: u32,
    /// The first document of the next block to read.
    next_fetch_start: u32,
    /// The matches of the current block.
    docs: Vec<DocId>,
    position: usize,
    /// A buffer for the values of one block.
    values: Vec<u64>,
}

impl RangeSetDocSet {
    fn new(column: Column<u64>, ranges: Vec<RangeInclusive<u64>>) -> Self {
        let num_docs = column.num_docs();
        let mut docset = Self {
            column,
            ranges: RangeSet::new(ranges),
            num_docs,
            next_fetch_start: 0,
            docs: Vec::with_capacity(BLOCK_SIZE as usize),
            position: 0,
            values: Vec::with_capacity(BLOCK_SIZE as usize),
        };
        docset.fetch_until_match();
        docset
    }

    /// Reads blocks from `next_fetch_start` until a block has a match or the column ends.
    fn fetch_until_match(&mut self) {
        self.docs.clear();
        self.position = 0;
        while self.docs.is_empty() && self.next_fetch_start < self.num_docs {
            let start = self.next_fetch_start;
            let end = start.saturating_add(BLOCK_SIZE).min(self.num_docs);
            let rows = self.column.index.docid_range_to_rowids(start..end);
            let count = (rows.end - rows.start) as usize;
            if count > 0 {
                self.values.resize(count, 0);
                self.column
                    .values
                    .get_range(rows.start as u64, &mut self.values[..count]);
                let ranges = &self.ranges;
                for (offset, &value) in self.values.iter().enumerate() {
                    if ranges.contains(value) {
                        self.docs.push(rows.start + offset as u32);
                    }
                }
                // Convert the row ids to doc ids. A document with more than one value can match
                // more than one time.
                self.column.index.select_batch_in_place(start, &mut self.docs);
                self.docs.dedup();
            }
            self.next_fetch_start = end;
        }
    }
}

impl DocSet for RangeSetDocSet {
    #[inline]
    fn advance(&mut self) -> DocId {
        self.position += 1;
        if let Some(&doc) = self.docs.get(self.position) {
            return doc;
        }
        self.fetch_until_match();
        self.doc()
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.docs.get(self.position).copied().unwrap_or(TERMINATED)
    }

    fn seek(&mut self, target: DocId) -> DocId {
        let current = self.doc();
        if current >= target {
            return current;
        }
        if self.docs.last().is_some_and(|&last| last >= target) {
            self.position += self.docs[self.position..].partition_point(|&doc| doc < target);
            return self.doc();
        }
        self.next_fetch_start = self.next_fetch_start.max(target);
        self.fetch_until_match();
        self.doc()
    }

    /// Tests only `target`, with one lookup in the column.
    fn seek_danger(&mut self, target: DocId) -> SeekDangerResult {
        if target >= self.num_docs {
            return SeekDangerResult::SeekLowerBound(TERMINATED);
        }
        let ranges = &self.ranges;
        if self
            .column
            .values_for_doc(target)
            .any(|value| ranges.contains(value))
        {
            self.docs.clear();
            self.docs.push(target);
            self.position = 0;
            self.next_fetch_start = target + 1;
            SeekDangerResult::Found
        } else {
            SeekDangerResult::SeekLowerBound(target + 1)
        }
    }

    fn size_hint(&self) -> u32 {
        self.num_docs / 10
    }

    fn cost(&self) -> DocSetCost {
        // The same cost as the fast field range query: a scan of the full column.
        DocSetCost::new(
            DriveCost((self.num_docs as f64 * 0.8) as u64),
            ProbeCost::FAST_FIELD,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_merges_and_sorts() {
        let ranges = vec![(10, 19), (0, 4), (5, 7), (30, 29), (15, 25)];
        assert_eq!(normalize_ranges(ranges), vec![(0, 7), (10, 25)]);
    }

    #[test]
    fn normalize_keeps_extremes() {
        let ranges = vec![(i64::MIN, -1), (0, i64::MAX)];
        assert_eq!(normalize_ranges(ranges), vec![(i64::MIN, i64::MAX)]);
    }

    #[test]
    fn range_set_contains() {
        let set = RangeSet::new(vec![2..=4, 10..=10, 20..=30]);
        let hits: Vec<u64> = (0..35).filter(|value| set.contains(*value)).collect();
        assert_eq!(hits, vec![2, 3, 4, 10, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30]);
    }
}
