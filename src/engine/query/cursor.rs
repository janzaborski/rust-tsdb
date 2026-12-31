use std::sync::{Arc, RwLockReadGuard};
use std::time::Instant;

use super::QueryContext;
use crate::engine::disk::segment::{SegmentReadSession, SegmentStore};
use crate::engine::metrics::{EngineMetrics, Metric};
use crate::engine::{QueryError, Series};
use crate::model::{LabelSet, Sample, TimeRange};

#[derive(Debug, Clone, PartialEq)]
pub struct SeriesResult {
    pub labels: Arc<LabelSet>,
    pub samples: Vec<Sample>,
}

pub struct QueryCursor<'a> {
    metrics: &'a EngineMetrics,
    disk: Option<RwLockReadGuard<'a, SegmentStore>>,
    range: TimeRange,
    query_context: &'a QueryContext,
    series: Vec<Arc<Series>>,
    next_idx: usize,
    session: SegmentReadSession,
    scratch: Vec<Sample>,
    started: Instant,
    returned_samples: u64,
    failed: bool,
}

pub type QueryCursorItem<'a> = (&'a Arc<LabelSet>, &'a [Sample]);

impl<'a> QueryCursor<'a> {
    pub(crate) fn new(
        metrics: &'a EngineMetrics,
        disk: Option<RwLockReadGuard<'a, SegmentStore>>,
        range: TimeRange,
        query_context: &'a QueryContext,
        series: Vec<Arc<Series>>,
        started: Instant,
    ) -> Self {
        Self {
            metrics,
            disk,
            range,
            query_context,
            series,
            next_idx: 0,
            session: SegmentReadSession::new(),
            scratch: Vec::new(),
            started,
            returned_samples: 0,
            failed: false,
        }
    }

    pub(crate) fn empty(
        metrics: &'a EngineMetrics,
        query_context: &'a QueryContext,
        started: Instant,
    ) -> Self {
        Self::new(
            metrics,
            None,
            TimeRange::new(0, 0),
            query_context,
            Vec::new(),
            started,
        )
    }

    pub fn series_count(&self) -> usize {
        self.series.len()
    }

    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    pub fn next_series(&mut self) -> Result<Option<QueryCursorItem<'_>>, QueryError> {
        if self.next_idx >= self.series.len() {
            return Ok(None);
        }

        let idx = self.next_idx;
        self.next_idx += 1;

        if let Err(err) = self.load_series(idx) {
            self.failed = true;
            return Err(err);
        }

        self.returned_samples += self.scratch.len() as u64;

        Ok(Some((&self.series[idx].labels, &self.scratch)))
    }

    fn load_series(&mut self, idx: usize) -> Result<(), QueryError> {
        if idx.is_multiple_of(256) {
            self.query_context.check_cancelled()?;
        }

        self.scratch.clear();
        let series = &self.series[idx];

        if let Some(disk) = self.disk.as_deref()
            && !disk.is_empty()
        {
            disk.read_series_into(
                &mut self.session,
                series.id,
                self.range,
                self.query_context,
                &mut self.scratch,
            )?;
        }

        let state = series.lock();
        let buffered = state.range(self.range);
        self.query_context.add_loaded_samples(buffered.len())?;
        self.scratch.extend_from_slice(buffered);

        Ok(())
    }

    pub fn collect(mut self) -> Result<Vec<SeriesResult>, QueryError> {
        let mut out = Vec::with_capacity(self.series.len().saturating_sub(self.next_idx));

        while let Some((labels, samples)) = self.next_series()? {
            out.push(SeriesResult {
                labels: Arc::clone(labels),
                samples: samples.to_vec(),
            });
        }

        Ok(out)
    }
}

impl Drop for QueryCursor<'_> {
    fn drop(&mut self) {
        self.metrics.time(Metric::QueryTime, self.started.elapsed());
        self.metrics.add(Metric::Queries, 1);

        if self.failed {
            self.metrics.add(Metric::QueryErrors, 1);
        } else {
            self.metrics.add(Metric::Matched, self.series.len() as u64);
            self.metrics.add(Metric::Returned, self.returned_samples);
        }
    }
}
