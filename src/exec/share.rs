//! Sharing the reading of files evenly between threads.
//!
//! DataFusion gives every thread one equal part of a large file. Threads are never equally fast, so the last part
//! finishes well after the others, which have nothing left to do. A thread that is done does take the next part that
//! nobody has started, so all that's missing is more parts. They start large and get smaller towards the end, because
//! only the last ones decide how long threads wait for each other.
use super::group::{GroupExec, Phys, Plan, down, with_children};
use super::keys::IsWanted;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNode;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::sorts::sort::SortExec;

/// The smallest part worth opening a file for, in bytes.
const LEAST: u64 = 1 << 20;
/// No part has to be smaller than one in this many.
const MOST: u64 = 256;

#[derive(Debug)]
pub struct ShareFiles {
    pub least: u64,
}

impl ShareFiles {
    /// With `eager`, small files are cut up too.
    pub fn new(eager: bool) -> ShareFiles {
        ShareFiles { least: if eager { 1 } else { LEAST } }
    }

    fn rewrite(&self, plan: Plan, best: bool) -> Result<Plan> {
        let below = plan.children().into_iter().cloned().zip(best_asked(&plan, best));
        let children = below.map(|(c, best)| self.rewrite(c, best)).collect::<Result<Vec<_>>>()?;
        if !children.is_empty() {
            return with_children(plan, children);
        }
        Ok(down::<DataSourceExec>(&plan).and_then(|s| self.share(s, best)).unwrap_or(plan))
    }

    fn share(&self, s: &DataSourceExec, best: bool) -> Option<Plan> {
        let any: &dyn std::any::Any = s.data_source().as_ref();
        let c = any.downcast_ref::<FileScanConfig>()?;
        let source: &dyn std::any::Any = c.file_source().as_ref();
        // Threads take parts from each other only where the order of rows doesn't matter.
        if !source.is::<ParquetSource>()
            || c.file_groups.len() < 2
            || c.preserve_order
            || !c.output_ordering.is_empty()
            || c.output_partitioning.is_some()
            || c.limit.is_some()
            || best && c.file_source().filter().is_some_and(|f| learns(&f))
        {
            return None;
        }
        let files: Vec<&PartitionedFile> = c.file_groups.iter().flat_map(|g| g.iter()).collect();
        let parts = cut(&files.iter().map(|f| f.range()).collect::<Vec<_>>(), c.file_groups.len(), self.least);
        // All parts end up in one queue, in this order, whichever group they are in.
        let parts = parts.into_iter().map(|(i, from, to)| files[i].clone().with_range(from as i64, to as i64));
        let parts: Vec<_> = parts.collect();
        let each = parts.len().div_ceil(c.file_groups.len());
        let mut groups: Vec<_> = parts.chunks(each.max(1)).map(|p| FileGroup::new(p.to_vec())).collect();
        groups.resize_with(c.file_groups.len(), || FileGroup::new(vec![]));
        let config = FileScanConfigBuilder::from(c.clone()).with_file_groups(groups).build();
        Some(DataSourceExec::from_data_source(config))
    }
}

/// Whether a filter gets stricter while rows are read, as it does when looking for the best few. Equal parts then find
/// good rows sooner, because one of them starts near the end of the file, and rows are often in some order.
pub fn learns(filter: &Phys) -> bool {
    let has = |test: fn(&Phys) -> bool| filter.exists(|e| Ok(test(e))).unwrap_or(true);
    has(|e| e.is::<DynamicFilterPhysicalExpr>()) && !has(|e| e.is::<IsWanted>())
}

/// Whether each child of a step is asked for the best few rows only, and is told which ones still have a chance. `asked`
/// says the same of the step.
pub fn best_asked(p: &Plan, asked: bool) -> Vec<bool> {
    let first = down::<SortExec>(p).is_some_and(|s| s.fetch().is_some())
        || down::<AggregateExec>(p).is_some_and(|a| a.group_expr().is_empty());
    let mut each = vec![asked || first; p.children().len()];
    // What is known about groups says nothing about their rows.
    if down::<GroupExec>(p).is_some() {
        *each.last_mut().unwrap() = false;
    }
    each
}

/// Cuts ranges of bytes into parts for some threads: which range a part is of, and its own start and end.
fn cut(ranges: &[(u64, u64)], threads: usize, least: u64) -> Vec<(usize, u64, u64)> {
    let mut left: u64 = ranges.iter().map(|r| r.1 - r.0).sum();
    let least = least.max(left / MOST);
    let mut parts = vec![];
    for (i, (mut from, to)) in ranges.iter().copied().enumerate() {
        while from < to {
            let size = (left / (threads as u64 * 2)).max(least);
            // Rather a slightly larger part than a tiny one after it.
            let end = if to - from < size + least { to } else { from + size };
            parts.push((i, from, end));
            left -= end - from;
            from = end;
        }
    }
    parts
}

impl PhysicalOptimizerRule for ShareFiles {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        self.rewrite(plan, false)
    }
    fn name(&self) -> &str {
        "share_files"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_cover_every_byte_once() {
        for (ranges, threads, least) in [
            (vec![(0, 1000)], 4, 1),
            (vec![(0, 250), (250, 500), (500, 750), (750, 1003)], 4, 10),
            (vec![(0, 5), (0, 0), (0, 1 << 40), (7, 9)], 3, 1 << 20),
            (vec![(0, 3)], 8, 1 << 20),
        ] {
            let parts = cut(&ranges, threads, least);
            let mut next: Vec<u64> = ranges.iter().map(|r| r.0).collect();
            for (i, from, to) in &parts {
                assert!(*from == next[*i] && from < to, "{parts:?}");
                next[*i] = *to;
            }
            assert_eq!(next, ranges.iter().map(|r| r.1).collect::<Vec<_>>());
            assert!(parts.len() < 400, "{}", parts.len());
        }
        let sizes: Vec<u64> = cut(&[(0, 1 << 30)], 4, 1 << 20).iter().map(|p| p.2 - p.1).collect();
        assert!(sizes[0] == 1 << 27 && *sizes.last().unwrap() < 1 << 24);
    }
}
