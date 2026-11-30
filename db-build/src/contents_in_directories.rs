// Copyright (C) 2024-2026  The Software Heritage developers
// See the AUTHORS file at the top-level directory of this distribution
// License: GNU General Public License version 3, or any later version
// See top-level LICENSE file for more information

use std::sync::atomic::Ordering;

use anyhow::{Context, Result};
use dataset_writer::{ParallelDatasetWriter, ParquetTableWriter, TableWriter};
use dsi_progress_logger::{concurrent_progress_logger, ProgressLog};
use rayon::prelude::*;
use sux::prelude::{AtomicBitVec, BitVec};
use sux::traits::{AtomicBitVecOps, BitVecOps};
use swh_graph::graph::*;
use swh_graph::NodeType;

use crate::frontier::PathParts;
use crate::x_in_y_dataset::{CntInDirTableBuilder, MAX_PATH_BUFFER_SIZE, MAX_PATH_SIZE};
use crate::FrontierDefinition;

pub fn write_directories_from_contents<G>(
    graph: &G,
    frontier_definition: FrontierDefinition,
    frontier_directories: &BitVec,
    dataset_writer: ParallelDatasetWriter<ParquetTableWriter<CntInDirTableBuilder>>,
) -> Result<()>
where
    G: SwhForwardGraph + SwhLabeledBackwardGraph + SwhGraphWithProperties + Send + Sync + 'static,
    <G as SwhGraphWithProperties>::LabelNames: swh_graph::properties::LabelNames,
    <G as SwhGraphWithProperties>::Maps: swh_graph::properties::Maps,
{
    // List all directories (and contents) forward-reachable from a frontier directories.
    // So when walking backward from a content, if the walk ever sees a directory
    // not in this set then it can safely be ignored as walking further backward
    // won't ever reach a frontier directory.
    let mut pl = concurrent_progress_logger!(
        item_name = "node",
        display_memory = true,
        local_speed = true,
        expected_updates = Some(graph.num_nodes()),
    );
    pl.start("Listing nodes reachable from frontier directories...");
    let reachable_nodes_from_frontier = <AtomicBitVec>::new(graph.num_nodes());
    (0..graph.num_nodes())
        .into_par_iter()
        .for_each_with(pl.clone(), |thread_pl, root| {
            if frontier_directories.get(root) {
                let mut to_visit = vec![root];
                while let Some(node) = to_visit.pop() {
                    if AtomicBitVecOps::get(&reachable_nodes_from_frontier, node, Ordering::Relaxed) {
                        // Node already visisted by another traversal; no need to recurse further
                        continue;
                    }
                    reachable_nodes_from_frontier.set(node, true, Ordering::Relaxed);
                    for succ in graph.successors(node) {
                        match graph.properties().node_type(succ) {
                            NodeType::Directory | NodeType::Content => {
                                to_visit.push(succ);
                            }
                            _ => (),
                        }
                    }
                }
            }
            thread_pl.light_update();
        });
    pl.done();
    let reachable_nodes_from_frontier = BitVec::try_from(reachable_nodes_from_frontier).context("Could not cast AtomicBitVec to BitVec")?;

    let mut pl = concurrent_progress_logger!(
        item_name = "node",
        display_memory = true,
        local_speed = true,
        expected_updates = Some(graph.num_nodes()),
    );
    pl.start("Listing contents in directories...");

    swh_graph::utils::shuffle::par_iter_shuffled_range(0..graph.num_nodes()).try_for_each_init(
        || (dataset_writer.get_thread_writer().unwrap(), pl.clone()),
        |(writer, thread_pl), node| -> Result<()> {
            if BitVecOps::get(&reachable_nodes_from_frontier, node)
                && graph.properties().node_type(node) == NodeType::Content
            {
                write_frontier_directories_from_content(
                    &graph,
                    &frontier_definition,
                    writer,
                    &reachable_nodes_from_frontier,
                    frontier_directories,
                    node,
                )?;
            }
            thread_pl.light_update();
            Ok(())
        },
    )?;
    pl.done();

    Ok(())
}

fn write_frontier_directories_from_content<G>(
    graph: &G,
    frontier_definition: &FrontierDefinition,
    writer: &mut ParquetTableWriter<CntInDirTableBuilder>,
    reachable_nodes_from_frontier: &BitVec,
    frontier_directories: &BitVec,
    cnt: NodeId,
) -> Result<()>
where
    G: SwhLabeledBackwardGraph + SwhGraphWithProperties,
    <G as SwhGraphWithProperties>::LabelNames: swh_graph::properties::LabelNames,
    <G as SwhGraphWithProperties>::Maps: swh_graph::properties::Maps,
{
    let on_directory = |dir: NodeId, path_parts: PathParts| {
        if !reachable_nodes_from_frontier.get(dir) {
            // The directory is not reachable from any frontier directory
            return Ok(false);
        }
        if frontier_directories.get(dir) {
            let mut path = path_parts.build_path(graph);
            if path.len() >= MAX_PATH_SIZE {
                path.clear();
            }

            let mut builder = writer.builder()?;
            if builder.path.values_slice().len() + path.len() > MAX_PATH_BUFFER_SIZE {
                // avoid excessively large row groups
                writer.flush()?;
                builder = writer.builder()?;
            }

            builder
                .cnt
                .append_value(cnt.try_into().expect("NodeId overflowed u64"));
            builder
                .dir
                .append_value(dir.try_into().expect("NodeId overflowed u64"));
            builder.path.append_value(path);
        }
        if frontier_definition == &FrontierDefinition::Depth1 {
            // Depth1 means frontier directories are only directories with
            // no subdirectory.
            // if 'node' is a directory then there is no point in recursing.
            Ok(false)
        } else {
            Ok(true) // always recurse
        }
    };

    let on_revrel = |_cnt: NodeId, _path_parts: PathParts| Ok(());

    crate::frontier::backward_dfs_with_path(
        graph,
        Some(reachable_nodes_from_frontier),
        on_directory,
        on_revrel,
        cnt,
    )
}
