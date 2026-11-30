// Copyright (C) 2024-2026  The Software Heritage developers
// See the AUTHORS file at the top-level directory of this distribution
// License: GNU General Public License version 3, or any later version
// See top-level LICENSE file for more information

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use dsi_progress_logger::{concurrent_progress_logger, ProgressLog};
use mimalloc::MiMalloc;
use rayon::prelude::*;
use sux::prelude::{AtomicBitVec, BitVec};
use sux::traits::AtomicBitVecOps;
use value_traits::slices::SliceByValue;

use dataset_writer::{ParallelDatasetWriter, ParquetTableWriter};
use swh_graph::graph::*;
use swh_graph::mph::DynMphf;
use swh_graph::utils::mmap::NumberMmap;
use swh_graph::NodeType;
use swh_graph_stdlib::collections::{AdaptiveNodeSet, NodeSet, ReadNodeSet};

use swh_provenance_db_build::filters::{is_root_revrel, NodeFilter};
use swh_provenance_db_build::frontier_set::{schema, to_parquet, writer_properties};
use swh_provenance_db_build::FrontierDefinition;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Parser, Debug)]
/** Given as input a binary file with, for each directory, the newest date of first
 * occurrence of any of the content in its subtree (well, DAG), ie.,
 * max_{for all content} (min_{for all occurrence of content} occurrence).
 * Produces a boolean vector, indicating for each directory if it is part of the
 * "provenance frontier", [as defined in swh-provenance](https://gitlab.softwareheritage.org/swh/devel/swh-provenance/-/blob/ae09086a3bd45c7edbc22691945b9d61200ec3c2/swh/provenance/algos/revision.py#L210)
 */
struct Args {
    graph_path: PathBuf,
    #[arg(long)]
    /// Maximum number of bytes in a thread's output Parquet buffer,
    /// before it is flushed to disk
    thread_buffer_size: Option<usize>,
    #[arg(value_enum)]
    #[arg(long, default_value_t = NodeFilter::Heads)]
    /// Subset of revisions and releases to traverse from
    node_filter: NodeFilter,
    #[arg(long)]
    /// Path to read the array of max timestamps from
    ///
    /// Required with '--frontier-definition legacy' (the default)
    max_timestamps: Option<PathBuf>,
    #[arg(long, default_value = "legacy")]
    /// Which definition of "frontier directories to use
    frontier_definition: FrontierDefinition,
    #[arg(long)]
    /// Path to a directory where to write the bitvec of frontier-ness
    directories_out: PathBuf,
}

pub fn main() -> Result<()> {
    let args = Args::parse();

    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    log::info!("Loading graph");
    let graph = swh_graph::graph::SwhBidirectionalGraph::new(args.graph_path)
        .context("Could not load graph")?
        .init_properties()
        .load_properties(|props| props.load_maps::<DynMphf>())
        .context("Could not load maps")?
        .load_properties(|props| props.load_timestamps())
        .context("Could not load timestamps")?;
    log::info!("Graph loaded.");

    let frontiers = match args.frontier_definition {
        FrontierDefinition::Legacy => {
            let max_timestamps = args
                .max_timestamps
                .as_ref()
                .context("'--frontier-definition legacy' requires --max-timestamps")?;
            let max_timestamps =
                NumberMmap::<byteorder::BE, i64, _>::new(max_timestamps, graph.num_nodes())
                    .with_context(|| format!("Could not mmap {}", max_timestamps.display()))?;
            find_legacy_frontiers(&graph, &max_timestamps, args.node_filter)?
        }
        FrontierDefinition::Depth1 => find_depth1_frontiers(&graph, args.node_filter)?,
    };

    let mut dataset_writer = ParallelDatasetWriter::<ParquetTableWriter<_>>::with_schema(
        args.directories_out,
        (Arc::new(schema()), writer_properties(&graph).build()),
    )?;
    if let Some(autoflush_buffer_size) = args.thread_buffer_size {
        dataset_writer.config.autoflush_buffer_size = Some(autoflush_buffer_size);
    }

    let mut pl = concurrent_progress_logger!(
        item_name = "node",
        display_memory = true,
        local_speed = true,
        expected_updates = Some(graph.num_nodes()),
    );
    pl.start("[step 2/2] Writing frontiers");

    to_parquet(&graph, frontiers, dataset_writer, &mut pl)?;

    pl.done();

    Ok(())
}

fn find_depth1_frontiers<G>(graph: &G, node_filter: NodeFilter) -> Result<BitVec>
where
    G: SwhBackwardGraph + SwhForwardGraph + SwhGraphWithProperties + Send + Sync + 'static,
    <G as SwhGraphWithProperties>::Maps: swh_graph::properties::Maps,
    <G as SwhGraphWithProperties>::Timestamps: swh_graph::properties::Timestamps,
{
    let frontiers = <AtomicBitVec>::new(graph.num_nodes());

    let NodeFilter::All = node_filter else {
        todo!("--frontier-definition depth1 with --node-filter heads");
    };

    let mut pl = concurrent_progress_logger!(
        item_name = "node",
        display_memory = true,
        local_speed = true,
        expected_updates = Some(graph.num_nodes()),
    );
    pl.start("[step 1/2] Visiting directories...");
    swh_graph::utils::shuffle::par_iter_shuffled_range(0..graph.num_nodes()).try_for_each_with(
        pl.clone(),
        |thread_pl, root| -> Result<()> {
            if graph.properties().node_type(root) == NodeType::Directory
                && graph
                    .successors(root)
                    .into_iter()
                    .all(|succ| graph.properties().node_type(succ) != NodeType::Directory)
            {
                frontiers.set(root, true, Ordering::Relaxed);
            }
            thread_pl.light_update();
            Ok(())
        },
    )?;

    pl.done();

    log::info!("Visits done, finishing output");

    BitVec::try_from(frontiers).context("Could not cast AtomicBitVec to BitVec")
}

fn find_legacy_frontiers<G>(
    graph: &G,
    max_timestamps: impl SliceByValue<Value = i64> + Sync + Copy,
    node_filter: NodeFilter,
) -> Result<BitVec>
where
    G: SwhBackwardGraph + SwhForwardGraph + SwhGraphWithProperties + Send + Sync + 'static,
    <G as SwhGraphWithProperties>::Maps: swh_graph::properties::Maps,
    <G as SwhGraphWithProperties>::Timestamps: swh_graph::properties::Timestamps,
{
    let frontiers = AtomicBitVec::new(graph.num_nodes());

    let mut pl = concurrent_progress_logger!(
        item_name = "node",
        display_memory = true,
        local_speed = true,
        expected_updates = Some(graph.num_nodes()),
    );
    pl.start("[step 1/2] Visiting revisions' directories...");
    swh_graph::utils::shuffle::par_iter_shuffled_range(0..graph.num_nodes()).try_for_each_with(
        pl.clone(),
        |thread_pl, root| -> Result<()> {
            if is_root_revrel(graph, node_filter, root) {
                if let Some(root_dir) = swh_graph_stdlib::find_root_dir(graph, root)
                    .context("Could not pick root directory")?
                {
                    find_legacy_frontiers_in_root_directory(
                        graph,
                        max_timestamps,
                        &frontiers,
                        root,
                        root_dir,
                    )?;
                }
            }
            thread_pl.light_update();
            Ok(())
        },
    )?;

    pl.done();

    log::info!("Visits done, finishing output");

    BitVec::try_from(frontiers).context("Could not cast AtomicBitVec to BitVec")
}

fn find_legacy_frontiers_in_root_directory<G>(
    graph: &G,
    max_timestamps: impl SliceByValue<Value = i64>,
    frontiers: &AtomicBitVec,
    revrel_id: NodeId,
    root_dir_id: NodeId,
) -> Result<()>
where
    G: SwhForwardGraph + SwhGraphWithProperties,
    <G as SwhGraphWithProperties>::Maps: swh_graph::properties::Maps,
    <G as SwhGraphWithProperties>::Timestamps: swh_graph::properties::Timestamps,
{
    let Some(revrel_timestamp) = graph.properties().author_timestamp(revrel_id) else {
        return Ok(());
    };

    let is_frontier = |dir: NodeId, dir_max_timestamp: i64| {
        // Detect if a node is a frontier according to
        // https://gitlab.softwareheritage.org/swh/devel/swh-provenance/-/blob/ae09086a3bd45c7edbc22691945b9d61200ec3c2/swh/provenance/algos/revision.py#L210
        if dir_max_timestamp < revrel_timestamp {
            // All content is earlier than revision

            // No need to check if it's depth > 1, given that we excluded the root dir above */
            if graph
                .successors(dir)
                .into_iter()
                .any(|succ| graph.properties().node_type(succ) == NodeType::Content)
            {
                // Contains at least one blob
                return true;
            }
        }

        false
    };

    let mut visited = AdaptiveNodeSet::new(graph.num_nodes());
    let mut stack = vec![root_dir_id]; // The root dir itself cannot be a frontier

    while let Some(node) = stack.pop() {
        for succ in graph.successors(node) {
            if graph.properties().node_type(succ) == NodeType::Directory {
                let dir_max_timestamp = max_timestamps
                    .get_value(succ)
                    .expect("max_timestamps too small");
                if dir_max_timestamp == i64::MIN {
                    // Somehow does not have a max timestamp. Presumably because it does not
                    // have any content.
                    continue;
                }
                if is_frontier(succ, dir_max_timestamp) {
                    frontiers.set(succ, true, Ordering::Relaxed);
                } else if !visited.contains(succ) {
                    stack.push(succ);
                    visited.insert(succ);
                }
            }
        }
    }

    Ok(())
}
