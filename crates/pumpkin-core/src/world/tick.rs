//! Runs scheduled block and fluid updates before random ticks in each chunk batch.

use super::World;
use crate::block::{OnScheduledTickArgs, RandomTickArgs};
use pumpkin_data::Block;
use pumpkin_util::math::{position::BlockPos, vector2::Vector2};
use pumpkin_world::level::{RandomTickSample, TickData};
use rustc_hash::FxHashSet;
use std::sync::Arc;

/// Redstone checks the block ticks that have yet to run in this region.
/// A plugin can handle a neighbor update on a different worker, so the
/// pending ticks follow the region that called it.
#[derive(Default)]
pub(super) struct ChunkTickBatch {
    depth: usize,
    pending: FxHashSet<(BlockPos, pumpkin_data::BlockId)>,
}

pub(super) struct ChunkTickScope<'a> {
    world: &'a World,
    route: Option<pumpkin_scheduler::RegionRoute>,
}

impl<'a> ChunkTickScope<'a> {
    fn route() -> Option<pumpkin_scheduler::RegionRoute> {
        pumpkin_scheduler::RegionContext::current().map(|context| context.route())
    }

    pub(super) fn enter(
        world: &'a World,
        pending: FxHashSet<(BlockPos, pumpkin_data::BlockId)>,
    ) -> Self {
        let route = Self::route();
        let mut batch = world.chunk_tick_batches.entry(route).or_default();
        batch.depth += 1;
        // Weather and spawning can trigger nested updates, but only the
        // scheduled block phase supplies a list of pending ticks.
        if !pending.is_empty() {
            debug_assert!(batch.pending.is_empty());
            batch.pending = pending;
        }
        Self { world, route }
    }

    pub(super) fn is_active(world: &World) -> bool {
        world.chunk_tick_batches.contains_key(&Self::route())
    }

    pub(super) fn is_pending(world: &World, pos: BlockPos, block: &Block) -> bool {
        world
            .chunk_tick_batches
            .get(&Self::route())
            .is_some_and(|batch| batch.pending.contains(&(pos, block.id)))
    }

    fn start_block_tick(&self, pos: BlockPos, block: &Block) {
        if let Some(mut batch) = self.world.chunk_tick_batches.get_mut(&self.route) {
            batch.pending.remove(&(pos, block.id));
        }
    }
}

impl Drop for ChunkTickScope<'_> {
    fn drop(&mut self) {
        self.world
            .chunk_tick_batches
            .remove_if_mut(&self.route, |_, batch| {
                batch.depth -= 1;
                batch.depth == 0
            });
    }
}

/// A block, fluid, or random tick selected for a chunk.
///
/// The position determines which region runs the callback. The callback
/// reads the block or fluid at that position when it runs, since an earlier
/// tick may have changed it.
#[derive(Clone, Copy)]
pub(super) enum ChunkTick {
    Block(BlockPos, &'static Block),
    Fluid(BlockPos),
    Random(RandomTickSample),
}

impl ChunkTick {
    const fn chunk(&self) -> Vector2<i32> {
        match self {
            Self::Block(pos, _) | Self::Fluid(pos) => pos.chunk_position(),
            Self::Random(tick) => tick.position.chunk_position(),
        }
    }

    pub(super) fn apply_batch(world: &Arc<World>, ticks: impl Iterator<Item = Self> + Clone) {
        // Block ticks precede fluid and random ticks. A repeater can ask
        // whether another block is still due while its own callback runs.
        let pending = ticks
            .clone()
            .map_while(|tick| match tick {
                Self::Block(pos, block) => Some((pos, block.id)),
                _ => None,
            })
            .collect();
        let scope = ChunkTickScope::enter(world, pending);
        for tick in ticks {
            Self::apply(world, &scope, tick);
        }
    }

    fn apply(world: &Arc<World>, scope: &ChunkTickScope<'_>, tick: Self) {
        match tick {
            Self::Block(pos, scheduled) => {
                scope.start_block_tick(pos, scheduled);
                let block = world.get_block(&pos);
                if block.id != scheduled.id {
                    return;
                }
                if let Some(pumpkin_block) = world.block_registry.get_pumpkin_block(block.id) {
                    pumpkin_block.on_scheduled_tick(OnScheduledTickArgs {
                        world,
                        block,
                        position: &pos,
                    });
                }
            }
            Self::Fluid(pos) => {
                let fluid = world.get_fluid(&pos);
                if let Some(pumpkin_fluid) = world.block_registry.get_pumpkin_fluid(fluid.id) {
                    pumpkin_fluid.on_scheduled_tick(world, fluid, &pos);
                }
            }
            Self::Random(tick) => {
                let pos = tick.position;
                let (block, fluid) = match (tick.tick_block, tick.tick_fluid) {
                    (true, true) => {
                        let (b, f) = world.get_block_and_fluid(&pos);
                        (Some(b), Some(f))
                    }
                    (true, false) => (Some(world.get_block(&pos)), None),
                    (false, true) => (None, Some(world.get_fluid(&pos))),
                    (false, false) => (None, None),
                };
                if let Some(block) = block
                    && let Some(pumpkin_block) = world.block_registry.get_pumpkin_block(block.id)
                {
                    pumpkin_block.random_tick(RandomTickArgs {
                        world,
                        block,
                        position: &pos,
                    });
                }
                if let Some(fluid) = fluid
                    && let Some(pumpkin_fluid) = world.block_registry.get_pumpkin_fluid(fluid.id)
                {
                    pumpkin_fluid.random_tick(fluid, world, &pos);
                }
            }
        }
    }
}
impl ChunkTick {
    pub(super) fn iter(data: &TickData) -> impl Iterator<Item = Self> + Clone {
        let blocks = data
            .block_ticks
            .iter()
            .map(|tick| Self::Block(tick.position, tick.value));
        let fluids = data
            .fluid_ticks
            .iter()
            .map(|tick| Self::Fluid(tick.position));
        let random = data.random_ticks.iter().copied().map(Self::Random);
        blocks.chain(fluids).chain(random)
    }
}

use super::TickingChunks;
use pumpkin_world::region::DeferredRegions;
impl World {
    pub(super) fn ticking_chunks(&self, deferred: &DeferredRegions) -> TickingChunks {
        TickingChunks {
            area: self
                .active_chunks
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
            deferred: (!deferred.is_empty()).then(|| Arc::new(deferred.clone())),
        }
    }
}

impl World {
    /// Runs chunk callbacks in the order supplied by the level. In regional mode,
    /// each region takes its lock once for all three lists.
    pub(super) async fn apply_chunk_ticks(
        self: &Arc<Self>,
        ticks: TickData,
    ) -> Result<(), super::region::RegionAccessError> {
        if self
            .server
            .upgrade()
            .is_some_and(|server| server.advanced_config.world.region_tick_scheduler)
        {
            return self
                .run_chunk_tick_batches(
                    ChunkTick::iter(&ticks),
                    ChunkTick::chunk,
                    |world, batch| {
                        ChunkTick::apply_batch(world, batch.iter().copied());
                    },
                )
                .await;
        }

        // Outside regional mode all scheduled blocks share one priority order,
        // even when two entries are in distant chunks.
        if !ticks.block_ticks.is_empty() {
            self.run_simulation(move |world| {
                ChunkTick::apply_batch(
                    &world,
                    ticks
                        .block_ticks
                        .iter()
                        .map(|tick| ChunkTick::Block(tick.position, tick.value)),
                );
            })
            .await?;
        }
        let fluids = ticks
            .fluid_ticks
            .into_iter()
            .map(|tick| ChunkTick::Fluid(tick.position));
        let random = ticks.random_ticks.into_iter().map(ChunkTick::Random);
        self.run_chunk_tick_batches(fluids, ChunkTick::chunk, |world, batch| {
            ChunkTick::apply_batch(world, batch.iter().copied());
        })
        .await?;
        self.run_chunk_tick_batches(random, ChunkTick::chunk, |world, batch| {
            ChunkTick::apply_batch(world, batch.iter().copied());
        })
        .await
    }
}
