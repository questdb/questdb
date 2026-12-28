/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! The place of a row in its partition of a stream: `row_number`, `rank`, `dense_rank`.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::memory::{Buffer, Order};
use crate::kernel::window::ranking::{count_up, dense_ranks, ranks, Place};
use crate::kernel::window::stream::{put, size_of_state, Batch, States, Step};

pub struct Places {
    place: Place,
    /// The result of every row when the window has no ORDER BY, which makes all rows peers.
    of_peers: Option<u64>,
    tier: Tier,
    buffer: Buffer,
}

/// What a partition keeps.
#[derive(Copy, Clone)]
struct Last {
    rows: u64,
    /// The rank of its last row, or the number of its groups of peers.
    rank: u64,
}

impl Places {
    /// `has_order` tells whether the window has an ORDER BY. `buffer` is an empty one.
    pub fn new(place: Place, has_order: bool, tier: Tier, buffer: Buffer) -> KernelResult<Self> {
        let of_peers = match place {
            Place::RowNumber => None,
            Place::Rank | Place::DenseRank if has_order => None,
            Place::Rank | Place::DenseRank => Some(1),
            Place::PercentRank if !has_order => Some(0f64.to_bits()),
            Place::CumeDist if !has_order => Some(1f64.to_bits()),
            _ => {
                return Err(KernelError::invalid(
                    "a stream with places among later rows",
                ))
            }
        };
        Ok(Self { place, of_peers, tier, buffer })
    }
}

impl Step for Places {
    fn state_size(&self) -> usize {
        if self.of_peers.is_some() {
            0
        } else {
            size_of_state::<Last>()
        }
    }

    unsafe fn begin(&self, state: *mut u8) {
        if self.of_peers.is_none() {
            // SAFETY: forwarded to the caller.
            unsafe { put(state, Last { rows: 0, rank: 0 }) };
        }
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        let tier = self.tier;
        dispatch(
            tier,
            Loop(
                #[inline(always)]
                || {
                    let (order, rows) = (Order::Same(batch.rows), 0..batch.rows);
                    let Self { place, of_peers, buffer, .. } = self;
                    // SAFETY: forwarded to the caller, in both calls.
                    unsafe {
                        batch.results.write_all(
                            order,
                            rows,
                            buffer,
                            #[inline(always)]
                            |out| match *of_peers {
                                Some(result) => {
                                    out.fill(result);
                                    Ok(())
                                }
                                None => write_places(*place, batch, out),
                            },
                        )
                    }
                },
            ),
        )
    }
}

/// # Safety
/// As for [`Step::run`]. `out` has a result for each row.
#[inline(always)]
unsafe fn write_places(place: Place, batch: &Batch, out: &mut [u64]) -> KernelResult<()> {
    let Batch { rows, states, is_first_peer: is_first, .. } = *batch;
    if let States::One(address) = states {
        // SAFETY: forwarded to the caller.
        let last = unsafe { &mut *(address as *mut Last) };
        if last.rows == 0 {
            // the first row starts a group, whatever its bit says
            last.rank = is_first.first().map_or(0, |bits| !bits & 1);
        }
        match place {
            Place::RowNumber => count_up(last.rows + 1, out),
            Place::DenseRank => dense_ranks(is_first, &mut last.rank, out),
            _ => ranks(is_first, last.rows as usize, &mut last.rank, out, |ranks| {
                ranks
            }),
        }
        last.rows += rows as u64;
        return Ok(());
    }
    // SAFETY: forwarded to the caller.
    unsafe {
        states.for_each(
            rows,
            #[inline(always)]
            |row, last: &mut Last| {
                last.rows += 1;
                // so does the first row, whatever its bit says
                let starts = (last.rows == 1) as u64;
                let is_first = || is_first[row / 64] >> (row % 64) & 1 | starts;
                out[row] = match place {
                    Place::RowNumber => last.rows,
                    Place::DenseRank => {
                        last.rank += is_first();
                        last.rank
                    }
                    _ => {
                        last.rank = if is_first() == 1 {
                            last.rows
                        } else {
                            last.rank
                        };
                        last.rank
                    }
                };
                Ok(())
            },
        )
    }
}
