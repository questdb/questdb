/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The levels of nodes above a list of blocks. A node of a level stands for [`FANOUT`]
//! nodes of the one below, and those of the lowest level are the blocks.
//!
//! What a node holds, such as the state of an aggregate over the rows of its blocks, is the
//! owner's. Any range of blocks is then a few nodes of each level, so an aggregate of many
//! rows costs the logarithm of their number.

use std::ops::Range;

/// The nodes that one of the next level stands for.
pub const FANOUT: usize = if cfg!(test) { 4 } else { 16 };

/// The number of nodes of each level above `blocks` blocks, from the blocks up. The highest
/// level has at most [`FANOUT`].
pub fn sizes(blocks: usize) -> impl Iterator<Item = usize> {
    std::iter::successors(Some(blocks), |&nodes| {
        (nodes > FANOUT).then(|| nodes.div_ceil(FANOUT))
    })
}

/// Calls `add` with a level and a range of its nodes, until all of them together hold each
/// of `blocks` once. They come in the order of their blocks, which some aggregates need.
/// `levels` is the number of levels.
#[inline(always)]
pub fn cover<E>(
    blocks: Range<usize>,
    levels: usize,
    mut add: impl FnMut(usize, Range<usize>) -> Result<(), E>,
) -> Result<(), E> {
    let (mut from, mut to) = (blocks.start, blocks.end);
    let mut level = 0;
    while level + 1 < levels && to - from >= 2 * FANOUT {
        let first = from.next_multiple_of(FANOUT);
        add(level, from..first)?;
        (from, to) = (first / FANOUT, to / FANOUT);
        level += 1;
    }
    add(level, from..to)?;
    while level > 0 {
        level -= 1;
        let held = to * FANOUT;
        to = blocks.end >> (FANOUT.ilog2() as usize * level);
        add(level, held..to)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nodes_hold_each_block_of_a_range_once() {
        for blocks in [1, FANOUT, FANOUT + 1, 3 * FANOUT * FANOUT + 5] {
            let levels: Vec<usize> = sizes(blocks).collect();
            assert!(levels
                .last()
                .is_some_and(|&nodes| (1..=FANOUT).contains(&nodes)));
            for from in 0..=blocks {
                for to in from..=blocks {
                    let mut held = vec![];
                    let mut nodes_added = 0;
                    let Ok(()) = cover(from..to, levels.len(), |level, nodes| {
                        assert!(nodes.end <= levels[level]);
                        nodes_added += nodes.len();
                        let span = FANOUT.pow(level as u32);
                        held.extend(nodes.start * span..(nodes.end * span).min(blocks));
                        Ok::<(), std::convert::Infallible>(())
                    });
                    let expected: Vec<_> = (from..to).collect();
                    assert_eq!(held, expected, "{from}..{to} of {blocks}");
                    assert!(nodes_added <= 2 * FANOUT * levels.len());
                }
            }
        }
    }
}
