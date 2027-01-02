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
//! Reads the output of a FILL with keys, batch by batch.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::fill::columns::{Column, Data, State};
use crate::kernel::fill::keyed::{Filling, Merged};
use crate::kernel::fill::output::{Dictionaries, Values, Writer};
use crate::kernel::fill::picks::off_grid;
use crate::kernel::fill::shape::Part;
use crate::kernel::fill::spec::FillSpec;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use std::sync::Arc;

/// Where a reader is in a part.
struct Place {
    part: Part,
    data: Arc<Data, QdbAllocator>,
    /// The next row of data.
    row: usize,
    /// The first line and the block of the next batch.
    line: u64,
    block: u32,
}

/// What a thread needs to read parts of the output of a [`Filling`].
pub struct FillReader {
    dictionaries: Dictionaries,
    place: Option<Place>,
    /// What the next batch of each block reads of the rows before it: of all blocks when a part
    /// has several batches of each, or else of one after the other.
    states: AcVec<Option<State>>,
    /// The bucket of each line of a batch, and behind it the next one.
    starts: AcVec<i64>,
    writer: Writer,
}

impl Renew for FillReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.place = None;
        let allocator = self.starts.allocator();
        self.states.truncate(1);
        if let Some(slot) = self.states.first_mut() {
            if let Some(state) = slot {
                if state.columns.allocator().shares_accounts(allocator) {
                    state.renew(excess);
                    if excess.takes(state.columns.capacity() * size_of::<Column>()) {
                        *slot = None;
                    }
                } else {
                    *slot = None;
                }
            }
        }
        if self.states.first().is_none_or(|state| state.is_none()) {
            self.states.renew(excess);
        }
        self.starts.renew(excess);
        self.writer.renew(excess);
    }
}

impl FillReader {
    /// `symbols` has the address of the dictionary of each column of the output, or 0.
    pub fn new(spec: &FillSpec, symbols: &[u64], allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            dictionaries: Dictionaries::new(spec, symbols, allocator)?,
            place: None,
            states: AcVec::new_in(allocator.clone()),
            starts: AcVec::new_in(allocator.clone()),
            writer: Writer::new(allocator),
        })
    }

    /// Goes to the part `index` of the output, each of which one reader reads.
    pub fn begin(&mut self, filling: &Filling, index: u64) -> KernelResult<()> {
        let Merged { shape, ranges, .. } = filling.merged()?;
        // the rows of the last part go first
        self.place = None;
        if index >= shape.parts {
            return Err(KernelError::invalid(format!("no part {index} of a FILL")));
        }
        let part = shape.part(index);
        let (data, is_first) = ranges.begin(index)?;
        let row = match is_first {
            // rows that lie before the first bucket are an error of the first batch
            true => 0,
            false => {
                let Some(start) = shape.start_of(filling.grid()?, part.step) else {
                    return Err(KernelError::invalid("a part behind the end of its grid"));
                };
                let buckets: &[i64] = data.base(filling.spec.bucket_at())?.values()?;
                let line = buckets.partition_point(|&bucket| bucket < start)
                    ..buckets.partition_point(|&bucket| bucket <= start);
                let keys = data.keys.get(line.clone()).unwrap_or_default();
                match part.blocks.start {
                    0 => line.start,
                    // the rows of a bucket are ordered by block
                    block => line.start + keys.partition_point(|&key| shape.block_of(key) < block),
                }
            }
        };
        let states = if shape.is_deep() {
            part.blocks.len()
        } else {
            1
        };
        self.states
            .resize_with(states.max(self.states.len()), || None)?;
        let (line, block) = (part.lines.start, part.blocks.start);
        self.place = Some(Place { part, data, row, line, block });
        Ok(())
    }

    /// Writes the next rows of the part to `batch`. [`Progress::NeedsInput`]: they are the
    /// last ones.
    pub fn next(&mut self, filling: &Filling, batch: &mut RowBatch) -> KernelResult<Progress> {
        batch.clear();
        let mut rows = 0;
        while rows == 0 && self.has_next() {
            rows = self.fill(filling, batch)?;
        }
        batch.end(rows, None)?;
        if self.has_next() {
            Ok(Progress::HasOutput)
        } else {
            // Release the range's `Arc<Data>` as soon as this part finishes.
            self.place = None;
            Ok(Progress::NeedsInput)
        }
    }

    fn has_next(&self) -> bool {
        let place = self.place.as_ref();
        place.is_some_and(|place| place.line < place.part.lines.end)
    }

    /// Writes the next batch of the part, and returns its number of rows: none when the clocks
    /// skip its lines.
    fn fill(&mut self, filling: &Filling, batch: &mut RowBatch) -> KernelResult<usize> {
        let Self { dictionaries, place, states, starts, writer } = self;
        let Some(place) = place else { return Ok(0) };
        let Merged { shape, ranges, keys, failed, .. } = filling.merged()?;
        let (spec, grid) = (&*filling.spec, filling.grid()?);
        let Place { part, data, row, line, block } = place;
        let own = *block;
        let end = part.lines.end.min(*line + shape.batch_lines);
        let state = match shape.is_deep() {
            true => (own - part.blocks.start) as usize,
            false => 0,
        };
        let state = states.get_mut(state);
        let state = state.ok_or_else(|| KernelError::invalid("a part with too many blocks"))?;
        if *line == part.lines.start {
            ranges.enter(spec, shape, own, part.step, starts.allocator(), state)?;
        }
        shape.buckets(grid, *line..end, starts)?;
        let mut rows = 0;
        if starts.len() > 1 {
            let values = Values {
                spec,
                constants: &filling.constants,
                state: state.as_ref(),
                data,
                keys: shape.keys_of(own),
                is_joined: ranges.start(own).map_or(&[], |start| &start.is_joined),
                failed,
                dictionaries,
            };
            let key_batch = if spec.key.is_some() {
                let keys = keys.get(own as usize);
                Some(keys.ok_or_else(|| KernelError::invalid("a block without its keys"))?)
            } else {
                None
            };
            let key_columns = key_batch.map_or(&[][..], |batch| batch.columns());
            let (written, taken) = writer.write(grid, values, *row, starts, key_columns, batch)?;
            let (first, key_count, own_rows) =
                (values.keys.first, values.keys.len, *row..*row + taken);
            rows = written;
            *row += taken;
            // the batch may last longer than the execution, and its texts than the range and the
            // state
            if let Some(keys) = key_batch {
                batch.hold(keys)?;
            }
            if spec.has_texts {
                if data.texts.arena().taken() > 0 {
                    batch.hold_texts(data.texts.hold(), 0, 0)?;
                }
                if let Some(texts) = state.as_ref().and_then(|state| state.texts.as_ref()) {
                    batch.hold_texts(texts.clone(), 0, 0)?;
                }
            }
            if let (Some(state), true) = (state, end < part.lines.end) {
                if key_count == 1 {
                    if let Some(last) = own_rows.end.checked_sub(1).filter(|_| taken > 0) {
                        state.read(
                            spec,
                            data,
                            spec.carried(!failed.is_empty()),
                            [(0u32, last as u32)].into_iter(),
                        )?;
                    }
                } else {
                    let pairs = data.keys.get(own_rows.clone()).unwrap_or_default().iter();
                    let pairs = pairs.map(|key| key - first).zip(own_rows.start as u32..);
                    state.read(spec, data, spec.carried(!failed.is_empty()), pairs)?;
                }
            }
        }
        *block += 1;
        if *block == part.blocks.end {
            (*block, *line) = (part.blocks.start, end);
            if end == part.lines.end {
                check_end(filling, place)?;
            }
        }
        Ok(rows)
    }
}

/// Fails when a row of data lies behind the last bucket of a part that ends, and before the next
/// one.
fn check_end(filling: &Filling, place: &Place) -> KernelResult<()> {
    let Merged { shape, .. } = filling.merged()?;
    let buckets: &[i64] = place.data.base(filling.spec.bucket_at())?.values()?;
    let Some(&bucket) = buckets.get(place.row) else {
        return Ok(());
    };
    let grid = filling.grid()?;
    let step = place.part.step;
    if let Some(next) = shape.start_of(grid, step + 1) {
        if bucket > shape.last_of(grid, step) && bucket < next {
            return Err(off_grid(bucket, grid.buckets.after(bucket)));
        }
    }
    Ok(())
}
