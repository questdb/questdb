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

//! A batch of a stream, from its input to the results.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::key_columns::{with_word, KeyReader, StoredWord, SymbolKeys};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::partition::Partitioning;
use crate::kernel::row_store::{address_rows, ColumnReader, FailedCells, RowBatch};
use crate::kernel::simd::{dispatch, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::memory::{with_width, Cells};
use crate::kernel::window::operator::collect::WindowInput;
use crate::kernel::window::operator::lane::no_column;
use crate::kernel::window::operator::rows::put_values;
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

/// A batch in more pieces has too few rows in each.
pub(super) const MOST_LANES: usize = 64;

/// The rows of a batch as a [`Lane`](super::lane::Lane) reads them: their partitions, and the
/// values of their arguments.
///
/// The rows are in one *piece*, or in one for each lane, with those of its partitions. Then the
/// arguments and the results have copies in the order of the pieces, so that lanes read and write
/// values that lie one after another, and no line that another one writes.
pub(super) struct Arrived {
    /// Where each piece starts, and the end of the last one: the first row with an error.
    starts: AcVec<u32>,
    /// By row of a batch in one piece with a PARTITION BY: the number of its partition.
    numbers: AcVec<u32>,
    /// More than any of the numbers.
    partitions: usize,
    /// By kept column that a call reads, in the order of their fields.
    readers: AcVec<ColumnReader>,
    /// The values of each, and the results of each call.
    arguments: AcVec<Cells>,
    results: AcVec<Cells>,
    /// The arguments that failed, see [`Batch::failed`](crate::kernel::window::stream::Batch).
    failed: FailedCells,
    pieces: Pieces,
    end: Mutex<End>,
}

/// The place of each row, and what lies there.
struct Pieces {
    /// By row, for more than one piece.
    places: AcVec<u32>,
    /// The keys, each as a row of a table of keys, and the texts that no batch has.
    keys: AcVec<u64>,
    /// The bytes from one key to the next.
    stride: usize,
    texts: Arena,
    arguments: AcVec<AcVec<u64>>,
    /// The results, and where those of the rows go.
    results: AcVec<(AcVec<u64>, Cells)>,
}

/// How the rows of a batch with a PARTITION BY find their partitions.
#[derive(Copy, Clone)]
pub(super) enum Division<'a> {
    /// In one piece: the function gives the partitions their numbers, and returns how many
    /// there are.
    Numbered(&'a Numbering<'a>),
    /// In a piece for each lane, which knows its partitions by their keys.
    Spread(Partitioning),
}

type Numbering<'a> = dyn Fn(&mut KeyReader, &mut [u32]) -> KernelResult<usize> + 'a;

/// What tells the partitions of the rows of a piece.
#[derive(Copy, Clone)]
pub(super) enum Partitions<'a> {
    /// They are of one, without a PARTITION BY.
    One,
    /// The number of that of each row, and more than any of them.
    Numbered(&'a [u32], usize),
    /// The address of the first of their keys, one for each row, see [`StoredKeys::read`].
    ///
    /// [`StoredKeys::read`]: crate::kernel::key_columns::StoredKeys::read
    Keyed(u64),
}

/// What a driver reads the keys of its batches with.
pub(super) struct PartitionReader {
    keys: KeyReader,
    /// By row: where its key goes.
    addresses: AcVec<u64>,
}

impl PartitionReader {
    pub fn new(own: &KeySpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            keys: KeyReader::new(&own.shape, allocator)?,
            addresses: AcVec::new_in(allocator.clone()),
        })
    }
}

impl Renew for PartitionReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.keys.renew(excess);
        self.addresses.renew(excess);
    }
}

/// The rows before the first one with an error, and this error, if there is one.
struct End {
    rows: usize,
    error: CellErrors,
}

impl Arrived {
    pub fn new(spec: &WindowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut readers = AcVec::new_in(allocator.clone());
        for kept in spec.kept.iter().filter(|kept| kept.field.is_some()) {
            readers.push(ColumnReader::new(kept.ty, allocator)?)?;
        }
        Ok(Self {
            starts: AcVec::new_in(allocator.clone()),
            numbers: AcVec::new_in(allocator.clone()),
            partitions: 1,
            readers,
            arguments: AcVec::new_in(allocator.clone()),
            results: AcVec::new_in(allocator.clone()),
            failed: FailedCells::new(allocator),
            pieces: Pieces {
                places: AcVec::new_in(allocator.clone()),
                keys: AcVec::new_in(allocator.clone()),
                stride: 0,
                texts: Arena::new(allocator.clone()),
                arguments: AcVec::new_in(allocator.clone()),
                results: AcVec::new_in(allocator.clone()),
            },
            end: Mutex::new(End { rows: 0, error: CellErrors::new(allocator.clone()) }),
        })
    }

    /// Reads the rows of `input` up to the first one with a cell that failed. `keys` is there for a
    /// PARTITION BY. `batch` gets the kept columns, and columns with room for the results.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for as long as anyone reads this.
    pub unsafe fn read(
        &mut self,
        spec: &WindowSpec,
        tier: Tier,
        input: &WindowInput,
        mut keys: Option<(&mut PartitionReader, Division)>,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let WindowInput { columns, rows, .. } = *input;
        batch.clear();
        for kept in spec.kept.iter() {
            batch.add(*columns.get(kept.column as usize).ok_or_else(no_column)?)?;
        }
        let end = own(&mut self.end);
        end.rows = rows;
        end.error.clear();
        // SAFETY: forwarded to the caller, in all calls.
        let rows = unsafe {
            if let (Some((reader, _)), Some(KeySpec { shape, columns: own, .. })) =
                (&mut keys, &spec.keys)
            {
                let mut read = |rows| {
                    let keys = &mut reader.keys;
                    keys.read(shape, columns, own, rows, SymbolKeys::Own, tier)
                };
                // the error of the first row that has one ends the input, that of a key before
                // others
                if let Some(error) = read(rows)? {
                    end.set(error.row as usize, &error)?;
                }
                self.read_arguments(spec, tier, input)?;
                let end = own_rows(&mut self.end);
                if end < rows {
                    read(end)?;
                }
                end
            } else {
                self.read_arguments(spec, tier, input)?;
                own_rows(&mut self.end)
            }
        };
        self.arguments.clear();
        for reader in self.readers.iter() {
            let vector = reader.vector();
            let address = vector.bytes().as_ptr() as u64;
            self.arguments
                .push(Cells::column(address, vector.width()))?;
        }
        self.results.clear();
        for call in spec.calls.iter() {
            batch.compute(call.result, 0, |results, _| {
                let address = results.dense_bytes(rows)?.as_mut_ptr() as u64;
                Ok(self.results.push(Cells::column(address, results.width()))?)
            })?;
        }
        self.starts.clear();
        match (keys, &spec.keys) {
            (Some((reader, Division::Spread(partitioning))), Some(own)) => {
                // SAFETY: the reader has the keys of the rows.
                unsafe { self.split(rows, reader, own, partitioning, tier) }?
            }
            (keys, _) => {
                self.pieces.places.clear();
                self.starts.extend_from_slice(&[0, rows as u32])?;
                if let Some((reader, Division::Numbered(number))) = keys {
                    let numbers = room_for(rows, &mut self.numbers)?;
                    self.partitions = number(&mut reader.keys, numbers)?;
                }
            }
        }
        self.failed.clear();
        let read = spec.kept.iter().filter(|kept| kept.field.is_some());
        for (index, _) in read.enumerate().filter(|(_, kept)| !kept.is_read) {
            for error in self.readers[index].errors() {
                let row = error.row as usize;
                if row < rows {
                    let place = self
                        .pieces
                        .places
                        .get(row)
                        .map_or(row, |&place| place as usize);
                    self.failed
                        .push(self.arguments[index].failed(place, *error))?;
                }
            }
        }
        self.failed.sort();
        Ok(())
    }

    /// # Safety
    /// As for [`Arrived::read`].
    unsafe fn read_arguments(
        &mut self,
        spec: &WindowSpec,
        tier: Tier,
        input: &WindowInput,
    ) -> KernelResult<()> {
        let end = own(&mut self.end);
        let read = spec.kept.iter().filter(|kept| kept.field.is_some());
        for (reader, kept) in self.readers.iter_mut().zip(read) {
            let desc = input.columns.get(kept.column as usize);
            // SAFETY: forwarded to the caller.
            unsafe { reader.read(desc.ok_or_else(no_column)?, kept.column, end.rows, tier) }?;
            let error = reader.errors().iter().min_by_key(|error| error.row);
            if let Some(error) = error.filter(|_| kept.is_read) {
                // SAFETY: the reader has the data of the error.
                unsafe { end.set(error.row as usize, error) }?;
            }
        }
        Ok(())
    }

    /// Cuts the first `rows` rows, those of `reader`, into a piece for each lane, with their keys.
    /// The hash of its key tells the lane of a partition.
    ///
    /// # Safety
    /// `reader` has the keys `own` of the rows of the batch, see [`Arrived::read`].
    unsafe fn split(
        &mut self,
        rows: usize,
        reader: &mut PartitionReader,
        own: &KeySpec,
        partitioning: Partitioning,
        tier: Tier,
    ) -> KernelResult<()> {
        assert!(partitioning.count() <= MOST_LANES);
        let PartitionReader { keys, addresses } = reader;
        let Pieces {
            places,
            keys: stored,
            stride,
            texts,
            arguments,
            results,
        } = &mut self.pieces;
        keys.hash(tier)?;
        places.resize(rows, 0)?;
        let (places, hashes) = (&mut places[..], keys.hashes());
        let find_lanes = Loop(
            #[inline(always)]
            || {
                for (lane, &hash) in places.iter_mut().zip(hashes) {
                    *lane = partitioning.of(hash) as u32;
                }
            },
        );
        dispatch(tier, find_lanes);
        let mut nexts = [0; MOST_LANES];
        for &lane in places.iter() {
            nexts[lane as usize % MOST_LANES] += 1;
        }
        let mut end = 0;
        self.starts.push(end)?;
        for next in &mut nexts[..partitioning.count()] {
            end += std::mem::replace(next, end);
            self.starts.push(end)?;
        }
        for place in places.iter_mut() {
            let next = &mut nexts[*place as usize % MOST_LANES];
            *place = *next;
            *next += 1;
        }

        *stride = own.layout.stride();
        stored.resize((BATCH_ROWS * *stride).div_ceil(8), 0)?;
        addresses.resize(BATCH_ROWS, 0)?;
        let addresses = &mut addresses[..rows];
        address_rows(tier, stored.as_mut_ptr() as u64, *stride, places, addresses);
        texts.clear();
        // SAFETY: the rows are of the batch, whose memory is readable (caller), and each has a
        // place of its own.
        unsafe {
            with_word!(own.shape.form(), W => {
                for (&word, &row) in keys.words().iter().zip(addresses.iter()) {
                    (row as *mut W).write_unaligned(W::of(word));
                }
            });
            // the others lie in the batch, which stays until the results are taken
            for key in keys.columns_mut().iter_mut() {
                if key.has_own_texts() {
                    key.keep_texts(texts)?;
                }
            }
            put_values(own, keys, addresses)?;
        }

        let new_words = || AcVec::new_in(self.starts.allocator().clone());
        arguments.resize_with(self.arguments.len(), new_words)?;
        for (cells, moved) in self.arguments.iter_mut().zip(arguments.iter_mut()) {
            let from = *cells;
            *cells = cells_in(moved, from.width())?;
            with_width!(from.width(), T => {
                for (row, &place) in places.iter().enumerate() {
                    // SAFETY: both have a cell for each row.
                    unsafe { cells.write(place as usize, from.read::<T>(row)) };
                }
            })
        }
        results.resize_with(self.results.len(), || (new_words(), Cells::NONE))?;
        for (cells, (moved, to)) in self.results.iter_mut().zip(results.iter_mut()) {
            *to = *cells;
            *cells = cells_in(moved, cells.width())?;
        }
        Ok(())
    }

    /// Ends the input before the row in place `place`, whose result failed with `error`, unless an
    /// earlier one did.
    ///
    /// # Safety
    /// The data of the error is readable.
    #[cold]
    pub unsafe fn fail(&self, place: usize, error: &CellError) -> KernelResult<()> {
        let places = &self.pieces.places[..];
        let row = places.iter().position(|&own| own as usize == place);
        let row = if places.is_empty() {
            place
        } else {
            row.ok_or_else(no_row)?
        };
        let mut end = self.end.lock().unwrap_or_else(PoisonError::into_inner);
        if row < end.rows {
            // SAFETY: forwarded to the caller.
            unsafe { end.set(row, error) }?;
        }
        Ok(())
    }

    /// The number of rows before the first one with an error, whose results the columns of the
    /// batch have now. There are none from then on.
    pub fn take_rows(&mut self) -> usize {
        let rows = std::mem::take(&mut own(&mut self.end).rows);
        let Pieces { places, results, .. } = &self.pieces;
        if !places.is_empty() {
            for (from, &(_, to)) in self.results.iter().zip(results.iter()) {
                with_width!(from.width(), T => {
                    for (row, &place) in places[..rows].iter().enumerate() {
                        // SAFETY: both have a cell for each row.
                        unsafe { to.write(row, from.read::<T>(place as usize)) };
                    }
                })
            }
        }
        rows
    }

    /// The bytes of the memory for the values, the keys and the results.
    pub fn size(&self) -> usize {
        let Pieces { places, keys, texts, arguments, results, .. } = &self.pieces;
        let words = |lists: &[AcVec<u64>]| lists.iter().map(AcVec::capacity).sum::<usize>();
        let results = results.iter().map(|(results, _)| results.capacity());
        let read = self.readers.iter().map(ColumnReader::size);
        4 * (self.starts.capacity() + self.numbers.capacity() + places.capacity())
            + 8 * (keys.capacity() + words(arguments) + results.sum::<usize>())
            + texts.allocated()
            + read.sum::<usize>()
    }

    /// The error that ends the input behind the rows.
    pub fn failure(&mut self) -> Option<&CellError> {
        own(&mut self.end).error.records().first()
    }

    /// The places of the rows of the piece `piece`.
    pub fn piece(&self, piece: usize) -> Range<usize> {
        self.starts[piece] as usize..self.starts[piece + 1] as usize
    }

    /// The partitions of the rows of the piece `piece`.
    pub fn partitions(&self, piece: usize) -> Partitions<'_> {
        let own = self.piece(piece);
        if !self.pieces.places.is_empty() {
            let at = own.start * self.pieces.stride;
            Partitions::Keyed(self.pieces.keys.as_ptr() as u64 + at as u64)
        } else if self.numbers.is_empty() {
            Partitions::One
        } else {
            Partitions::Numbered(&self.numbers[own], self.partitions)
        }
    }

    /// The values of the field `field` by place, see [`WindowSpec`].
    pub fn cells(&self, spec: &WindowSpec, field: usize) -> KernelResult<Cells> {
        let cells = self.arguments.get(field - spec.first_field());
        cells.copied().ok_or_else(no_column)
    }

    /// Where the results of call `call` go, by place.
    pub fn results(&self, call: usize) -> KernelResult<Cells> {
        self.results.get(call).copied().ok_or_else(no_column)
    }

    pub fn failed(&self) -> Option<&FailedCells> {
        Some(&self.failed).filter(|failed| !failed.is_empty())
    }
}

impl End {
    /// # Safety
    /// The data of the error is readable.
    unsafe fn set(&mut self, rows: usize, error: &CellError) -> KernelResult<()> {
        self.rows = rows;
        self.error.clear();
        // SAFETY: forwarded to the caller.
        unsafe { self.error.push(*error) }
    }
}

fn own(end: &mut Mutex<End>) -> &mut End {
    end.get_mut().unwrap_or_else(PoisonError::into_inner)
}

fn own_rows(end: &mut Mutex<End>) -> usize {
    own(end).rows
}

/// Cells of `width` bytes for the rows of a batch, in `memory`.
fn cells_in(memory: &mut AcVec<u64>, width: usize) -> KernelResult<Cells> {
    memory.resize((BATCH_ROWS * width).div_ceil(8), 0)?;
    Ok(Cells::column(memory.as_mut_ptr() as u64, width))
}

#[cold]
fn no_row() -> KernelError {
    KernelError::invalid("a failure in no row of a batch")
}
