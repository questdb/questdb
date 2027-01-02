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

//! DISTINCT whose rows go out as their batch comes in: the first row of each key, up to a
//! LIMIT.
//!
//! It selects rows of its input and copies none. Where several drivers read the input, each
//! has a `Distinct` of its own, which leaves few rows for the one that reads what the
//! drivers select.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, ColumnDesc, DictInput, Mapping};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Sel;
use crate::kernel::group::dict_cache::{synthetic_dict_desc, DictSeenBits, MAX_DICT_CACHE_ENTRIES};
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::key_columns::{KeyReader, SymbolKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::room_for;
use crate::kernel::simd::Tier;
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use std::mem::MaybeUninit;

/// The keys that one execution of a DISTINCT met.
pub struct Distinct {
    key: KeySpec,
    /// The keys that the LIMIT still takes.
    room: usize,
    keys: KeyReader,
    map: KeyMap,
    numbers: AcVec<u32>,
    failure: CellErrors,
    /// Per-RG bitset cache skipping already-seen codes on single-key `layout::DICT` inputs.
    dict_seen: DictSeenBits,
    /// Row indices and signed codes of newly seen dictionary candidates in the current batch.
    dict_candidates: AcVec<u32>,
    dict_codes: AcVec<i32>,
}

impl Distinct {
    /// The first `limit` different values of the columns `keys`, where NULL equals NULL.
    pub fn new(
        keys: &[(u32, SqlType)],
        limit: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let key = KeySpec::new(keys, allocator)?;
        Ok(Self {
            room: limit,
            keys: KeyReader::new(&key.shape, allocator)?,
            map: KeyMap::new(&key.shape, Tier::detect(), allocator)?,
            numbers: AcVec::new_in(allocator.clone()),
            failure: CellErrors::new(allocator.clone()),
            dict_seen: DictSeenBits::new(allocator),
            dict_candidates: AcVec::new_in(allocator.clone()),
            dict_codes: AcVec::new_in(allocator.clone()),
            key,
        })
    }

    /// The error of a key that the last push met before the limit.
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// Reads as many rows as `selected` has room for. Writes the numbers of the first rows
    /// of new keys to it, and returns how many there are. A key that
    /// [failed](Self::failure) ends the input.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn push(
        &mut self,
        columns: &[ColumnDesc],
        selected: &mut [MaybeUninit<u32>],
    ) -> KernelResult<usize> {
        let rows = selected.len();
        if rows > u32::MAX as usize {
            return Err(KernelError::invalid(format!(
                "distinct batch has too many rows ({rows})"
            )));
        }
        let input = GroupInput {
            columns,
            rows,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let (mut from, mut count) = (0, 0);
        self.failure.clear();
        input.cut(BATCH_ROWS, &self.numbers.allocator().clone(), |batch| {
            if self.room == 0 {
                return Ok(false);
            }
            let rows = batch.rows;
            let tier = Tier::detect();
            if self.key.columns.len() == 1 {
                let key_col = self.key.columns[0];
                let key_ty = self.key.shape.columns()[0].ty;
                if let Some(desc) = batch.columns.get(key_col as usize) {
                    if desc.layout == layout::DICT
                        && desc.error_count == 0
                        && desc.ty == key_ty.code()
                    {
                        // SAFETY: forwarded to the caller.
                        let dict = unsafe {
                            DictInput::parse(desc, key_col, key_ty, rows, Sel::All(rows))
                        }?;
                        if dict.dict_len <= MAX_DICT_CACHE_ENTRIES {
                            // SAFETY: forwarded to the caller.
                            let taken = unsafe {
                                self.push_dict_batch(
                                    desc,
                                    &dict,
                                    key_col,
                                    rows,
                                    from as u32,
                                    tier,
                                    selected.get_mut(count..).unwrap_or_default(),
                                )
                            }?;
                            from += rows;
                            count += taken;
                            self.room -= taken;
                            return Ok(true);
                        }
                    }
                }
            }
            let (key, columns) = (&self.key, batch.columns);
            let mut read = |rows| {
                let symbols = SymbolKeys::Own;
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.keys
                        .read(&key.shape, columns, &key.columns, rows, symbols, tier)
                }
            };
            let mut good = rows;
            if let Some(error) = read(rows)? {
                good = error.row as usize;
                read(good)?;
                // SAFETY: the data of the error lies in the batch.
                unsafe { self.failure.push(error) }?;
            }
            let numbers = room_for(good, &mut self.numbers)?;
            // SAFETY: forwarded to the caller.
            if let Err(err) = unsafe { self.map.number(&mut self.keys, numbers) } {
                self.dict_seen.invalidate();
                return Err(err);
            }
            let added = self.map.added();
            let taken = self.room.min(added.len());
            let free = selected.get_mut(count..).unwrap_or_default();
            for (selected, row) in free.iter_mut().zip(added.iter().take(taken)) {
                selected.write(from as u32 + row);
            }
            from += rows;
            count += taken;
            self.room -= taken;
            Ok(self.failure.records().is_empty())
        })?;
        if self.room == 0 {
            // the result is complete without the key that failed
            self.failure.clear();
        }
        Ok(count)
    }

    /// Processes a single-key [`layout::DICT`] chunk via [`DictSeenBits`]: already-seen local
    /// codes skip dictionary lookup and `KeyMap` probing in one L1 bit-test.
    ///
    /// # Safety
    /// As for [`Distinct::push`].
    #[allow(clippy::too_many_arguments)]
    unsafe fn push_dict_batch(
        &mut self,
        desc: &ColumnDesc,
        dict: &DictInput,
        column: u32,
        rows: usize,
        base_row: u32,
        tier: Tier,
        out: &mut [MaybeUninit<u32>],
    ) -> KernelResult<usize> {
        if rows == 0 {
            return Ok(0);
        }
        self.dict_seen.prepare(dict.dict_id, dict.dict_len, 0)?;
        self.dict_candidates.clear();
        self.dict_codes.clear();

        let dict_len = dict.dict_len;
        let seen = &mut self.dict_seen;
        let candidates = &mut self.dict_candidates;
        let codes_buf = &mut self.dict_codes;

        let mut visit = |row: usize, physical: usize| -> KernelResult<()> {
            let code = dict.code_at_physical(physical);
            if (code as u32) < dict_len {
                if !seen.test(code as u32) {
                    if let Err(err) = candidates
                        .push(row as u32)
                        .and_then(|()| codes_buf.push(code))
                    {
                        seen.rollback_codes(codes_buf);
                        return Err(err.into());
                    }
                    seen.set(code as u32);
                }
            } else if code == -1 {
                if !seen.has_seen_null() {
                    if let Err(err) = candidates
                        .push(row as u32)
                        .and_then(|()| codes_buf.push(-1))
                    {
                        seen.rollback_codes(codes_buf);
                        return Err(err.into());
                    }
                    seen.set_null();
                }
            } else {
                seen.rollback_codes(codes_buf);
                return Err(DictInput::invalid_code(column, physical, code, dict_len));
            }
            Ok(())
        };

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => visit(0, physical)?,
            &Mapping::Run { start, step: 1 } => {
                let start = start as usize;
                let slice = dict.codes_slice(start, rows);
                for (row, &code) in slice.iter().enumerate() {
                    if (code as u32) < dict_len {
                        if !seen.test(code as u32) {
                            if let Err(err) = candidates
                                .push(row as u32)
                                .and_then(|()| codes_buf.push(code))
                            {
                                seen.rollback_codes(codes_buf);
                                return Err(err.into());
                            }
                            seen.set(code as u32);
                        }
                    } else if code == -1 {
                        if !seen.has_seen_null() {
                            if let Err(err) = candidates
                                .push(row as u32)
                                .and_then(|()| codes_buf.push(-1))
                            {
                                seen.rollback_codes(codes_buf);
                                return Err(err.into());
                            }
                            seen.set_null();
                        }
                    } else {
                        seen.rollback_codes(codes_buf);
                        return Err(DictInput::invalid_code(column, start + row, code, dict_len));
                    }
                }
            }
            &Mapping::Index(index) => {
                for (row, &phys) in index[..rows].iter().enumerate() {
                    visit(row, phys as usize)?;
                }
            }
            &Mapping::Run { start, step } => {
                for row in 0..rows {
                    let physical = (start + step * row as i64) as usize;
                    visit(row, physical)?;
                }
            }
        }

        if self.dict_candidates.is_empty() {
            return Ok(0);
        }

        let cand_len = self.dict_candidates.len();
        let synth = synthetic_dict_desc(desc, &self.dict_codes);
        // SAFETY: `synth` points into `self.dict_codes` and `desc.aux`, both live for this call.
        if let Err(err) = unsafe { self.keys.read_single_dict(&synth, column, cand_len, tier) } {
            self.dict_seen.rollback_codes(&self.dict_codes);
            return Err(err);
        }
        let numbers = match room_for(cand_len, &mut self.numbers) {
            Ok(buf) => buf,
            Err(err) => {
                self.dict_seen.rollback_codes(&self.dict_codes);
                return Err(err);
            }
        };
        // SAFETY: forwarded to the caller.
        if let Err(err) = unsafe { self.map.number(&mut self.keys, numbers) } {
            // `KeyMap::number` resets the map on error, so invalidate all seen bits too.
            self.dict_seen.invalidate();
            return Err(err);
        }
        let added = self.map.added();
        let taken = self.room.min(added.len());
        for (slot, &cand_idx) in out.iter_mut().zip(added.iter().take(taken)) {
            slot.write(base_row + self.dict_candidates[cand_idx as usize]);
        }
        Ok(taken)
    }
}
