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

//! The merge of streams of batches, each in the order of a timestamp, into that
//! order.
//!
//! A step takes rows until a stream has none left, as its next batch may go before
//! the rows of the others. The last rows of the streams bound the step: up to the
//! lowest of them every row is there. So a step knows its rows before it merges
//! them, and merges sorted runs as a sort does.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::{null_of, SqlType};
use crate::kernel::simd::Tier;
use crate::kernel::sort::encode::{Encoder, Input};
use crate::kernel::sort::entry::{Entry, Fixed};
use crate::kernel::sort::keys::{flags, KeyDesc, SortKeys};
use crate::kernel::sort::merge::{merge, split, Room};
use crate::kernel::sort::run::is_rising;
use std::ptr;

/// Maximum stream count handled on the stack without per-step allocation.
const INLINE_STREAMS: usize = 16;

/// Variable-width gather column kinds (matching `NativeSort.GATHER_VAR_*`).
pub const GATHER_VAR_VARCHAR: i32 = 0;
pub const GATHER_VAR_STRING: i32 = 1;
pub const GATHER_VAR_BINARY: i32 = 2;

const VARCHAR_FLAG_INLINED: u64 = 1;
const VARCHAR_FLAG_NULL: u64 = 4;
const VARCHAR_LEN_MASK: u32 = (1 << 28) - 1;

/// Rows of the batch of a stream that follow each other in the order, as Java reads
/// them.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub stream: u32,
    pub from: u32,
    pub to: u32,
}

// NativeSort.java writes or reads it at these places.
assert_layout!(Stretch, 12, stream = 0, from = 4, to = 8);

/// The rows of a step, as Java reads them.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct Step {
    /// The address of the [`Stretch`]es, valid until the next step.
    pub stretches: u64,
    pub count: u64,
}

pub struct Streams {
    keys: SortKeys,
    encoder: Encoder,
    streams: AcVec<Stream>,
    /// The rows of a step, each with its stream in the high half.
    order: AcVec<u64>,
    stretches: AcVec<Stretch>,
    /// Pre-sized `3 * count` workspace for `split` (`cuts`, `ends`, `middles`).
    scratch: AcVec<usize>,
    room: Room,
    step: Step,
}

/// The current batch of a stream.
struct Stream {
    entries: AcVec<Fixed<1>>,
    /// The first row that no step took.
    from: usize,
}

impl Stream {
    fn rest(&self) -> &[Fixed<1>] {
        self.entries.get(self.from..).unwrap_or(&[])
    }
}

impl Streams {
    /// A merge of `count` streams of batches in the order, falling with `is_desc`, of
    /// a timestamp of type `ty`. Of rows with equal ones, those of an earlier stream go
    /// first.
    pub fn new(
        allocator: QdbAllocator,
        ty: i32,
        count: usize,
        is_desc: bool,
    ) -> KernelResult<Self> {
        let key = KeyDesc {
            column: 0,
            ty,
            flags: if is_desc { flags::DESC } else { 0 },
            symbol_count: 0,
        };
        let keys = SortKeys::new(allocator.clone(), &[key], false)?;
        if keys.words() != Some(1) || keys.holds_symbols() {
            return Err(KernelError::invalid(format!(
                "stream merge key type {ty} does not fit in one word"
            )));
        }
        let mut streams = AcVec::with_capacity_in(count, allocator.clone())?;
        for _ in 0..count {
            streams.push(Stream { entries: AcVec::new_in(allocator.clone()), from: 0 })?;
        }
        let mut scratch = AcVec::new_in(allocator.clone());
        scratch.resize(3 * count, 0)?;
        Ok(Self {
            keys,
            encoder: Encoder::new(allocator.clone(), Tier::detect()),
            streams,
            order: AcVec::new_in(allocator.clone()),
            stretches: AcVec::new_in(allocator.clone()),
            scratch,
            room: Room::new(allocator),
            step: Step::default(),
        })
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.keys.allocator()
    }

    /// Gives stream `stream`, whose rows the steps took, its next batch: the
    /// timestamps of `rows` rows. Returns the first failure of their cells, which
    /// lasts until the next call.
    ///
    /// # Safety
    /// As for [`Encoder::load`], for the column.
    pub unsafe fn feed(
        &mut self,
        stream: usize,
        timestamps: &ColumnDesc,
        rows: usize,
    ) -> KernelResult<Option<&CellError>> {
        let count = self.streams.len();
        let target = self
            .streams
            .get_mut(stream)
            .filter(|stream| stream.rest().is_empty())
            .ok_or_else(|| {
                KernelError::invalid(format!("a batch for stream {stream} of {count}"))
            })?;
        let input = Input {
            columns: std::slice::from_ref(timestamps),
            batch_rows: rows,
            from: 0,
            rows,
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        target.entries.clear();
        target.from = 0;
        self.encoder.begin(&self.keys, rows)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.encoder.load(&self.keys, 0..1, &input, rows, None) }?;
        if self.encoder.failure(rows).is_none() {
            let words = self.encoder.lane(0).iter().zip((stream as u64) << 32..);
            target
                .entries
                .extend(words.map(|(&word, row)| Fixed { words: [word], row }))?;
            if !is_rising(self.encoder.tier(), &target.entries) {
                target.entries.clear();
                return Err(KernelError::invalid("unsorted stream batch"));
            }
        }
        Ok(self.encoder.failure(rows))
    }

    /// Takes the next rows of the order, `max_rows` at most, and at least one unless
    /// no stream has any. The step ends with the last row that a stream has.
    pub fn step(&mut self, max_rows: usize) -> KernelResult<&Step> {
        let Self { streams, order, stretches, scratch, room, step, .. } = self;
        stretches.clear();
        let count = streams.len();
        let last = streams.iter().filter_map(|stream| stream.rest().last());
        let Some(bound) = last.reduce(|a, b| if b.is_before(a) { b } else { a }) else {
            *step = Step::default();
            return Ok(step);
        };
        if max_rows == 0 {
            *step = Step::default();
            return Ok(step);
        }
        let (cuts, rest) = scratch.split_at_mut(count);
        let (ends, middles) = rest.split_at_mut(count);
        cuts.fill(0);
        let mut inline_runs: [&[Fixed<1>]; INLINE_STREAMS] = [&[]; INLINE_STREAMS];
        let mut heap_runs: AcVec<&[Fixed<1>]> = AcVec::new_in(order.allocator().clone());
        let runs: &mut [&[Fixed<1>]] = if count <= INLINE_STREAMS {
            &mut inline_runs[..count]
        } else {
            heap_runs.resize(count, &[])?;
            &mut heap_runs[..]
        };
        let mut rows = 0;
        for (stream, run) in streams.iter().zip(runs.iter_mut()) {
            let rest = stream.rest();
            let ready = rest.partition_point(|entry| !bound.is_before(entry));
            rows += ready;
            *run = rest.get(..ready).unwrap_or(rest);
        }
        if rows == 0 {
            return Err(KernelError::invalid("unsorted stream batch"));
        }
        rows = rows.min(max_rows);
        split(runs, rows, cuts, ends, middles);
        for (run, &cut) in runs.iter_mut().zip(cuts.iter()) {
            *run = run.get(..cut).unwrap_or(run);
        }
        order.clear();
        order.resize(rows, 0)?;
        merge(runs, room, order)?;
        for (stream, &cut) in streams.iter_mut().zip(cuts.iter()) {
            stream.from += cut;
        }
        for stretch in order.chunk_by(|&row, &next| next == row + 1) {
            let first = stretch.first().copied().unwrap_or(0);
            let from = first as u32;
            stretches.push(Stretch {
                stream: (first >> 32) as u32,
                from,
                to: from + stretch.len() as u32,
            })?;
        }
        *step = Step {
            stretches: stretches.as_ptr() as u64,
            count: stretches.len() as u64,
        };
        Ok(step)
    }

    /// Skips up to `max_rows` merged rows across the live streams in O(K log N) using `split`,
    /// advancing each stream's cursor without merging `order` or copying any column payloads.
    /// Writes each stream's updated row cursor into `out_positions` (`len == stream count`) and
    /// returns the number of rows skipped.
    pub fn skip(&mut self, max_rows: usize, out_positions: &mut [i32]) -> KernelResult<usize> {
        let Self { streams, order, scratch, .. } = self;
        let count = streams.len();
        if out_positions.len() < count {
            return Err(KernelError::invalid(
                "skip positions buffer smaller than stream count",
            ));
        }
        let last = streams.iter().filter_map(|stream| stream.rest().last());
        let Some(bound) = last.reduce(|a, b| if b.is_before(a) { b } else { a }) else {
            for (dst, stream) in out_positions.iter_mut().zip(streams.iter()) {
                *dst = stream.from as i32;
            }
            return Ok(0);
        };
        if max_rows == 0 {
            for (dst, stream) in out_positions.iter_mut().zip(streams.iter()) {
                *dst = stream.from as i32;
            }
            return Ok(0);
        }
        let (cuts, rest) = scratch.split_at_mut(count);
        let (ends, middles) = rest.split_at_mut(count);
        cuts.fill(0);
        let mut inline_runs: [&[Fixed<1>]; INLINE_STREAMS] = [&[]; INLINE_STREAMS];
        let mut heap_runs: AcVec<&[Fixed<1>]> = AcVec::new_in(order.allocator().clone());
        let runs: &mut [&[Fixed<1>]] = if count <= INLINE_STREAMS {
            &mut inline_runs[..count]
        } else {
            heap_runs.resize(count, &[])?;
            &mut heap_runs[..]
        };
        let mut rows = 0;
        for (stream, run) in streams.iter().zip(runs.iter_mut()) {
            let rest = stream.rest();
            let ready = rest.partition_point(|entry| !bound.is_before(entry));
            rows += ready;
            *run = rest.get(..ready).unwrap_or(rest);
        }
        if rows == 0 {
            return Err(KernelError::invalid("unsorted stream batch"));
        }
        rows = rows.min(max_rows);
        split(runs, rows, cuts, ends, middles);
        for ((stream, &cut), dst) in streams
            .iter_mut()
            .zip(cuts.iter())
            .zip(out_positions.iter_mut())
        {
            stream.from += cut;
            *dst = stream.from as i32;
        }
        Ok(rows)
    }

    /// Gathers a fixed-width column of `ty` (width 1, 2, 4, 8, 16, or 32 bytes) from `descs`
    /// (one [`ColumnDesc`] per stream) into `dst` following the `order` produced by the last
    /// [`Self::step`].
    ///
    /// # Safety
    /// Every stream referenced in `self.order` must have a valid `ColumnDesc` in `descs` whose
    /// layout is `FIXED` or `ABSENT` and whose backing memory covers all rows referenced by
    /// `self.order`; `dst` must have room for `self.order.len() * width` bytes.
    pub unsafe fn gather_fixed(
        &self,
        descs: &[ColumnDesc],
        ty: i32,
        dst: *mut u8,
    ) -> KernelResult<()> {
        let count = self.streams.len();
        if descs.len() < count {
            return Err(KernelError::invalid(
                "gather descriptors fewer than stream count",
            ));
        }
        let sql_ty = SqlType::of(ty);
        let Some(width) = sql_ty.fixed_width() else {
            return Err(KernelError::invalid(format!(
                "unsupported fixed gather type {ty}"
            )));
        };
        if self.order.is_empty() {
            return Ok(());
        }
        let mut all_contiguous = true;
        let mut inline_ptrs = [0u64; INLINE_STREAMS];
        let mut heap_ptrs = AcVec::new_in(self.order.allocator().clone());
        let ptrs: &mut [u64] = if count <= INLINE_STREAMS {
            &mut inline_ptrs[..count]
        } else {
            heap_ptrs.resize(count, 0)?;
            &mut heap_ptrs[..]
        };
        for (s, desc) in descs[..count].iter().enumerate() {
            if desc.layout == layout::FIXED && desc.index == 0 && desc.identity_step == 1 {
                ptrs[s] = desc
                    .data
                    .wrapping_add((desc.identity_start as isize * width as isize) as u64);
            } else if desc.layout == layout::FIXED || desc.layout == layout::ABSENT {
                all_contiguous = false;
            } else {
                return Err(KernelError::invalid(format!(
                    "unsupported fixed gather layout {}",
                    desc.layout
                )));
            }
        }
        let order = self.order.as_slice();
        if all_contiguous {
            // SAFETY: every referenced stream is contiguous FIXED and `dst` has room for `order.len() * width`.
            unsafe {
                match width {
                    1 => gather_contiguous::<u8>(order, ptrs, dst.cast()),
                    2 => gather_contiguous::<u16>(order, ptrs, dst.cast()),
                    4 => gather_contiguous::<u32>(order, ptrs, dst.cast()),
                    8 => gather_contiguous::<u64>(order, ptrs, dst.cast()),
                    16 => gather_contiguous::<[u64; 2]>(order, ptrs, dst.cast()),
                    32 => gather_contiguous::<[u64; 4]>(order, ptrs, dst.cast()),
                    _ => return Err(KernelError::invalid(format!("unsupported width {width}"))),
                }
            }
            return Ok(());
        }
        let null = null_of(sql_ty)?;
        // SAFETY: every referenced stream is FIXED or ABSENT and `dst` has room for `order.len() * width`.
        unsafe {
            match width {
                1 => gather_general::<u8>(order, descs, null[0], dst.cast()),
                2 => gather_general::<u16>(
                    order,
                    descs,
                    u16::from_ne_bytes([null[0], null[1]]),
                    dst.cast(),
                ),
                4 => gather_general::<u32>(
                    order,
                    descs,
                    u32::from_ne_bytes([null[0], null[1], null[2], null[3]]),
                    dst.cast(),
                ),
                8 => {
                    let mut b = [0u8; 8];
                    b.copy_from_slice(&null[..8]);
                    gather_general::<u64>(order, descs, u64::from_ne_bytes(b), dst.cast());
                }
                16 => {
                    let mut lo = [0u8; 8];
                    let mut hi = [0u8; 8];
                    lo.copy_from_slice(&null[..8]);
                    hi.copy_from_slice(&null[8..16]);
                    gather_general::<[u64; 2]>(
                        order,
                        descs,
                        [u64::from_ne_bytes(lo), u64::from_ne_bytes(hi)],
                        dst.cast(),
                    );
                }
                32 => {
                    let mut words = [0u64; 4];
                    let (chunks, _) = null[..32].as_chunks::<8>();
                    for (w, chunk) in words.iter_mut().zip(chunks) {
                        *w = u64::from_ne_bytes(*chunk);
                    }
                    gather_general::<[u64; 4]>(order, descs, words, dst.cast());
                }
                _ => return Err(KernelError::invalid(format!("unsupported width {width}"))),
            }
        }
        Ok(())
    }

    /// Computes the exact data buffer byte length required by [`Self::gather_var`] for the
    /// current step's `order`.
    ///
    /// # Safety
    /// Every stream referenced in `self.order` must have a valid `ColumnDesc` in `descs` for
    /// `var_kind` (or `layout::ABSENT`).
    pub unsafe fn var_data_size(&self, descs: &[ColumnDesc], var_kind: i32) -> KernelResult<u64> {
        let count = self.streams.len();
        if descs.len() < count {
            return Err(KernelError::invalid(
                "gather descriptors fewer than stream count",
            ));
        }
        let expected_layout = match var_kind {
            GATHER_VAR_VARCHAR => layout::VARCHAR,
            GATHER_VAR_STRING => layout::STRING,
            GATHER_VAR_BINARY => layout::BINARY,
            _ => {
                return Err(KernelError::invalid(format!(
                    "unsupported variable gather kind {var_kind}"
                )))
            }
        };
        for desc in &descs[..count] {
            if desc.layout != expected_layout && desc.layout != layout::ABSENT {
                return Err(KernelError::invalid(format!(
                    "unsupported variable gather layout {} for kind {var_kind}",
                    desc.layout
                )));
            }
        }
        let mut total = 0u64;
        match var_kind {
            GATHER_VAR_VARCHAR => {
                for &ord in self.order.as_slice() {
                    let s = (ord >> 32) as usize;
                    let r = ord as u32;
                    // SAFETY: `s < count <= descs.len()`.
                    let desc = unsafe { descs.get_unchecked(s) };
                    if desc.layout == layout::ABSENT {
                        continue;
                    }
                    // SAFETY: caller guarantees valid mapping and aux memory for row `r`.
                    let phys = unsafe { physical_row(desc, r) };
                    let lo = unsafe { ptr::read_unaligned((desc.aux as *const u64).add(phys * 2)) };
                    if (lo & (VARCHAR_FLAG_INLINED | VARCHAR_FLAG_NULL)) == 0 {
                        let len = ((lo as u32) >> 4) & VARCHAR_LEN_MASK;
                        total = total
                            .checked_add(len as u64)
                            .ok_or_else(|| KernelError::invalid("variable gather size overflow"))?;
                    }
                }
            }
            GATHER_VAR_STRING | GATHER_VAR_BINARY => {
                let null_len = if var_kind == GATHER_VAR_STRING {
                    4u64
                } else {
                    8u64
                };
                for &ord in self.order.as_slice() {
                    let s = (ord >> 32) as usize;
                    let r = ord as u32;
                    // SAFETY: `s < count <= descs.len()`.
                    let desc = unsafe { descs.get_unchecked(s) };
                    if desc.layout == layout::ABSENT {
                        total = total
                            .checked_add(null_len)
                            .ok_or_else(|| KernelError::invalid("variable gather size overflow"))?;
                        continue;
                    }
                    // SAFETY: caller guarantees valid mapping and aux memory for row `r`.
                    let phys = unsafe { physical_row(desc, r) };
                    let aux = desc.aux as *const u64;
                    let start = unsafe { ptr::read_unaligned(aux.add(phys)) };
                    let end = unsafe { ptr::read_unaligned(aux.add(phys + 1)) };
                    total = total
                        .checked_add(end.saturating_sub(start))
                        .ok_or_else(|| KernelError::invalid("variable gather size overflow"))?;
                }
            }
            _ => unreachable!(),
        }
        Ok(total)
    }

    /// Gathers a variable-width column (`VARCHAR`, `STRING`, or `BINARY`) into `dst_aux` and
    /// `dst_data` (with starting data offset `dst_data_base_off`) following `self.order`.
    ///
    /// # Safety
    /// Every stream referenced in `self.order` must have a valid `ColumnDesc` in `descs` for
    /// `var_kind` (or `layout::ABSENT`). `dst_aux` and `dst_data` must have capacity for all
    /// rows and bytes reported by [`Self::var_data_size`]. For `STRING`/`BINARY`, `dst_aux`
    /// points directly to the first row's end-offset slot (after the initial `0` offset).
    pub unsafe fn gather_var(
        &self,
        descs: &[ColumnDesc],
        var_kind: i32,
        dst_aux: *mut u8,
        dst_data: *mut u8,
        dst_data_base_off: u64,
    ) -> KernelResult<()> {
        let count = self.streams.len();
        if descs.len() < count {
            return Err(KernelError::invalid(
                "gather descriptors fewer than stream count",
            ));
        }
        let expected_layout = match var_kind {
            GATHER_VAR_VARCHAR => layout::VARCHAR,
            GATHER_VAR_STRING => layout::STRING,
            GATHER_VAR_BINARY => layout::BINARY,
            _ => {
                return Err(KernelError::invalid(format!(
                    "unsupported variable gather kind {var_kind}"
                )))
            }
        };
        for desc in &descs[..count] {
            if desc.layout != expected_layout && desc.layout != layout::ABSENT {
                return Err(KernelError::invalid(format!(
                    "unsupported variable gather layout {} for kind {var_kind}",
                    desc.layout
                )));
            }
        }
        let mut dst_off = 0u64;
        match var_kind {
            GATHER_VAR_VARCHAR => {
                let mut out_aux = dst_aux as *mut u64;
                for &ord in self.order.as_slice() {
                    let s = (ord >> 32) as usize;
                    let r = ord as u32;
                    // SAFETY: `s < count <= descs.len()`.
                    let desc = unsafe { descs.get_unchecked(s) };
                    if desc.layout == layout::ABSENT {
                        // SAFETY: `out_aux` has room for `2 * order.len()` u64s.
                        unsafe {
                            ptr::write_unaligned(out_aux, VARCHAR_FLAG_NULL);
                            ptr::write_unaligned(
                                out_aux.add(1),
                                (dst_data_base_off + dst_off) << 16,
                            );
                        }
                        out_aux = unsafe { out_aux.add(2) };
                        continue;
                    }
                    // SAFETY: caller guarantees valid mapping and backing buffers for row `r`.
                    let phys = unsafe { physical_row(desc, r) };
                    let src_aux = (desc.aux as *const u64).wrapping_add(phys * 2);
                    let lo = unsafe { ptr::read_unaligned(src_aux) };
                    let hi = unsafe { ptr::read_unaligned(src_aux.add(1)) };
                    let cur_off = dst_data_base_off + dst_off;
                    if (lo & (VARCHAR_FLAG_INLINED | VARCHAR_FLAG_NULL)) != 0 {
                        let out_hi = (cur_off << 16) | (hi & 0xFFFF);
                        unsafe {
                            ptr::write_unaligned(out_aux, lo);
                            ptr::write_unaligned(out_aux.add(1), out_hi);
                        }
                    } else {
                        let len = (((lo as u32) >> 4) & VARCHAR_LEN_MASK) as usize;
                        let src_off = (hi >> 16) as usize;
                        if len > 0 {
                            unsafe {
                                ptr::copy_nonoverlapping(
                                    (desc.data as *const u8).add(src_off),
                                    dst_data.add(dst_off as usize),
                                    len,
                                );
                            }
                        }
                        let out_hi = (cur_off << 16) | (hi & 0xFFFF);
                        unsafe {
                            ptr::write_unaligned(out_aux, lo);
                            ptr::write_unaligned(out_aux.add(1), out_hi);
                        }
                        dst_off += len as u64;
                    }
                    out_aux = unsafe { out_aux.add(2) };
                }
            }
            GATHER_VAR_STRING | GATHER_VAR_BINARY => {
                let is_string = var_kind == GATHER_VAR_STRING;
                let mut out_aux = dst_aux as *mut u64;
                for &ord in self.order.as_slice() {
                    let s = (ord >> 32) as usize;
                    let r = ord as u32;
                    // SAFETY: `s < count <= descs.len()`.
                    let desc = unsafe { descs.get_unchecked(s) };
                    if desc.layout == layout::ABSENT {
                        if is_string {
                            unsafe {
                                ptr::write_unaligned(
                                    dst_data.add(dst_off as usize).cast::<i32>(),
                                    -1i32,
                                );
                            }
                            dst_off += 4;
                        } else {
                            unsafe {
                                ptr::write_unaligned(
                                    dst_data.add(dst_off as usize).cast::<i64>(),
                                    -1i64,
                                );
                            }
                            dst_off += 8;
                        }
                        unsafe { ptr::write_unaligned(out_aux, dst_data_base_off + dst_off) };
                        out_aux = unsafe { out_aux.add(1) };
                        continue;
                    }
                    // SAFETY: caller guarantees valid mapping and backing buffers for row `r`.
                    let phys = unsafe { physical_row(desc, r) };
                    let aux = desc.aux as *const u64;
                    let start = unsafe { ptr::read_unaligned(aux.add(phys)) };
                    let end = unsafe { ptr::read_unaligned(aux.add(phys + 1)) };
                    let len = end.saturating_sub(start) as usize;
                    if len > 0 {
                        unsafe {
                            ptr::copy_nonoverlapping(
                                (desc.data as *const u8).add(start as usize),
                                dst_data.add(dst_off as usize),
                                len,
                            );
                        }
                        dst_off += len as u64;
                    }
                    unsafe { ptr::write_unaligned(out_aux, dst_data_base_off + dst_off) };
                    out_aux = unsafe { out_aux.add(1) };
                }
            }
            _ => {
                return Err(KernelError::invalid(format!(
                    "unsupported variable gather kind {var_kind}"
                )))
            }
        }
        Ok(())
    }
}

#[inline(always)]
unsafe fn physical_row(desc: &ColumnDesc, row: u32) -> usize {
    if desc.index != 0 {
        // SAFETY: `desc.index` points to at least `row + 1` valid `i32` indices.
        unsafe { *(desc.index as *const i32).add(row as usize) as usize }
    } else {
        (desc.identity_start as isize + desc.identity_step as isize * row as isize) as usize
    }
}

#[inline(always)]
unsafe fn gather_contiguous<T: Copy>(order: &[u64], ptrs: &[u64], dst: *mut T) {
    for (i, &ord) in order.iter().enumerate() {
        let s = (ord >> 32) as usize;
        let r = ord as u32 as usize;
        // SAFETY: caller validated all stream pointers and destination capacity.
        let src = unsafe { *ptrs.get_unchecked(s) } as *const T;
        unsafe { ptr::write_unaligned(dst.add(i), ptr::read_unaligned(src.add(r))) };
    }
}

#[inline(always)]
unsafe fn gather_general<T: Copy>(order: &[u64], descs: &[ColumnDesc], null_val: T, dst: *mut T) {
    for (i, &ord) in order.iter().enumerate() {
        let s = (ord >> 32) as usize;
        let r = ord as u32;
        // SAFETY: caller validated stream descriptors and destination capacity.
        let desc = unsafe { descs.get_unchecked(s) };
        let val = if desc.layout == layout::ABSENT {
            null_val
        } else {
            let phys = unsafe { physical_row(desc, r) };
            unsafe { ptr::read_unaligned((desc.data as *const T).add(phys)) }
        };
        unsafe { ptr::write_unaligned(dst.add(i), val) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::SqlType;

    fn fixed_desc<T>(data: &[T], ty: SqlType) -> ColumnDesc {
        ColumnDesc {
            ty: ty.code(),
            layout: layout::FIXED,
            data: data.as_ptr() as u64,
            data_size: std::mem::size_of_val(data) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    #[test]
    fn skip_and_gather_fixed_widths_and_layouts() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let k0 = [1i64, 4, 7, 10];
        let k1 = [2i64, 5, 8, 11];
        let k2 = [3i64, 6, 9, 12];
        let d0 = fixed_desc(&k0, SqlType::LONG);
        let d1 = fixed_desc(&k1, SqlType::LONG);
        let d2 = fixed_desc(&k2, SqlType::LONG);

        let mut streams = Streams::new(allocator.clone(), SqlType::LONG.code(), 3, false).unwrap();
        unsafe {
            assert!(streams.feed(0, &d0, k0.len()).unwrap().is_none());
            assert!(streams.feed(1, &d1, k1.len()).unwrap().is_none());
            assert!(streams.feed(2, &d2, k2.len()).unwrap().is_none());
        }

        // Skip first 5 rows ([1,2,3,4,5]) without copying.
        let mut pos = [0i32; 3];
        let skipped = streams.skip(5, &mut pos).unwrap();
        assert_eq!(skipped, 5);
        assert_eq!(pos, [2, 2, 1]);

        // Step the next 4 rows ([6, 7, 8, 9]).
        let step = streams.step(4).unwrap();
        assert_eq!(step.count, 4);

        let d_i64 = [d0, d1, d2];
        let mut out_i64 = [0i64; 4];
        unsafe {
            streams
                .gather_fixed(&d_i64, SqlType::LONG.code(), out_i64.as_mut_ptr().cast())
                .unwrap();
        }
        assert_eq!(out_i64, [6, 7, 8, 9]);

        // Indexed i32 column on s0, ABSENT on s1, reversed identity_step=-1 on s2.
        let v0 = [100i32, 400, 700, 1000];
        let v2 = [1200i32, 900, 600, 300];
        let idx0 = [0i32, 1, 2, 3];
        let d_i32 = [
            ColumnDesc {
                ty: SqlType::INT.code(),
                layout: layout::FIXED,
                data: v0.as_ptr() as u64,
                data_size: std::mem::size_of_val(&v0) as u64,
                index: idx0.as_ptr() as u64,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                ty: SqlType::INT.code(),
                layout: layout::ABSENT,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                ty: SqlType::INT.code(),
                layout: layout::FIXED,
                data: v2.as_ptr() as u64,
                data_size: std::mem::size_of_val(&v2) as u64,
                identity_start: 3,
                identity_step: -1,
                ..ColumnDesc::default()
            },
        ];
        let mut out_i32 = [0i32; 4];
        unsafe {
            streams
                .gather_fixed(&d_i32, SqlType::INT.code(), out_i32.as_mut_ptr().cast())
                .unwrap();
        }
        // Merged rows: (s2, r1 -> phys 2 = 600), (s0, r2 = 700), (s1, r2 = NULL), (s2, r2 -> phys 1 = 900)
        assert_eq!(out_i32, [600, 700, i32::MIN, 900]);

        drop((streams, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn gather_var_varchar_string_and_binary() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let k0 = [1i64, 3];
        let k1 = [2i64, 4];
        let d0 = fixed_desc(&k0, SqlType::LONG);
        let d1 = fixed_desc(&k1, SqlType::LONG);

        let mut streams = Streams::new(allocator.clone(), SqlType::LONG.code(), 2, false).unwrap();
        unsafe {
            assert!(streams.feed(0, &d0, k0.len()).unwrap().is_none());
            assert!(streams.feed(1, &d1, k1.len()).unwrap().is_none());
        }
        // Step up to bound (3): yields [1, 2, 3].
        assert_eq!(streams.step(4).unwrap().count, 3);

        let mut aux0 = [0u8; 32];
        // Row 0: inline "hi" (len 2)
        aux0[0] = (2u8 << 4) | 1u8;
        aux0[1] = b'h';
        aux0[2] = b'i';
        // Row 1: out-of-line 12 bytes at offset 0
        let long_str = b"0123456789ab";
        let hdr1: u32 = (long_str.len() as u32) << 4;
        aux0[16..20].copy_from_slice(&hdr1.to_le_bytes());
        aux0[20..26].copy_from_slice(&long_str[..6]);
        let d_vc = [
            ColumnDesc {
                ty: SqlType::VARCHAR.code(),
                layout: layout::VARCHAR,
                data: long_str.as_ptr() as u64,
                data_size: long_str.len() as u64,
                aux: aux0.as_ptr() as u64,
                aux_size: aux0.len() as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                ty: SqlType::VARCHAR.code(),
                layout: layout::ABSENT,
                ..ColumnDesc::default()
            },
        ];

        let need = unsafe { streams.var_data_size(&d_vc, GATHER_VAR_VARCHAR).unwrap() };
        assert_eq!(need, long_str.len() as u64);

        let mut dst_aux = vec![0u8; 3 * 16];
        let mut dst_data = vec![0u8; need as usize];
        unsafe {
            streams
                .gather_var(
                    &d_vc,
                    GATHER_VAR_VARCHAR,
                    dst_aux.as_mut_ptr(),
                    dst_data.as_mut_ptr(),
                    100,
                )
                .unwrap();
        }
        // Row 0: s0[0] inline "hi" with base_data_offset=100 in bytes 10..16
        assert_eq!(dst_aux[0], (2u8 << 4) | 1u8);
        assert_eq!(&dst_aux[1..3], b"hi");
        assert_eq!(
            u64::from_le_bytes(dst_aux[8..16].try_into().unwrap()) >> 16,
            100
        );
        // Row 1: s1[0] ABSENT -> NULL header 0x04, offset 100
        assert_eq!(dst_aux[16], 4);
        assert_eq!(
            u64::from_le_bytes(dst_aux[24..32].try_into().unwrap()) >> 16,
            100
        );
        // Row 2: s0[1] out-of-line 12 bytes at offset 100
        assert_eq!(
            u32::from_le_bytes(dst_aux[32..36].try_into().unwrap()),
            hdr1
        );
        assert_eq!(
            u64::from_le_bytes(dst_aux[40..48].try_into().unwrap()) >> 16,
            100
        );
        assert_eq!(&dst_data[..], long_str);

        drop((streams, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn gather_rejects_unread_and_mismatched_layouts() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut streams = Streams::new(allocator.clone(), SqlType::LONG.code(), 2, false).unwrap();
        let k0 = [10i64, 30];
        let k1 = [20i64, 40];
        let d0 = fixed_desc(&k0, SqlType::LONG);
        let d1 = fixed_desc(&k1, SqlType::LONG);
        unsafe {
            assert!(streams.feed(0, &d0, 2).unwrap().is_none());
            assert!(streams.feed(1, &d1, 2).unwrap().is_none());
        }
        assert_eq!(streams.step(2).unwrap().count, 2);

        // gather_fixed must reject layout::UNREAD even when data == 0 (no null deref UB)
        let unread_fixed = [
            d0,
            ColumnDesc {
                ty: SqlType::LONG.code(),
                layout: layout::UNREAD,
                data: 0,
                ..ColumnDesc::default()
            },
        ];
        let mut dst = [0i64; 2];
        assert!(unsafe {
            streams.gather_fixed(&unread_fixed, SqlType::LONG.code(), dst.as_mut_ptr().cast())
        }
        .is_err());

        // var_data_size and gather_var must reject UNREAD and mismatched var layouts
        for (var_kind, bad_layout) in [
            (GATHER_VAR_VARCHAR, layout::UNREAD),
            (GATHER_VAR_VARCHAR, layout::VARCHAR_SLICE),
            (GATHER_VAR_VARCHAR, layout::STRING),
            (GATHER_VAR_STRING, layout::UNREAD),
            (GATHER_VAR_STRING, layout::VARCHAR),
            (GATHER_VAR_BINARY, layout::UNREAD),
            (GATHER_VAR_BINARY, layout::DICT),
        ] {
            let bad_descs = [
                ColumnDesc { layout: layout::ABSENT, ..ColumnDesc::default() },
                ColumnDesc { layout: bad_layout, ..ColumnDesc::default() },
            ];
            assert!(
                unsafe { streams.var_data_size(&bad_descs, var_kind) }.is_err(),
                "var_data_size accepted bad layout {bad_layout} for kind {var_kind}"
            );
            let mut dst_aux = [0u8; 32];
            let mut dst_data = [0u8; 32];
            assert!(
                unsafe {
                    streams.gather_var(
                        &bad_descs,
                        var_kind,
                        dst_aux.as_mut_ptr(),
                        dst_data.as_mut_ptr(),
                        0,
                    )
                }
                .is_err(),
                "gather_var accepted bad layout {bad_layout} for kind {var_kind}"
            );
        }

        drop((streams, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
