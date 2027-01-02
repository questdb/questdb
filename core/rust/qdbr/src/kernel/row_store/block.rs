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

//! The memory of rows.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::lists::{renew_room, Excess, Renew};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::alloc::{AllocError, Allocator, Layout};
use std::ptr::{self, NonNull};
use std::simd::{u8x16, u8x32};

/// The alignment of a block: a cache line, so that a row whose stride divides a
/// line never spans two.
const ALIGNMENT: usize = 64;
/// The alignment of a block of zeros: one that `calloc` has itself. For a larger one Rust
/// writes the zeros, instead of taking pages that the system clears on their first touch.
const ZEROED_ALIGNMENT: usize = 16;
/// The least size of a [`RowArray`]: a query of few groups keeps it for the next execution.
const MIN_ARRAY: usize = 1 << 8;
/// The smallest first chunk of a [`RowBuffer`], kept small so idle queries fit inside
/// `ExecutionMemory.MAX_IDLE_BYTES` and small partitions waste little memory.
const MIN_CHUNK: usize = 1 << 10;
/// The minimum size of subsequent chunks once a [`RowBuffer`] fills its first chunk and query
/// memory allows, avoiding excessive allocations across hundreds of hash-spread partitions.
const LARGE_MIN_CHUNK: usize = 1 << 14;
/// The size above which chunks no longer grow.
const MAX_CHUNK: usize = 1 << 20;

/// Memory that is not initialised, unless [`Block::zeroed`] made it. An empty block takes none.
pub struct Block {
    ptr: NonNull<u8>,
    layout: Layout,
    allocator: QdbAllocator,
}

// SAFETY: a block owns its memory; whoever shares one coordinates the accesses
// through its raw pointer.
unsafe impl Send for Block {}
// SAFETY: as above, a shared block hands out nothing but the pointer.
unsafe impl Sync for Block {}

/// What an empty block points at.
#[repr(align(64))]
struct Nothing;

impl Block {
    pub fn new(size: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::of(size, ALIGNMENT, allocator, QdbAllocator::allocate)
    }

    /// A block without memory.
    pub fn empty(allocator: &QdbAllocator) -> Self {
        Self {
            ptr: NonNull::<Nothing>::dangling().cast(),
            layout: Layout::new::<Nothing>(),
            allocator: allocator.clone(),
        }
    }

    /// A block of zeros. The pages of a large one are cleared by the threads that touch
    /// them first, so threads that fill it together also clear it together.
    pub fn zeroed(size: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::of(
            size,
            ZEROED_ALIGNMENT,
            allocator,
            QdbAllocator::allocate_zeroed,
        )
    }

    /// A cache-line (64-byte) aligned block of zeros, so 64-byte hash buckets never straddle
    /// two cache lines and satisfy `#[repr(align(64))]`.
    pub fn zeroed_aligned(size: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::of(size, ALIGNMENT, allocator, QdbAllocator::allocate_zeroed)
    }

    fn of(
        size: usize,
        alignment: usize,
        allocator: &QdbAllocator,
        allocate: impl FnOnce(&QdbAllocator, Layout) -> Result<NonNull<[u8]>, AllocError>,
    ) -> KernelResult<Self> {
        let layout = Self::layout(size, alignment)?;
        let ptr = if size > 0 {
            allocate(allocator, layout)?.cast()
        } else {
            NonNull::<Nothing>::dangling().cast()
        };
        Ok(Self { ptr, layout, allocator: allocator.clone() })
    }

    /// Makes the block at least `size` bytes, of which the first are the old ones.
    pub fn grow(&mut self, size: usize) -> KernelResult<()> {
        if size <= self.size() {
            return Ok(());
        }
        if self.size() == 0 {
            *self = Self::new(size, &self.allocator)?;
            return Ok(());
        }
        let layout = Self::layout(size, ALIGNMENT)?;
        // SAFETY: the block came from this allocator with this layout, and the new one is
        // larger.
        self.ptr = unsafe { self.allocator.grow(self.ptr, self.layout, layout) }?.cast();
        self.layout = layout;
        Ok(())
    }

    /// Gives back all but the first `size` bytes.
    pub fn shrink(&mut self, size: usize) -> KernelResult<()> {
        if size == 0 {
            self.free();
        } else if size < self.size() {
            let layout = Self::layout(size, self.layout.align())?;
            // SAFETY: the block came from this allocator with this layout, and the new one is
            // smaller.
            self.ptr = unsafe { self.allocator.shrink(self.ptr, self.layout, layout) }?.cast();
            self.layout = layout;
        }
        Ok(())
    }

    fn layout(size: usize, alignment: usize) -> KernelResult<Layout> {
        Layout::from_size_align(size, alignment)
            .map_err(|_| KernelError::invalid(format!("a block of {size} bytes")))
    }

    /// Frees the memory.
    pub fn free(&mut self) {
        if self.size() > 0 {
            // SAFETY: the block came from this allocator with this layout.
            unsafe { self.allocator.deallocate(self.ptr, self.layout) }
            self.ptr = NonNull::<Nothing>::dangling().cast();
            self.layout = Layout::new::<Nothing>();
        }
    }

    #[inline(always)]
    pub fn ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    pub fn size(&self) -> usize {
        self.layout.size()
    }
}

impl Drop for Block {
    fn drop(&mut self) {
        self.free();
    }
}

/// Rows that a kernel names by number: row `n` lies `n` strides after the first. They move
/// when the array grows.
pub struct RowArray {
    block: Block,
    stride: usize,
    rows: usize,
    /// See [`RowArray::grow_little`].
    is_frugal: bool,
}

impl Renew for RowArray {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        if excess.takes(self.block.size()) {
            self.block.free();
        }
    }
}

impl RowArray {
    /// An array of rows of `stride` bytes.
    pub fn new(stride: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            block: Block::empty(allocator),
            stride,
            rows: 0,
            is_frugal: false,
        })
    }

    /// Has the array make little room ahead: its owner makes it with [`RowArray::reserve`]
    /// where it may.
    pub fn grow_little(&mut self) {
        self.is_frugal = true;
    }

    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    #[inline(always)]
    pub fn stride(&self) -> usize {
        self.stride
    }

    /// The address of row `number`, which is one of the array's when `number` is below
    /// [`RowArray::len`].
    #[inline(always)]
    pub fn row(&self, number: usize) -> u64 {
        self.block.ptr() as u64 + (number * self.stride) as u64
    }

    /// Writes the address of the row that each of `numbers` names.
    pub fn address_all(&self, tier: Tier, numbers: &[u32], addresses: &mut [u64]) {
        address_rows(tier, self.row(0), self.stride, numbers, addresses);
    }

    /// The rows that the array has memory for.
    pub fn capacity(&self) -> usize {
        self.block.size() / self.stride.max(1)
    }

    /// Whether this array's allocator charges the same accounts as `allocator`.
    pub fn shares_accounts(&self, allocator: &QdbAllocator) -> bool {
        self.block.allocator.shares_accounts(allocator)
    }

    /// Adds `rows` rows, which the caller writes before it reads them. The array makes room for
    /// as many more as it has then, or for a sixteenth where that would leave less than as much
    /// again of the memory of the query.
    pub fn extend(&mut self, rows: usize) -> KernelResult<()> {
        let new_rows = self
            .rows
            .checked_add(rows)
            .ok_or_else(|| KernelError::invalid("row array length overflow"))?;
        let size = new_rows
            .checked_mul(self.stride)
            .ok_or_else(|| KernelError::invalid("row array size overflow"))?;
        if size > self.block.size() {
            let block = &mut self.block;
            let room = size.checked_next_power_of_two().map(|n| n.max(MIN_ARRAY));
            let is_frugal = self.is_frugal
                || room.is_none_or(|r| !block.allocator.has_room(r.saturating_mul(2)));
            if is_frugal || room.is_none_or(|r| block.grow(r).is_err()) {
                let padded = size.saturating_add(size / 16);
                block.grow(padded).or_else(|_| block.grow(size))?;
            }
        }
        self.rows = new_rows;
        Ok(())
    }

    /// Makes room for `rows` rows, those it has included.
    pub fn reserve(&mut self, rows: usize) -> KernelResult<()> {
        let size = rows
            .checked_mul(self.stride)
            .ok_or_else(|| KernelError::invalid("row array reserve size overflow"))?;
        self.block.grow(size)
    }

    /// Gives back the memory that no row has taken. Moves the rows.
    pub fn trim(&mut self) -> KernelResult<()> {
        self.block.shrink(self.rows * self.stride)
    }

    /// Drops the rows whose flag in `is_kept` is not set, and moves the others together, in
    /// order.
    pub fn retain(&mut self, is_kept: &[bool]) {
        let mut kept = 0;
        for (number, _) in is_kept
            .iter()
            .enumerate()
            .take(self.rows)
            .filter(|(_, &is_kept)| is_kept)
        {
            if kept < number {
                // SAFETY: both are rows of the array, and different ones.
                unsafe {
                    ptr::copy_nonoverlapping(
                        self.row(number) as *const u8,
                        self.row(kept) as *mut u8,
                        self.stride,
                    )
                };
            }
            kept += 1;
        }
        self.rows = kept;
    }

    /// Copies row `from` into row `to`.
    #[inline(always)]
    pub fn copy_row(&mut self, from: usize, to: usize) {
        assert!(from < self.rows && to < self.rows);
        if from == to || self.stride == 0 {
            return;
        }
        // SAFETY: both rows lie within `self.rows` and are distinct (`from != to`).
        unsafe {
            ptr::copy_nonoverlapping(
                self.row(from) as *const u8,
                self.row(to) as *mut u8,
                self.stride,
            );
        }
    }

    /// Copies the contiguous rows in `from` to start at `to` (ranges may overlap).
    #[inline(always)]
    pub fn copy_range(&mut self, from: std::ops::Range<usize>, to: usize) {
        assert!(from.start <= from.end && from.end <= self.rows);
        let count = from.end - from.start;
        assert!(to <= self.rows && count <= self.rows - to);
        if count == 0 || from.start == to || self.stride == 0 {
            return;
        }
        // SAFETY: both `[from.start..from.end]` and `[to..to + count]` lie within `self.rows`.
        unsafe {
            ptr::copy(
                self.row(from.start) as *const u8,
                self.row(to) as *mut u8,
                count * self.stride,
            );
        }
    }

    /// Drops the rows from the number `rows` on.
    pub fn truncate(&mut self, rows: usize) {
        self.rows = self.rows.min(rows);
    }

    /// Drops the first `rows` rows, at most all, and moves the others to the front.
    pub fn drop_first(&mut self, rows: usize) {
        let rows = rows.min(self.rows);
        if rows == 0 {
            return;
        }
        self.rows -= rows;
        if self.rows > 0 && self.stride > 0 {
            let (from, to) = (self.row(rows), self.row(0));
            // SAFETY: both ranges lie in the array.
            unsafe { ptr::copy(from as *const u8, to as *mut u8, self.rows * self.stride) };
        }
    }

    /// Drops all rows and keeps the memory.
    pub fn clear(&mut self) {
        self.truncate(0);
    }
}

/// Writes the address of the row that each of `numbers` names, among rows of `stride` bytes from
/// the address `start` on.
pub fn address_rows(tier: Tier, start: u64, stride: usize, numbers: &[u32], addresses: &mut [u64]) {
    let stride = stride as u32;
    dispatch(tier, AddressAll { start, stride, numbers, addresses });
}

/// See [`address_rows`].
struct AddressAll<'a> {
    start: u64,
    stride: u32,
    numbers: &'a [u32],
    addresses: &'a mut [u64],
}

impl SimdTask for AddressAll<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { start, stride, numbers, addresses } = self;
        for (address, &number) in addresses.iter_mut().zip(numbers) {
            // a product of two 32-bit numbers, which every SIMD tier has
            *address = start + number as u64 * stride as u64;
        }
    }
}

/// Rows that a kernel names by number, as those of a [`RowArray`], but of any number: they
/// lie in chunks of the same number of rows, of which only the first grows. The address of
/// a row holds until the list grows or drops rows.
pub struct RowList {
    chunks: AcVec<RowArray>,
    stride: usize,
    /// The rows of a chunk are two to the power of this.
    shift: u32,
    /// The list makes room for at most one of so many parts of the free memory before its rows
    /// are there.
    rooms: usize,
}

impl RowList {
    /// A list of rows of `stride` bytes, which makes room for at most one of `rooms` parts of the
    /// memory that the query has left before they are there.
    pub fn new(stride: usize, rooms: usize, allocator: &QdbAllocator) -> Self {
        Self {
            chunks: AcVec::new_in(allocator.clone()),
            stride,
            shift: Self::chunk_shift(stride),
            rooms,
        }
    }

    /// Drops all rows but not the memory of the first chunk.
    pub fn clear(&mut self) {
        self.chunks.truncate(1);
        if let Some(chunk) = self.chunks.first_mut() {
            chunk.clear();
        }
    }

    /// The most bytes that the list makes room for now before rows need them.
    pub fn ahead(&self) -> usize {
        self.chunks.allocator().free_share(self.rooms)
    }

    /// Drops all rows and their memory.
    pub fn free(&mut self) {
        self.chunks.clear();
    }

    /// The rows of `stride` bytes of a chunk, but for the last one, are two to the power of
    /// this.
    pub fn chunk_shift(stride: usize) -> u32 {
        (MAX_CHUNK / stride.max(1)).max(1).ilog2()
    }

    /// The address of the first row of each chunk.
    pub fn chunks(&self) -> impl Iterator<Item = u64> + '_ {
        self.chunks.iter().map(|chunk| chunk.row(0))
    }

    pub fn len(&self) -> usize {
        let last = self.chunks.len().saturating_sub(1);
        self.chunks
            .last()
            .map_or(0, |chunk| (last << self.shift) + chunk.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The address of row `number`, or 0 for one past the last chunk. In the last chunk it is
    /// that of a row of the list when `number` is below [`RowList::len`].
    #[inline(always)]
    pub fn row(&self, number: usize) -> u64 {
        let place = number & ((1 << self.shift) - 1);
        self.chunks
            .get(number >> self.shift)
            .map_or(0, |chunk| chunk.row(place))
    }

    /// Writes the address of the row that each of `numbers` names.
    pub fn address_all(&self, tier: Tier, numbers: &[u32], addresses: &mut [u64]) {
        if let [chunk] = &self.chunks[..] {
            return chunk.address_all(tier, numbers, addresses);
        }
        for (address, &number) in addresses.iter_mut().zip(numbers) {
            *address = self.row(number as usize);
        }
    }

    /// Adds `rows` rows, which the caller writes before it reads them, and their addresses to
    /// `addresses`. The list makes room for no others where the memory limit of the query does
    /// not allow that.
    pub fn extend(&mut self, rows: usize, addresses: &mut AcVec<u64>) -> KernelResult<()> {
        let chunk_rows = 1usize << self.shift;
        let start = addresses.len();
        let target_len = start
            .checked_add(rows)
            .ok_or_else(|| KernelError::invalid("row list length overflow"))?;
        let prev_chunks = self.chunks.len();
        let prev_last_len = self.chunks.last().map_or(0, RowArray::len);
        addresses.resize(target_len, 0)?;
        let result = (|| -> KernelResult<()> {
            let mut next = start;
            while next < target_len {
                if self
                    .chunks
                    .last()
                    .is_none_or(|chunk| chunk.len() == chunk_rows)
                {
                    let chunk = RowArray::new(self.stride, self.chunks.allocator())?;
                    self.chunks.push(chunk)?;
                }
                // the first chunk grows with its rows, as many lists have few
                let is_first = self.chunks.len() == 1;
                let Some(chunk) = self.chunks.last_mut() else {
                    break;
                };
                let from = chunk.len();
                let some = (target_len - next).min(chunk_rows - from);
                let needed = (from + some)
                    .checked_mul(self.stride)
                    .ok_or_else(|| KernelError::invalid("row list chunk size overflow"))?;
                if needed > chunk.block.size() {
                    let more = if is_first { from / 2 } else { chunk_rows };
                    let ahead = chunk.block.allocator.free_share(self.rooms) / self.stride.max(1);
                    let room = from + more.min(ahead).max(some);
                    chunk
                        .reserve(room.min(chunk_rows))
                        .or_else(|_| chunk.reserve(from + some))?;
                }
                chunk.extend(some)?;
                let first = chunk.row(from);
                let rows = addresses.iter_mut().skip(next).take(some);
                (0..).zip(rows).for_each(|(at, address)| {
                    *address = first + at * self.stride as u64;
                });
                next += some;
            }
            Ok(())
        })();
        if let Err(err) = result {
            addresses.truncate(start);
            self.chunks.truncate(prev_chunks);
            if let Some(last) = self.chunks.last_mut() {
                last.truncate(prev_last_len);
            }
            return Err(err);
        }
        Ok(())
    }

    /// Drops the rows whose number `is_kept` denies, and gives the others the numbers from 0
    /// on, in order.
    pub fn retain(&mut self, is_kept: impl Fn(usize) -> bool) {
        let mut kept = 0;
        for number in (0..self.len()).filter(|&number| is_kept(number)) {
            if kept < number {
                let (from, to) = (self.row(number), self.row(kept));
                // SAFETY: both are rows of the list, and different ones.
                unsafe { ptr::copy_nonoverlapping(from as *const u8, to as *mut u8, self.stride) };
            }
            kept += 1;
        }
        self.chunks.truncate(kept.div_ceil(1 << self.shift));
        let before = self.chunks.len().saturating_sub(1) << self.shift;
        if let Some(chunk) = self.chunks.last_mut() {
            chunk.truncate(kept - before);
        }
    }
}

struct Chunk {
    block: Block,
    /// The bytes that rows take, and those that they take at most.
    used: usize,
    room: usize,
}

/// Rows back to back, `rows` of them from `start` on.
#[derive(Copy, Clone, Debug)]
pub struct RowRun {
    pub start: *const u8,
    pub rows: usize,
}

// SAFETY: a run is an address and a count; reading through it is unsafe.
unsafe impl Send for RowRun {}
// SAFETY: as above.
unsafe impl Sync for RowRun {}

/// Rows that one driver collects, in the order it adds them. A row never moves:
/// the buffer grows by chunks.
pub struct RowBuffer {
    chunks: AcVec<Chunk>,
    next: *mut u8,
    end: *mut u8,
    /// The bytes of the chunks before the last.
    filled: usize,
    /// Optional fixed chunk size for subsequent chunks (`0` uses standard exponential growth).
    /// Used by Grouping when `bits >= 10` (Guard 2: fixed 8 KiB chunks instead of 16 KiB..1 MiB).
    fixed_chunk: u32,
}

// SAFETY: the pointers lead into the buffer's own chunks.
unsafe impl Send for RowBuffer {}
// SAFETY: a shared buffer tells its number of rows and no more.
unsafe impl Sync for RowBuffer {}

impl Renew for RowBuffer {
    fn renew(&mut self, excess: &mut Excess) {
        // account dropped tail chunks in excess before deciding whether to keep the first chunk
        for chunk in self.chunks.iter().skip(1) {
            excess.takes(chunk.block.size());
        }
        // the first chunk is the smallest one
        self.chunks.truncate(1);
        if excess.takes(self.chunks.first().map_or(0, |chunk| chunk.block.size())) {
            self.chunks.clear();
            renew_room(&mut self.chunks, excess);
        }
        (self.next, self.end, self.filled) = (ptr::null_mut(), ptr::null_mut(), 0);
        if let Some(Chunk { block, used, room }) = self.chunks.first_mut() {
            *used = 0;
            (self.next, self.end) = (block.ptr(), block.ptr().wrapping_add(*room));
        }
    }
}

impl RowBuffer {
    pub fn has_memory(&self) -> bool {
        !self.chunks.is_empty()
    }

    /// Bytes currently allocated by this buffer's chunks and chunk vector.
    pub fn allocated_bytes(&self) -> usize {
        self.chunks
            .iter()
            .map(|chunk| chunk.block.size())
            .sum::<usize>()
            + self.chunks.capacity() * size_of::<Chunk>()
    }

    pub fn new(allocator: &QdbAllocator) -> Self {
        Self::new_fixed_chunk(0, allocator)
    }

    /// Creates a row buffer whose chunks after the first (`MIN_CHUNK`) are capped at `fixed_chunk`
    /// bytes (when non-zero), instead of exponentially growing up to `MAX_CHUNK`.
    pub fn new_fixed_chunk(fixed_chunk: u32, allocator: &QdbAllocator) -> Self {
        Self {
            chunks: AcVec::new_in(allocator.clone()),
            next: ptr::null_mut(),
            end: ptr::null_mut(),
            filled: 0,
            fixed_chunk,
        }
    }

    #[inline(always)]
    pub fn fixed_chunk(&self) -> u32 {
        self.fixed_chunk
    }

    /// A buffer with room for `rows` rows of `stride` bytes, and no more.
    pub fn with_rows(stride: usize, rows: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut own = Self::new(allocator);
        if rows > 0 {
            if stride == 0 {
                return Err(KernelError::invalid("row buffer stride must not be zero"));
            }
            let size = rows
                .checked_mul(stride)
                .ok_or_else(|| KernelError::invalid("row buffer size overflow"))?;
            own.add_chunk(size, size)?;
        }
        Ok(own)
    }

    /// Hands over the rows, in order, as several buffers, each of which frees some of the memory.
    pub fn take_chunks(
        &mut self,
        mut add: impl FnMut(Self) -> KernelResult<()>,
    ) -> KernelResult<()> {
        self.close();
        let allocator = self.chunks.allocator().clone();
        let fixed_chunk = self.fixed_chunk;
        let mut own = std::mem::replace(self, Self::new_fixed_chunk(fixed_chunk, &allocator));
        for Chunk { block, used, .. } in own.chunks.iter_mut().filter(|chunk| chunk.used > 0) {
            let block = std::mem::replace(block, Block::empty(&allocator));
            let end = block.ptr().wrapping_add(*used);
            let mut chunks = AcVec::with_capacity_in(1, allocator.clone())?;
            chunks.push(Chunk { block, used: *used, room: *used })?;
            add(Self {
                chunks,
                next: end,
                end,
                filled: *used,
                fixed_chunk: 0,
            })?;
        }
        Ok(())
    }

    /// Room for one more row of `stride` bytes (`stride > 0`), skipping the per-row zero-stride
    /// check when the caller already validated `stride > 0`.
    #[inline(always)]
    pub fn add_nonzero(&mut self, stride: usize) -> KernelResult<*mut u8> {
        debug_assert!(stride > 0);
        if (self.end as usize).wrapping_sub(self.next as usize) < stride {
            self.grow(stride, 1)?;
        }
        let row = self.next;
        self.next = row.wrapping_add(stride);
        Ok(row)
    }

    /// Room for one more row of `stride` bytes, which the caller writes before the
    /// rows are read. `stride` is that of every row of the buffer.
    #[inline(always)]
    pub fn add(&mut self, stride: usize) -> KernelResult<*mut u8> {
        if stride == 0 {
            return Err(KernelError::invalid("row buffer stride must not be zero"));
        }
        self.add_nonzero(stride)
    }

    /// Room for a row for each of `rows`, as [`RowBuffer::add`] makes it, whose addresses it
    /// writes there.
    pub fn add_each(&mut self, stride: usize, mut rows: &mut [u64]) -> KernelResult<()> {
        if !rows.is_empty() && stride == 0 {
            return Err(KernelError::invalid("row buffer stride must not be zero"));
        }
        while !rows.is_empty() {
            if (self.end as usize).wrapping_sub(self.next as usize) < stride {
                self.grow(stride, rows.len())?;
            }
            let room = (self.end as usize - self.next as usize) / stride;
            let (here, later) = rows.split_at_mut(room.min(rows.len()));
            let mut next = self.next as u64;
            for row in here.iter_mut() {
                *row = next;
                next += stride as u64;
            }
            self.next = self.next.wrapping_add(here.len() * stride);
            rows = later;
        }
        Ok(())
    }

    /// Room for `rows` rows back to back, as [`RowBuffer::add`] makes it for one. A buffer
    /// that has no room for them takes as much memory as they need.
    pub fn add_run(&mut self, stride: usize, rows: usize) -> KernelResult<*mut u8> {
        let size = rows
            .checked_mul(stride)
            .ok_or_else(|| KernelError::invalid("row run size overflow"))?;
        if size > self.end as usize - self.next as usize {
            self.close();
            self.add_chunk(size, size)?;
        }
        let first = self.next;
        self.next = first.wrapping_add(size);
        Ok(first)
    }

    /// Reserves 64 contiguous bytes for a full SWWC cache-line flush.
    ///
    /// Allocates a fresh 64-byte-aligned chunk when fewer than 64 bytes remain in the current
    /// chunk. When earlier unaligned writes (`add_each` / `add_run`) leave `>= 64` bytes in the
    /// current chunk, reuses the remaining capacity instead of abandoning the chunk; callers
    /// emitting aligned non-temporal stores check `(ptr as usize) & 63 == 0` and fall back to a
    /// regular 64-byte copy for the unaligned tail.
    #[inline(always)]
    pub fn add_line_64(&mut self) -> KernelResult<*mut u8> {
        let rem = (self.end as usize).wrapping_sub(self.next as usize);
        if rem < ALIGNMENT {
            self.grow_line_64()?;
        }
        let line = self.next;
        self.next = line.wrapping_add(ALIGNMENT);
        Ok(line)
    }

    /// Adds a 64-byte-aligned chunk whose usable room is a non-zero multiple of 64 bytes.
    #[cold]
    #[inline(never)]
    fn grow_line_64(&mut self) -> KernelResult<()> {
        self.close();
        let size = self.next_chunk_size(ALIGNMENT, ALIGNMENT);
        let size = (size & !(ALIGNMENT - 1)).max(ALIGNMENT);
        match self.add_chunk(size, size) {
            Err(error) if error.is_out_of_memory() && size > ALIGNMENT => {
                let fallback = ((size / 4) & !(ALIGNMENT - 1)).clamp(ALIGNMENT, size - ALIGNMENT);
                self.add_chunk(fallback, fallback).or_else(|err| {
                    if err.is_out_of_memory() && fallback > ALIGNMENT {
                        self.add_chunk(ALIGNMENT, ALIGNMENT)
                    } else {
                        Err(err)
                    }
                })
            }
            result => result,
        }
    }

    /// Reserves `burst_bytes` contiguous bytes for a multi-line SWWC flush (`burst_bytes` is a
    /// non-zero multiple of `ALIGNMENT = 64`, e.g., 192 bytes for 24/48B strides or 320 bytes for
    /// 40B).
    ///
    /// Allocates a fresh 64-byte-aligned chunk whose usable size is a multiple of `burst_bytes`
    /// (respecting `fixed_chunk` and exponential chunk growth, with OOM halving fallback down to
    /// `burst_bytes`) when fewer than `burst_bytes` remain in the current chunk. Callers emitting
    /// aligned non-temporal stores check `(ptr as usize) & 63 == 0` when earlier unaligned writes
    /// preceded SWWC activation.
    #[inline(always)]
    pub fn add_burst(&mut self, burst_bytes: usize) -> KernelResult<*mut u8> {
        debug_assert!(burst_bytes >= ALIGNMENT && burst_bytes.is_multiple_of(ALIGNMENT));
        let rem = (self.end as usize).wrapping_sub(self.next as usize);
        if rem < burst_bytes {
            self.grow_burst(burst_bytes)?;
        }
        let dst = self.next;
        self.next = dst.wrapping_add(burst_bytes);
        Ok(dst)
    }

    /// Adds a 64-byte-aligned chunk whose usable room is a non-zero multiple of `burst_bytes`.
    #[cold]
    #[inline(never)]
    fn grow_burst(&mut self, burst_bytes: usize) -> KernelResult<()> {
        self.close();
        let raw = self.next_chunk_size(burst_bytes, burst_bytes);
        let size = (raw / burst_bytes).max(1) * burst_bytes;
        match self.add_chunk(size, size) {
            Err(error) if error.is_out_of_memory() && size > burst_bytes => {
                let fallback = ((size / 4) / burst_bytes).max(1) * burst_bytes;
                let fallback = fallback.min(size - burst_bytes);
                self.add_chunk(fallback, fallback).or_else(|err| {
                    if err.is_out_of_memory() && fallback > burst_bytes {
                        self.add_chunk(burst_bytes, burst_bytes)
                    } else {
                        Err(err)
                    }
                })
            }
            result => result,
        }
    }

    /// Computes the next chunk byte size for `min_size` bytes with `req` requested bytes.
    fn next_chunk_size(&self, req: usize, min_size: usize) -> usize {
        let query_limit = self.chunks.allocator().query_limit();
        if self.fixed_chunk > 0 {
            let fixed = self.fixed_chunk as usize;
            let target = if self.chunks.is_empty() {
                if query_limit.is_none() && fixed >= (16 << 10) {
                    (4 << 10).min(fixed)
                } else {
                    MIN_CHUNK
                }
            } else {
                match query_limit {
                    Some(limit) => (limit / 4096).clamp(MIN_CHUNK, fixed),
                    None => fixed,
                }
            };
            return target.max(min_size);
        }
        let (min_chunk, growth_shift, small_cap) = match query_limit {
            Some(limit) => (
                if self.chunks.is_empty() {
                    MIN_CHUNK
                } else {
                    (limit / 4096).clamp(MIN_CHUNK, LARGE_MIN_CHUNK)
                },
                if limit <= 8 << 20 { 2 } else { 1 },
                (limit / 16).min(1 << 15),
            ),
            None => (
                if self.chunks.is_empty() {
                    MIN_CHUNK
                } else {
                    LARGE_MIN_CHUNK
                },
                1,
                1 << 15,
            ),
        };
        // double small chunks up to small_cap (at most 32 KiB) to cut allocator churn, then grow
        // by 25% under tight memory limits (<= 8 MiB) or 50% otherwise
        let ahead = self
            .filled
            .min(small_cap)
            .max(self.filled >> growth_shift)
            .max(req);
        ahead.clamp(min_chunk, MAX_CHUNK).max(min_size)
    }

    /// Adds a chunk for `rows` rows, or for some of them.
    #[cold]
    #[inline(never)]
    fn grow(&mut self, stride: usize, rows: usize) -> KernelResult<()> {
        if stride == 0 {
            return Err(KernelError::invalid("row buffer stride must not be zero"));
        }
        let req = rows
            .checked_mul(stride)
            .ok_or_else(|| KernelError::invalid("row buffer size overflow"))?;
        self.close();
        let min_size = req.max(stride);
        let size = self.next_chunk_size(req, min_size);
        match self.add_chunk(size, size / stride * stride) {
            Err(error) if error.is_out_of_memory() && size > min_size => {
                let fallback = (size / 4).clamp(min_size, size - 1);
                self.add_chunk(fallback, fallback / stride * stride)
                    .or_else(|err| {
                        if err.is_out_of_memory() && fallback > min_size {
                            self.add_chunk(min_size, min_size / stride * stride)
                        } else {
                            Err(err)
                        }
                    })
            }
            result => result,
        }
    }

    /// Adds a chunk of `size` bytes, of which rows take at most `room`.
    fn add_chunk(&mut self, size: usize, room: usize) -> KernelResult<()> {
        let block = Block::new(size, self.chunks.allocator())?;
        let ptr = block.ptr();
        self.chunks.push(Chunk { block, used: 0, room })?;
        self.next = ptr;
        self.end = ptr.wrapping_add(room);
        Ok(())
    }

    /// Notes how much of the last chunk rows take.
    fn close(&mut self) {
        if let Some(chunk) = self.chunks.last_mut() {
            let used = self.next as usize - chunk.block.ptr() as usize;
            self.filled += used - chunk.used;
            chunk.used = used;
        }
    }

    /// The number of rows.
    pub fn count(&self, stride: usize) -> usize {
        if stride == 0 {
            return 0;
        }
        let last = self.chunks.last().map_or(0, |chunk| {
            self.next as usize - chunk.block.ptr() as usize - chunk.used
        });
        (self.filled + last) / stride
    }

    /// The number of allocated backing chunks (upper bound on runs emitted by [`Self::runs`]).
    #[inline(always)]
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// Adds the runs of the rows to `runs`, in order.
    pub fn runs(&mut self, stride: usize, runs: &mut AcVec<RowRun>) -> KernelResult<()> {
        if stride == 0 {
            return Err(KernelError::invalid("row buffer stride must not be zero"));
        }
        self.close();
        for chunk in self.chunks.iter() {
            if chunk.used > 0 {
                runs.push(RowRun {
                    start: chunk.block.ptr(),
                    rows: chunk.used / stride,
                })?;
            }
        }
        Ok(())
    }
}

/// Maximum row size copied with inline SIMD word moves instead of `ptr::copy_nonoverlapping`.
const INLINE_COPY_LIMIT: usize = 256;

#[inline(always)]
unsafe fn load_8(from: u64) -> u64 {
    // SAFETY: forwarded to the caller.
    unsafe { (from as *const u64).read_unaligned() }
}

#[inline(always)]
unsafe fn store_8(to: u64, value: u64) {
    // SAFETY: forwarded to the caller.
    unsafe { (to as *mut u64).write_unaligned(value) }
}

#[inline(always)]
unsafe fn load_16(from: u64) -> u8x16 {
    // SAFETY: forwarded to the caller.
    unsafe { (from as *const u8x16).read_unaligned() }
}

#[inline(always)]
unsafe fn store_16(to: u64, value: u8x16) {
    // SAFETY: forwarded to the caller.
    unsafe { (to as *mut u8x16).write_unaligned(value) }
}

#[inline(always)]
unsafe fn load_32(from: u64) -> u8x32 {
    // SAFETY: forwarded to the caller.
    unsafe { (from as *const u8x32).read_unaligned() }
}

#[inline(always)]
unsafe fn store_32(to: u64, value: u8x32) {
    // SAFETY: forwarded to the caller.
    unsafe { (to as *mut u8x32).write_unaligned(value) }
}

#[inline(always)]
unsafe fn copy_8(from: u64, to: u64) {
    // SAFETY: forwarded to the caller.
    unsafe { store_8(to, load_8(from)) }
}

#[inline(always)]
unsafe fn copy_16(from: u64, to: u64) {
    // SAFETY: forwarded to the caller.
    unsafe { store_16(to, load_16(from)) }
}

#[inline(always)]
unsafe fn copy_32(from: u64, to: u64) {
    // SAFETY: forwarded to the caller.
    unsafe { store_32(to, load_32(from)) }
}

/// Copies a compile-time multiple-of-8 size with non-overlapping 32-, 16-, and 8-byte moves.
///
/// # Safety
/// As for [`copy_row`].
#[inline(always)]
unsafe fn copy_fixed<const SIZE: usize>(from: u64, to: u64) {
    let mut off = 0usize;
    while off + 32 <= SIZE {
        // SAFETY: forwarded to the caller.
        unsafe { copy_32(from + off as u64, to + off as u64) };
        off += 32;
    }
    if SIZE - off >= 16 {
        // SAFETY: forwarded to the caller.
        unsafe { copy_16(from + off as u64, to + off as u64) };
        off += 16;
    }
    if SIZE - off >= 8 {
        // SAFETY: forwarded to the caller.
        unsafe { copy_8(from + off as u64, to + off as u64) };
    }
}

/// Copies `size` bytes (`32 <= size <= INLINE_COPY_LIMIT`) with 32-byte moves and a trailing
/// 32-byte move that overlaps only when `size` is not a multiple of 32.
///
/// # Safety
/// As for [`copy_row`], and `size >= 32`.
#[inline(always)]
unsafe fn copy_small_32(from: u64, to: u64, size: usize) {
    let limit = ((size - 1) & !31) as u64;
    let tail = (size - 32) as u64;
    let mut off = 0u64;
    while off < limit {
        // SAFETY: forwarded to the caller.
        unsafe { copy_32(from + off, to + off) };
        off += 32;
    }
    // SAFETY: forwarded to the caller.
    unsafe { copy_32(from + tail, to + tail) };
}

/// Copies a row of `size` bytes: inline SIMD word moves up to [`INLINE_COPY_LIMIT`] without a
/// `memcpy` call, which takes longer than the copy.
///
/// # Safety
/// Both rows are that long, and do not overlap.
#[inline(always)]
pub unsafe fn copy_row(from: u64, to: u64, size: usize) {
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match size {
            0 => {}
            1 => (to as *mut u8).write((from as *const u8).read()),
            2..=3 => {
                let tail = (size - 2) as u64;
                let a = (from as *const u16).read_unaligned();
                let b = ((from + tail) as *const u16).read_unaligned();
                (to as *mut u16).write_unaligned(a);
                ((to + tail) as *mut u16).write_unaligned(b);
            }
            4..=7 => {
                let tail = (size - 4) as u64;
                let a = (from as *const u32).read_unaligned();
                let b = ((from + tail) as *const u32).read_unaligned();
                (to as *mut u32).write_unaligned(a);
                ((to + tail) as *mut u32).write_unaligned(b);
            }
            8 => copy_8(from, to),
            9..=15 => {
                let tail = (size - 8) as u64;
                let a = load_8(from);
                let b = load_8(from + tail);
                store_8(to, a);
                store_8(to + tail, b);
            }
            16 => copy_16(from, to),
            17..=31 => {
                let tail = (size - 16) as u64;
                let a = load_16(from);
                let b = load_16(from + tail);
                store_16(to, a);
                store_16(to + tail, b);
            }
            32 => copy_32(from, to),
            33..=INLINE_COPY_LIMIT => copy_small_32(from, to, size),
            _ => ptr::copy_nonoverlapping(from as *const u8, to as *mut u8, size),
        }
    }
}

/// Dispatched batch row copy for `32..=INLINE_COPY_LIMIT` so AVX2/AVX-512 tiers use 32-byte
/// vector moves without calling libc `memcpy`/`memmove`.
struct CopyRowsTask<I> {
    rows: I,
    size: usize,
}

impl<I: Iterator<Item = (u64, u64)>> SimdTask for CopyRowsTask<I> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        #[inline(always)]
        unsafe fn each<const SIZE: usize>(rows: impl Iterator<Item = (u64, u64)>) {
            for (from, to) in rows {
                // SAFETY: forwarded from `copy_rows`.
                unsafe { copy_fixed::<SIZE>(from, to) };
            }
        }
        let Self { rows, size } = self;
        // SAFETY: forwarded from `copy_rows`, in every arm.
        unsafe {
            match size {
                32 => each::<32>(rows),
                40 => each::<40>(rows),
                48 => each::<48>(rows),
                56 => each::<56>(rows),
                64 => each::<64>(rows),
                72 => each::<72>(rows),
                80 => each::<80>(rows),
                88 => each::<88>(rows),
                96 => each::<96>(rows),
                104 => each::<104>(rows),
                112 => each::<112>(rows),
                120 => each::<120>(rows),
                128 => each::<128>(rows),
                _ => {
                    for (from, to) in rows {
                        copy_small_32(from, to, size);
                    }
                }
            }
        }
    }
}

/// Copies `targets.len()` contiguous rows of `stride` bytes starting at `start` to `targets[i]`,
/// dispatching through `tier` so AVX2/AVX-512/NEON vector moves run with zero per-row stride
/// branch.
///
/// # Safety
/// `start` has `targets.len()` readable rows of `stride` bytes, each `targets[i]` has `stride`
/// writable bytes disjoint from `start..start + targets.len() * stride` and from each other.
pub unsafe fn copy_stride_to_targets(tier: Tier, start: u64, stride: usize, targets: &[u64]) {
    struct Task<'a> {
        start: u64,
        stride: usize,
        targets: &'a [u64],
    }

    impl SimdTask for Task<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _simd: S) {
            #[inline(always)]
            unsafe fn each<const SIZE: usize>(mut from: u64, targets: &[u64]) {
                for &to in targets {
                    // SAFETY: forwarded from `copy_stride_to_targets`.
                    unsafe { copy_fixed::<SIZE>(from, to) };
                    from += SIZE as u64;
                }
            }
            let Self { start, stride, targets } = self;
            // SAFETY: forwarded from `copy_stride_to_targets`, in every arm.
            unsafe {
                match stride {
                    0 => {}
                    8 => each::<8>(start, targets),
                    16 => each::<16>(start, targets),
                    24 => each::<24>(start, targets),
                    32 => each::<32>(start, targets),
                    40 => each::<40>(start, targets),
                    48 => each::<48>(start, targets),
                    56 => each::<56>(start, targets),
                    64 => each::<64>(start, targets),
                    72 => each::<72>(start, targets),
                    80 => each::<80>(start, targets),
                    88 => each::<88>(start, targets),
                    96 => each::<96>(start, targets),
                    104 => each::<104>(start, targets),
                    112 => each::<112>(start, targets),
                    120 => each::<120>(start, targets),
                    128 => each::<128>(start, targets),
                    _ => {
                        let mut from = start;
                        for &to in targets {
                            copy_row(from, to, stride);
                            from += stride as u64;
                        }
                    }
                }
            }
        }
    }

    if !targets.is_empty() && stride > 0 {
        dispatch(tier, Task { start, stride, targets });
    }
}

/// Copies rows of `size` bytes, each from the first address of a pair to the second one. Chooses
/// the move width once per batch, where [`copy_row`] checks for each row.
///
/// # Safety
/// As for [`copy_row`].
#[inline(always)]
pub unsafe fn copy_rows(rows: impl Iterator<Item = (u64, u64)>, size: usize) {
    /// # Safety
    /// As for [`copy_row`].
    #[inline(always)]
    unsafe fn each<const SIZE: usize>(rows: impl Iterator<Item = (u64, u64)>) {
        for (from, to) in rows {
            // SAFETY: forwarded to the caller.
            unsafe { copy_fixed::<SIZE>(from, to) };
        }
    }
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match size {
            0 => {}
            8 => each::<8>(rows),
            16 => each::<16>(rows),
            24 => each::<24>(rows),
            32..=INLINE_COPY_LIMIT => dispatch(Tier::detect(), CopyRowsTask { rows, size }),
            _ => rows.for_each(|(from, to)| copy_row(from, to, size)),
        }
    }
}

/// Loads `N32 * 32 + HAS16 * 16 + HAS8 * 8` bytes from `from` once into registers and writes
/// them to every target address.
///
/// # Safety
/// As for [`fill_rows`].
#[inline(always)]
unsafe fn fill_fixed<const N32: usize, const HAS16: bool, const HAS8: bool>(
    from: u64,
    mut targets: impl Iterator<Item = u64>,
) {
    let Some(mut to) = targets.next() else {
        return;
    };
    // SAFETY: forwarded to the caller; `targets` is non-empty.
    unsafe {
        let mut v32 = [u8x32::splat(0); N32];
        for (i, slot) in v32.iter_mut().enumerate() {
            *slot = load_32(from + (i * 32) as u64);
        }
        let off16 = (N32 * 32) as u64;
        let v16 = if HAS16 {
            load_16(from + off16)
        } else {
            u8x16::splat(0)
        };
        let off8 = off16 + if HAS16 { 16 } else { 0 };
        let v8 = if HAS8 { load_8(from + off8) } else { 0 };
        loop {
            for (i, &chunk) in v32.iter().enumerate() {
                store_32(to + (i * 32) as u64, chunk);
            }
            if HAS16 {
                store_16(to + off16, v16);
            }
            if HAS8 {
                store_8(to + off8, v8);
            }
            let Some(next) = targets.next() else {
                break;
            };
            to = next;
        }
    }
}

/// Dispatched batch broadcast of a single `size`-byte template row (`32..=128` multiples of 8)
/// from registers to every address in `targets`.
struct FillRowsTask<I> {
    from: u64,
    targets: I,
    size: usize,
}

impl<I: Iterator<Item = u64>> SimdTask for FillRowsTask<I> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { from, targets, size } = self;
        // SAFETY: forwarded from `fill_rows`, in every arm.
        unsafe {
            match size {
                32 => fill_fixed::<1, false, false>(from, targets),
                40 => fill_fixed::<1, false, true>(from, targets),
                48 => fill_fixed::<1, true, false>(from, targets),
                56 => fill_fixed::<1, true, true>(from, targets),
                64 => fill_fixed::<2, false, false>(from, targets),
                72 => fill_fixed::<2, false, true>(from, targets),
                80 => fill_fixed::<2, true, false>(from, targets),
                88 => fill_fixed::<2, true, true>(from, targets),
                96 => fill_fixed::<3, false, false>(from, targets),
                104 => fill_fixed::<3, false, true>(from, targets),
                112 => fill_fixed::<3, true, false>(from, targets),
                120 => fill_fixed::<3, true, true>(from, targets),
                128 => fill_fixed::<4, false, false>(from, targets),
                _ => {
                    for to in targets {
                        copy_small_32(from, to, size);
                    }
                }
            }
        }
    }
}

/// Copies the `size`-byte row at `from` to every address in `targets`, keeping the template in
/// registers across the batch for multiples of 8 up to 128 bytes.
///
/// # Safety
/// Every target and `from` are `size` bytes long and do not overlap.
#[inline(always)]
pub unsafe fn fill_rows(from: u64, targets: impl Iterator<Item = u64>, size: usize) {
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match size {
            0 => {}
            8 => fill_fixed::<0, false, true>(from, targets),
            16 => fill_fixed::<0, true, false>(from, targets),
            24 => fill_fixed::<0, true, true>(from, targets),
            32..=INLINE_COPY_LIMIT => {
                dispatch(Tier::detect(), FillRowsTask { from, targets, size });
            }
            _ => copy_rows(targets.map(|to| (from, to)), size),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn copies_rows_of_any_size() {
        let mut sizes: Vec<usize> = (0..=33).collect();
        sizes.extend([
            37, 40, 48, 56, 63, 64, 65, 72, 80, 88, 96, 104, 112, 120, 128, 129, 192, 255, 256,
            257, 300, 1024,
        ]);
        for &size in &sizes {
            for align_offset in [0usize, 1, 3, 7] {
                let stride = size + 17;
                for row_count in [0usize, 1, 3, 37] {
                    let from_len = align_offset + row_count.max(1) * stride;
                    let from: Vec<u8> = (0..from_len)
                        .map(|i| ((i.wrapping_mul(131) ^ size.wrapping_mul(17)) as u8) | 1)
                        .collect();
                    let mut to = vec![0xA5u8; align_offset + row_count * stride + 16];
                    let src_base = from.as_ptr() as u64 + align_offset as u64;
                    let dst_base = to.as_mut_ptr() as u64 + align_offset as u64;

                    // Test copy_rows with reversed destination order.
                    let pairs = (0..row_count).map(|row| {
                        let dst_row = row_count - 1 - row;
                        (
                            src_base + (row * stride) as u64,
                            dst_base + (dst_row * stride) as u64,
                        )
                    });
                    // SAFETY: disjoint buffers with at least `size` bytes per row.
                    unsafe { copy_rows(pairs, size) };
                    assert!(to[..align_offset].iter().all(|&b| b == 0xA5));
                    for row in 0..row_count {
                        let src_slice = &from[align_offset + row * stride..][..size];
                        let dst_row = row_count - 1 - row;
                        let dst_off = align_offset + dst_row * stride;
                        assert_eq!(
                            &to[dst_off..dst_off + size],
                            src_slice,
                            "copy_rows mismatch size={size} align={align_offset} rows={row_count} row={row}"
                        );
                        assert!(
                            to[dst_off + size..dst_off + stride]
                                .iter()
                                .all(|&b| b == 0xA5),
                            "copy_rows overwrote guard bytes size={size}"
                        );
                    }

                    // Test copy_row directly.
                    to.fill(0x5Au8);
                    for row in 0..row_count {
                        let dst_row = row_count - 1 - row;
                        // SAFETY: disjoint buffers with at least `size` bytes per row.
                        unsafe {
                            copy_row(
                                src_base + (row * stride) as u64,
                                dst_base + (dst_row * stride) as u64,
                                size,
                            );
                        }
                    }
                    for row in 0..row_count {
                        let src_slice = &from[align_offset + row * stride..][..size];
                        let dst_row = row_count - 1 - row;
                        let dst_off = align_offset + dst_row * stride;
                        assert_eq!(
                            &to[dst_off..dst_off + size],
                            src_slice,
                            "copy_row mismatch size={size} align={align_offset} rows={row_count} row={row}"
                        );
                        assert!(
                            to[dst_off + size..dst_off + stride]
                                .iter()
                                .all(|&b| b == 0x5A),
                            "copy_row overwrote guard bytes size={size}"
                        );
                    }

                    // Test fill_rows broadcasting a single template row to every destination.
                    to.fill(0x3Cu8);
                    let targets = (0..row_count)
                        .map(|row| dst_base + ((row_count - 1 - row) * stride) as u64);
                    // SAFETY: `src_base` has `size` bytes and does not overlap `to`.
                    unsafe { fill_rows(src_base, targets, size) };
                    let template = &from[align_offset..align_offset + size];
                    for row in 0..row_count {
                        let dst_off = align_offset + row * stride;
                        assert_eq!(
                            &to[dst_off..dst_off + size],
                            template,
                            "fill_rows mismatch size={size} align={align_offset} rows={row_count} row={row}"
                        );
                        assert!(
                            to[dst_off + size..dst_off + stride]
                                .iter()
                                .all(|&b| b == 0x3C),
                            "fill_rows overwrote guard bytes size={size}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn rows_lie_in_the_order_they_were_added() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let tas = TestAllocatorState::new();
        for stride in [8, 24, 56] {
            let mut buffer = RowBuffer::new(&tas.allocator());
            let mut rows = 0u64;
            while rows < 100_000 {
                let batch = match rng.random_range(0..4) {
                    0 => vec![buffer.add(stride).unwrap() as u64],
                    1 => {
                        let len = rng.random_range(0..3_000);
                        let first = buffer.add_run(stride, len).unwrap() as u64;
                        (first..).step_by(stride).take(len).collect()
                    }
                    _ => {
                        let mut batch = vec![0; rng.random_range(0..3_000)];
                        buffer.add_each(stride, &mut batch).unwrap();
                        batch
                    }
                };
                for row in batch {
                    // SAFETY: the buffer made room for a row of this many bytes.
                    unsafe {
                        (row as *mut u8).write_bytes(1, stride);
                        *(row as *mut u64) = rows;
                    }
                    rows += 1;
                }
            }
            assert_eq!(buffer.count(stride) as u64, rows);
            let mut runs = AcVec::new_in(tas.allocator());
            buffer.runs(stride, &mut runs).unwrap();
            assert!(runs.len() > 1);
            let mut next = 0;
            for run in runs.iter() {
                for at in 0..run.rows {
                    // SAFETY: the run has that many rows.
                    let row = unsafe { *(run.start.add(at * stride) as *const u64) };
                    assert_eq!(row, next);
                    next += 1;
                }
            }
            assert_eq!(next, rows);
        }
    }

    #[test]
    fn rows_that_come_together_lie_together() {
        let tas = TestAllocatorState::new();
        let mut buffer = RowBuffer::new(&tas.allocator());
        let mut rows = vec![0; 2_000];
        buffer.add_each(40, &mut rows).unwrap();
        let expected: Vec<_> = (rows[0]..).step_by(40).take(rows.len()).collect();
        assert_eq!(rows, expected);
        // the rows, and the list of the chunks
        assert_eq!((tas.malloc_count(), buffer.count(40)), (2, 2_000));
    }

    #[test]
    fn an_empty_block_takes_no_memory() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        for make in [Block::new, Block::zeroed] {
            let mut block = make(0, &allocator).unwrap();
            assert_eq!((block.size(), block.ptr() as usize % ALIGNMENT), (0, 0));
            assert_eq!((tas.malloc_count(), tas.free_count()), (0, 0));
            block.grow(0).unwrap();
            assert_eq!(tas.malloc_count(), 0);
        }
        let mut block = Block::new(0, &allocator).unwrap();
        block.grow(100).unwrap();
        assert_eq!((tas.malloc_count(), tas.rss_mem_used()), (1, 100));
        drop(block);
        assert_eq!((tas.free_count(), tas.rss_mem_used()), (1, 0));
    }

    #[test]
    fn an_array_holds_the_rows_that_a_list_does() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let tas = TestAllocatorState::new();
        let mut array = RowArray::new(8, &tas.allocator()).unwrap();
        let mut list: Vec<u64> = vec![];
        for _ in 0..500 {
            let some = rng.random_range(0..=list.len());
            match rng.random_range(0..12) {
                0 => {
                    array.drop_first(some);
                    list.drain(..some);
                }
                1 => {
                    array.truncate(some);
                    list.truncate(some);
                }
                2 => {
                    let is_kept: Vec<bool> = list.iter().map(|_| rng.random()).collect();
                    array.retain(&is_kept);
                    let mut flags = is_kept.into_iter();
                    list.retain(|_| flags.next().unwrap());
                }
                3 => array.reserve(some * 2).unwrap(),
                _ => {
                    for _ in 0..rng.random_range(0..200) {
                        array.extend(1).unwrap();
                        list.push(rng.random());
                        // SAFETY: the row is one of the array and has 8 bytes.
                        unsafe {
                            (array.row(list.len() - 1) as *mut u64).write(list[list.len() - 1])
                        };
                    }
                }
            }
            assert_eq!(array.len(), list.len());
            for (number, &row) in list.iter().enumerate() {
                // SAFETY: as above.
                assert_eq!(unsafe { *(array.row(number) as *const u64) }, row);
            }
        }
        array.clear();
        assert!(array.is_empty());
    }

    #[test]
    fn a_list_holds_its_rows_at_the_numbers_it_gave_them() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        for stride in [8, 40, 9_000, (1 << 20) + 8] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(1 << 30);
            // room for no row ahead, for a few, or for a chunk
            let rooms = [1 << 30, (1 << 28) / stride, 1][rng.random_range(0..3)];
            let mut rows = RowList::new(stride, rooms, &tas.allocator());
            let chunk = 1 << (MAX_CHUNK / stride).max(1).ilog2();
            let mut addresses = AcVec::new_in(tas.allocator());
            let mut list: Vec<u64> = vec![];
            for step in 0..60 {
                if step % 7 == 6 {
                    let is_kept: Vec<bool> = list.iter().map(|_| rng.random()).collect();
                    rows.retain(|number| is_kept[number]);
                    let mut flags = is_kept.into_iter();
                    list.retain(|_| flags.next().unwrap());
                } else {
                    let more =
                        [0, 1, chunk / 2 + 1, 2 * chunk][rng.random_range(0..4)].min(100_000);
                    addresses.clear();
                    rows.extend(more, &mut addresses).unwrap();
                    assert_eq!(addresses.len(), more);
                    for &address in addresses.iter() {
                        let value = rng.random();
                        // SAFETY: the address is that of a row of the list, of 8 bytes at least.
                        unsafe { (address as *mut u64).write(value) };
                        list.push(value);
                    }
                }
                assert_eq!((rows.len(), rows.is_empty()), (list.len(), list.is_empty()));
                for (number, &value) in list.iter().enumerate() {
                    // SAFETY: as above.
                    assert_eq!(unsafe { *(rows.row(number) as *const u64) }, value);
                }
                let numbers: Vec<u32> = (0..list.len() as u32).rev().collect();
                let mut places = vec![0; list.len()];
                rows.address_all(Tier::detect(), &numbers, &mut places);
                for (&number, &place) in numbers.iter().zip(&places) {
                    assert_eq!(place, rows.row(number as usize));
                }
                assert!(rows
                    .chunks
                    .iter()
                    .rev()
                    .skip(1)
                    .all(|full| full.len() == chunk));
            }
            assert_eq!(rows.row(usize::MAX), 0);
        }
    }

    #[test]
    fn a_list_grows_seldom_and_takes_no_more_ahead_than_it_may() {
        // a chunk and a half of rows of 24 bytes, which the last one has room for at once. With a
        // limit the list makes room for 20,000 bytes at first, and for less as it fills: for three
        // steps of 6,000 bytes 11 times, for two 50 times, and then for one 59 times.
        for (limit, most_calls, most_bytes) in [(0, 20, 1_600_000), (2_000_000, 125, 1_165_000)] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(limit);
            let (stride, count) = (24, 48_000);
            let mut rows = RowList::new(stride, 100, &tas.allocator());
            let mut addresses = AcVec::with_capacity_in(250, tas.allocator()).unwrap();
            for _ in (0..count).step_by(250) {
                addresses.clear();
                rows.extend(250, &mut addresses).unwrap();
            }
            assert_eq!(rows.len(), count);
            assert!(tas.realloc_count() < most_calls, "{}", tas.realloc_count());
            assert!(tas.rss_mem_used() < most_bytes, "{}", tas.rss_mem_used());
        }
    }

    #[test]
    fn a_list_holds_the_rows_that_fit_the_memory_limit() {
        let tas = TestAllocatorState::new();
        let (stride, step) = (24, 250);
        let mut rows = RowList::new(stride, 1, &tas.allocator());
        let mut addresses = AcVec::with_capacity_in(step, tas.allocator()).unwrap();
        // the first chunk wants half of its rows ahead
        tas.set_mem_rss_limit(100_000);
        while rows.extend(step, &mut addresses).is_ok() {
            addresses.clear();
        }
        let used = tas.rss_mem_used();
        assert!(used + step * stride > 100_000, "{used} for {}", rows.len());
    }

    #[test]
    fn add_run_checks_overflow_and_add_chunk_preserves_state_on_oom() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffer = RowBuffer::new(&allocator);
        let err = buffer.add_run(16, usize::MAX / 8).unwrap_err();
        assert_eq!(err.message(), "row run size overflow");
        assert_eq!(buffer.count(16), 0);

        let err = RowBuffer::with_rows(16, usize::MAX / 8, &allocator)
            .err()
            .unwrap();
        assert_eq!(err.message(), "row buffer size overflow");

        // Fill 4 chunks so `chunks` vector is at its exact capacity (4), then set an RSS limit
        // tight enough that `Block::new` fits (or fails) while growing `chunks` fails on OOM.
        let stride = 16usize;
        let run_rows = 64usize;
        let run_bytes = run_rows * stride;
        for i in 0..4u64 {
            let ptr = buffer.add_run(stride, run_rows).unwrap();
            // SAFETY: `ptr` has `run_rows * stride` bytes.
            unsafe { (ptr as *mut u64).write_unaligned(i + 1) };
        }
        assert_eq!(buffer.count(stride), 4 * run_rows);
        assert_eq!(buffer.chunks.len(), buffer.chunks.capacity());
        let used = tas.rss_mem_used();
        // Allow `Block::new(run_bytes)` to succeed, while `chunks.push` reallocation exceeds limit.
        tas.set_mem_rss_limit(used + run_bytes);
        let err = buffer.add_run(stride, run_rows).unwrap_err();
        assert!(err.is_out_of_memory(), "unexpected error: {err}");
        // Existing rows and buffer pointers must remain valid (no dangling `next`/`end`).
        assert_eq!(buffer.count(stride), 4 * run_rows);
        tas.set_mem_rss_limit(usize::MAX);
        let mut runs = AcVec::new_in(allocator.clone());
        buffer.runs(stride, &mut runs).unwrap();
        assert_eq!(runs.len(), 4);
        for (i, run) in runs.iter().enumerate() {
            assert_eq!(run.rows, run_rows);
            // SAFETY: `run.start` holds the previously written u64.
            assert_eq!(unsafe { *(run.start as *const u64) }, (i + 1) as u64);
        }
        drop(runs);
        drop(buffer);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn row_array_row_list_and_row_buffer_hardening() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        // 1. RowArray::drop_first clamps when rows > len, and extend/reserve reject overflow.
        let mut array = RowArray::new(8, &alloc).unwrap();
        array.extend(3).unwrap();
        array.drop_first(0);
        assert_eq!(array.len(), 3);
        array.drop_first(10);
        assert_eq!(array.len(), 0);
        assert!(array.extend(usize::MAX).is_err());
        assert!(array.extend(usize::MAX / 4).is_err());
        assert!(array.reserve(usize::MAX / 4).is_err());
        assert_eq!(array.len(), 0);
        drop(array);

        // 2. RowList::extend rolls back `addresses` and `chunks` atomically on OOM.
        let stride = 64usize;
        let mut list = RowList::new(stride, 4, &alloc);
        let mut addresses = AcVec::new_in(alloc.clone());
        list.extend(4, &mut addresses).unwrap();
        assert_eq!(list.len(), 4);
        assert_eq!(addresses.len(), 4);
        let used = tas.tracker_used();
        // Allow `addresses.resize` for 20_000 rows (~160 KiB) or fail inside chunk allocation.
        tas.set_tracker_limit(used + 200_000);
        let err = list.extend(20_000, &mut addresses).unwrap_err();
        assert!(err.is_out_of_memory(), "expected OOM, got {err}");
        assert_eq!(list.len(), 4);
        assert_eq!(addresses.len(), 4);
        tas.set_tracker_limit(0);
        drop((list, addresses));

        // 3. RowBuffer rejects stride == 0 without dividing by zero.
        let mut buffer = RowBuffer::new(&alloc);
        assert!(RowBuffer::with_rows(0, 4, &alloc).is_err());
        assert!(buffer.add(0).is_err());
        let mut out = [0u64; 2];
        assert!(buffer.add_each(0, &mut out).is_err());
        assert_eq!(buffer.count(0), 0);
        let mut runs = AcVec::new_in(alloc.clone());
        assert!(buffer.runs(0, &mut runs).is_err());
        drop((runs, buffer));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn add_nonzero_and_add_each_grow_when_remaining_bytes_below_stride() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut buffer = RowBuffer::new(&alloc);
        // Reserve one 64-byte line, leaving a multiple-of-64 chunk; consume until < 24 bytes remain
        // using a 40-byte stride, then call `add_nonzero(24)` and `add_each(24, ...)`.
        let _ = buffer.add_line_64().unwrap();
        let rem = (buffer.end as usize).wrapping_sub(buffer.next as usize);
        if rem >= 40 {
            let consume = rem - 16;
            let _ = buffer.add_run(1, consume).unwrap();
        }
        // Fewer than 24 bytes remain in the active chunk, yet `next != end`.
        assert!((buffer.end as usize).wrapping_sub(buffer.next as usize) < 24);
        assert_ne!(buffer.next, buffer.end);

        let ptr = buffer.add_nonzero(24).unwrap();
        assert!(!ptr.is_null());
        assert!(buffer.next <= buffer.end);

        // Repeat the < stride tail condition for `add_each`.
        let rem = (buffer.end as usize).wrapping_sub(buffer.next as usize);
        if rem >= 24 {
            let _ = buffer.add_run(1, rem - 8).unwrap();
        }
        assert!((buffer.end as usize).wrapping_sub(buffer.next as usize) < 24);
        assert_ne!(buffer.next, buffer.end);
        let mut addrs = [0u64; 4];
        buffer.add_each(24, &mut addrs).unwrap();
        assert!(addrs.iter().all(|&a| a != 0));
        assert!(buffer.next <= buffer.end);

        drop((buffer, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
