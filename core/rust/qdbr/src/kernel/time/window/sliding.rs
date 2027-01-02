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

//! Incremental sliding-window execution for high-ROI growing aggregates in `WINDOW JOIN`:
//!
//! 1. `COUNT(DISTINCT col)` across all growing types (`SHORT`, `INT`, `SYMBOL`, `IPV4`, `LONG`,
//!    `DATE`, `TIMESTAMP`, `UUID`, `LONG256`, `VARCHAR`, `STRING`), using a linear-probing
//!    backward-shift reference-counted hash map -> `O(N + M)` amortized.
//! 2. `PERCENTILE_CONT`, `PERCENTILE_DISC`, and `MEDIAN` (`DOUBLE` and scalar `LONG`, scalar and
//!    array outputs), using [`OsBTree`] + [`RadixKey`] -> `O((N + M) log W)` amortized, with a
//!    zero-allocation stack `select_nth_unstable` fast path for tiny windows (`<= 16` rows).
//! 3. `APPROX_PERCENTILE` and `APPROX_MEDIAN` (`LONG` and `DOUBLE`, scalar and array outputs),
//!    using [`OsBTree`] over exact HdrHistogram slots -> `O((N + M) log W)` amortized, with
//!    bit-exact fallback to `agg::histogram::ApproxPercentile` for out-of-range / special inputs.
//!
//! To prevent cross-key thrashing on multi-key interleaved left batches (and unsorted left
//! timestamps), `SlidingState` visits rows of the current batch in `(window.start, window.end)`
//! order. Single-growing-call queries also carry sliding state across batches on the same
//! `Positions`.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::create::Function;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::histogram::Scale;
use crate::kernel::agg::percentile::{interpolate, Percentile, Percentiles};
use crate::kernel::agg::text::Units;
use crate::kernel::agg::types::{Ipv4, Long256, Nullable, Uuid};
use crate::kernel::agg::{State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::array::{self, to_int};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::ops::text::utf::{compare_utf16, equal_bytes};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, KEY_MASK, LEN_MASK};
use crate::kernel::hash::{hash_array, hash_var};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::time::positions::{Arrays, Positions};
use crate::kernel::time::window::driver::Rest;
use crate::kernel::time::window::os_btree::OsBTree;
use crate::kernel::time::window::prevailing::PrevailingRows;
use crate::kernel::time::window::totals::{
    copy_single_result, update_range, GROWING_HEAP_KEEP, GROWING_ROW_BUDGET, GROWING_WORK_BUDGET,
};
use crate::kernel::time::window::Planned;
use crate::kernel::window::percentile::RadixKey;
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::cmp::Ordering;
use std::marker::PhantomData;
use std::ops::Range;

/// Maximum window length handled by the zero-heap stack `select_nth_unstable` fast path for
/// exact percentiles when the sliding tree is currently empty or would reset anyway.
const TINY_PERCENTILE_MAX: usize = 16;

/// Biased exponent of `FIRST_LOWEST = 2^800` (`1023 + 800 = 1823`). Positive doubles strictly
/// below this exponent and at least `2^(-1021 + half_bits)` have exact power-of-two scaling in
/// `DoubleHistogram` with `lowest = power_below(min_nonzero)`.
const DOUBLE_HIST_MAX_EXP: u32 = 1023 + 800;
/// Maximum exponent spread safety bound (`max_exp - min_exp <= DOUBLE_HIST_SAFE_SPREAD - half_bits`)
/// guaranteed never to trip `DoubleHistogram`'s 63-bit order limit.
const DOUBLE_HIST_SAFE_SPREAD: u32 = 58;

/// Physical key kind for sliding `COUNT(DISTINCT col)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum DistinctKind {
    Short,
    Int,
    Ipv4,
    Long,
    Uuid,
    Long256,
    Varchar,
    String,
}

/// Sliding-window plan attached to a growing [`Planned`] call when `pairs.is_none()`.
pub(crate) enum GrowingFast {
    CountDistinct {
        col: u32,
        kind: DistinctKind,
    },
    Percentile {
        col: u32,
        is_continuous: bool,
        is_long: bool,
        percentiles: Percentiles,
    },
    ApproxPercentile {
        col: u32,
        scale: Scale,
        is_double: bool,
        percentiles: Percentiles,
    },
    /// O(1) direct pick for `first`/`first_not_null`/`last`/`last_not_null` on `VARCHAR`/`STRING`/`BINARY`.
    FirstLastText {
        col: u32,
        ty: SqlType,
        is_last: bool,
        is_not_null: bool,
    },
    /// O(N) amortized monotonic-deque sliding `min`/`max` on `VARCHAR`/`STRING`.
    MinMaxText {
        col: u32,
        ty: SqlType,
        is_utf8: bool,
        is_max: bool,
    },
}

impl GrowingFast {
    /// Classifies a non-paired growing call for sliding-window execution, or returns `None` to
    /// use the generic row-by-row `Aggregate` path.
    pub(crate) fn new(
        function: Function,
        args: &[u32],
        types: &[SqlType],
        result: SqlType,
        params: &[i64],
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Self>> {
        let (&[col], &[ty]) = (args, types) else {
            return Ok(None);
        };
        match function {
            Function::CountDistinct if result == SqlType::LONG => {
                let kind = match ty.tag() {
                    tag::SHORT => DistinctKind::Short,
                    tag::INT | tag::SYMBOL => DistinctKind::Int,
                    tag::IPV4 => DistinctKind::Ipv4,
                    tag::LONG | tag::DATE | tag::TIMESTAMP => DistinctKind::Long,
                    tag::UUID => DistinctKind::Uuid,
                    tag::LONG256 => DistinctKind::Long256,
                    tag::VARCHAR => DistinctKind::Varchar,
                    tag::STRING => DistinctKind::String,
                    _ => return Ok(None),
                };
                Ok(Some(Self::CountDistinct { col, kind }))
            }
            Function::PercentileCont if ty.tag() == tag::DOUBLE => {
                let percentiles = Percentiles::new(params, result, allocator)?;
                if percentiles.has_failure() {
                    return Ok(None);
                }
                Ok(Some(Self::Percentile {
                    col,
                    is_continuous: true,
                    is_long: false,
                    percentiles,
                }))
            }
            Function::PercentileDisc => {
                let percentiles = Percentiles::new(params, result, allocator)?;
                if percentiles.has_failure() {
                    return Ok(None);
                }
                match ty.tag() {
                    tag::DOUBLE => Ok(Some(Self::Percentile {
                        col,
                        is_continuous: false,
                        is_long: false,
                        percentiles,
                    })),
                    tag::LONG if percentiles.list.is_none() => Ok(Some(Self::Percentile {
                        col,
                        is_continuous: false,
                        is_long: true,
                        percentiles,
                    })),
                    _ => Ok(None),
                }
            }
            Function::ApproxMedian | Function::ApproxPercentile => {
                let precision = params.first().copied().unwrap_or_default();
                if !(0..=5).contains(&precision) {
                    return Ok(None);
                }
                let percentiles =
                    Percentiles::new(params.get(1..).unwrap_or_default(), result, allocator)?;
                if percentiles.has_failure() {
                    // Keep exact error precedence between negative-value Query errors and
                    // invalid-percentile CellErrors by delegating to the standard path.
                    return Ok(None);
                }
                let is_double = match ty.tag() {
                    tag::DOUBLE => true,
                    tag::LONG => false,
                    _ => return Ok(None),
                };
                Ok(Some(Self::ApproxPercentile {
                    col,
                    scale: Scale::new(precision as u32),
                    is_double,
                    percentiles,
                }))
            }
            Function::First | Function::FirstNotNull | Function::Last | Function::LastNotNull
                if result == ty && matches!(ty.tag(), tag::VARCHAR | tag::STRING | tag::BINARY) =>
            {
                Ok(Some(Self::FirstLastText {
                    col,
                    ty,
                    is_last: matches!(function, Function::Last | Function::LastNotNull),
                    is_not_null: matches!(function, Function::FirstNotNull | Function::LastNotNull),
                }))
            }
            Function::Min | Function::Max
                if result == ty && matches!(ty.tag(), tag::VARCHAR | tag::STRING) =>
            {
                Ok(Some(Self::MinMaxText {
                    col,
                    ty,
                    is_utf8: ty.tag() == tag::VARCHAR,
                    is_max: matches!(function, Function::Max),
                }))
            }
            _ => Ok(None),
        }
    }
}

/// Key stored inside a [`RefCountMap`].
trait MapKey: Copy + Default {
    fn hash_key(self) -> u64;
    fn eq_key(self, other: Self) -> bool;
}

#[inline(always)]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

impl MapKey for i16 {
    #[inline(always)]
    fn hash_key(self) -> u64 {
        (self as u16 as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32
    }

    #[inline(always)]
    fn eq_key(self, other: Self) -> bool {
        self == other
    }
}

impl MapKey for i32 {
    #[inline(always)]
    fn hash_key(self) -> u64 {
        mix64(self as u32 as u64)
    }

    #[inline(always)]
    fn eq_key(self, other: Self) -> bool {
        self == other
    }
}

impl MapKey for u32 {
    #[inline(always)]
    fn hash_key(self) -> u64 {
        mix64(self as u64)
    }

    #[inline(always)]
    fn eq_key(self, other: Self) -> bool {
        self == other
    }
}

impl MapKey for i64 {
    #[inline(always)]
    fn hash_key(self) -> u64 {
        mix64(self as u64)
    }

    #[inline(always)]
    fn eq_key(self, other: Self) -> bool {
        self == other
    }
}

#[derive(Copy, Clone, Default)]
struct UuidKey([u64; 2]);

impl MapKey for UuidKey {
    #[inline(always)]
    fn hash_key(self) -> u64 {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&self.0[0].to_le_bytes());
        bytes[8..].copy_from_slice(&self.0[1].to_le_bytes());
        hash_array(&bytes)
    }

    #[inline(always)]
    fn eq_key(self, other: Self) -> bool {
        self.0 == other.0
    }
}

#[derive(Copy, Clone, Default)]
struct Long256Key([u64; 4]);

impl MapKey for Long256Key {
    #[inline(always)]
    fn hash_key(self) -> u64 {
        let mut bytes = [0u8; 32];
        for (i, w) in self.0.iter().enumerate() {
            bytes[i * 8..(i + 1) * 8].copy_from_slice(&w.to_le_bytes());
        }
        hash_array(&bytes)
    }

    #[inline(always)]
    fn eq_key(self, other: Self) -> bool {
        self.0 == other.0
    }
}

/// Borrowed text key pointing into the immutable right-side `Positions` buffer (or a transient
/// prevailing row during a read-only probe). Empty string (`len == 0`) never dereferences
/// `address`.
struct TextKey<E: Encoding> {
    head: u64,
    address: u64,
    hash: u64,
    _enc: PhantomData<E>,
}

impl<E: Encoding> Clone for TextKey<E> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: Encoding> Copy for TextKey<E> {}

impl<E: Encoding> Default for TextKey<E> {
    fn default() -> Self {
        Self { head: 0, address: 0, hash: 0, _enc: PhantomData }
    }
}

impl<E: Encoding> TextKey<E> {
    /// Extracts a `TextKey` from a non-null `View`.
    ///
    /// # Safety
    /// `view` is non-null and points to readable text bytes in encoding `E` for the lifetime of
    /// this key.
    #[inline(always)]
    unsafe fn from_view(view: View) -> Self {
        // SAFETY: forwarded to caller.
        let bytes = E::bytes(unsafe { view.units::<E>() });
        Self {
            head: view.head() & KEY_MASK,
            address: view.address(),
            hash: hash_var(bytes),
            _enc: PhantomData,
        }
    }
}

impl<E: Encoding> MapKey for TextKey<E> {
    #[inline(always)]
    fn hash_key(self) -> u64 {
        self.hash
    }

    #[inline(always)]
    fn eq_key(self, other: Self) -> bool {
        if self.hash != other.hash || self.head != other.head {
            return false;
        }
        let len = (self.head & LEN_MASK) as usize;
        if len <= E::PREFIX_UNITS || self.address == other.address {
            return true;
        }
        let byte_len = len * size_of::<E::Unit>();
        // SAFETY: both keys hold live addresses from the current `Positions` (or transient probe).
        let (a, b) = unsafe {
            (
                std::slice::from_raw_parts(self.address as *const u8, byte_len),
                std::slice::from_raw_parts(other.address as *const u8, byte_len),
            )
        };
        equal_bytes(a, b)
    }
}

#[derive(Copy, Clone, Default)]
struct MapSlot<K> {
    key: K,
    /// `0` marks an empty slot; `>= 1` holds the multiplicity of `key` in the current window.
    count: u32,
}

/// Linear-probing reference-counted hash map with backward-shift deletion.
///
/// Backward-shift deletion keeps probe lengths optimal across millions of sliding add/remove
/// transitions without ever accumulating tombstones.
struct RefCountMap<K: MapKey> {
    slots: AcVec<MapSlot<K>>,
    occupied: usize,
}

impl<K: MapKey> Renew for RefCountMap<K> {
    fn renew(&mut self, excess: &mut Excess) {
        self.occupied = 0;
        self.slots.renew(excess);
    }
}

impl<K: MapKey> RefCountMap<K> {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            slots: AcVec::new_in(allocator.clone()),
            occupied: 0,
        }
    }

    #[inline(always)]
    fn distinct_count(&self) -> usize {
        self.occupied
    }

    #[inline(always)]
    fn capacity_slots(&self) -> usize {
        self.slots.len()
    }

    fn allocated_bytes(&self) -> usize {
        self.slots
            .capacity()
            .saturating_mul(size_of::<MapSlot<K>>())
    }

    fn clear_for_next(&mut self, next_hint: usize) {
        if self.slots.len() > 256 && next_hint.saturating_mul(8) < self.slots.len() {
            let alloc = self.slots.allocator().clone();
            self.slots = AcVec::new_in(alloc);
            self.occupied = 0;
        } else if self.occupied > 0 {
            for slot in self.slots.iter_mut() {
                slot.count = 0;
            }
            self.occupied = 0;
        }
    }

    fn trim(&mut self, max_bytes: usize) {
        if self.allocated_bytes() > max_bytes {
            let alloc = self.slots.allocator().clone();
            self.slots = AcVec::new_in(alloc);
            self.occupied = 0;
        } else if self.occupied > 0 {
            for slot in self.slots.iter_mut() {
                slot.count = 0;
            }
            self.occupied = 0;
        }
    }

    #[inline(always)]
    fn insert(&mut self, key: K) -> KernelResult<()> {
        let cap = self.slots.len();
        if cap != 0 {
            let mask = cap - 1;
            let mut idx = (key.hash_key() as usize) & mask;
            loop {
                let slot = &mut self.slots[idx];
                if slot.count == 0 {
                    // New distinct key: grow before inserting if load factor would exceed 75%.
                    if (self.occupied + 1) * 4 > cap * 3 {
                        break;
                    }
                    *slot = MapSlot { key, count: 1 };
                    self.occupied += 1;
                    return Ok(());
                }
                if slot.key.eq_key(key) {
                    slot.count += 1;
                    return Ok(());
                }
                idx = (idx + 1) & mask;
            }
        }
        self.grow()?;
        let mask = self.slots.len() - 1;
        let mut idx = (key.hash_key() as usize) & mask;
        loop {
            let slot = &mut self.slots[idx];
            if slot.count == 0 {
                *slot = MapSlot { key, count: 1 };
                self.occupied += 1;
                return Ok(());
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline(always)]
    fn remove(&mut self, key: K) {
        if self.occupied == 0 {
            return;
        }
        let mask = self.slots.len() - 1;
        let mut idx = (key.hash_key() as usize) & mask;
        loop {
            let slot = &mut self.slots[idx];
            if slot.count == 0 {
                return;
            }
            if slot.key.eq_key(key) {
                slot.count -= 1;
                if slot.count > 0 {
                    return;
                }
                self.occupied -= 1;
                // Backward-shift deletion to preserve linear-probing invariant.
                let mut hole = idx;
                let mut next = (hole + 1) & mask;
                while self.slots[next].count != 0 {
                    let home = (self.slots[next].key.hash_key() as usize) & mask;
                    let dist_next = next.wrapping_sub(home) & mask;
                    let dist_hole = hole.wrapping_sub(home) & mask;
                    if dist_hole < dist_next {
                        self.slots[hole] = self.slots[next];
                        hole = next;
                    }
                    next = (next + 1) & mask;
                }
                self.slots[hole].count = 0;
                return;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline(always)]
    fn contains(&self, key: K) -> bool {
        if self.occupied == 0 {
            return false;
        }
        let mask = self.slots.len() - 1;
        let mut idx = (key.hash_key() as usize) & mask;
        loop {
            let slot = &self.slots[idx];
            if slot.count == 0 {
                return false;
            }
            if slot.key.eq_key(key) {
                return true;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[cold]
    fn grow(&mut self) -> KernelResult<()> {
        let new_cap = (self.slots.len() * 2).max(16);
        let alloc = self.slots.allocator().clone();
        let mut next = AcVec::with_capacity_in(new_cap, alloc)?;
        next.resize_with(new_cap, MapSlot::default)?;
        let mask = new_cap - 1;
        for &slot in self.slots.iter() {
            if slot.count != 0 {
                let mut idx = (slot.key.hash_key() as usize) & mask;
                while next[idx].count != 0 {
                    idx = (idx + 1) & mask;
                }
                next[idx] = slot;
            }
        }
        self.slots = next;
        Ok(())
    }
}

/// Ring-buffer entry for monotonic-deque sliding `min`/`max` over `VARCHAR`/`STRING`.
#[derive(Copy, Clone, Default)]
struct TextDequeEntry {
    pos: usize,
    view: View,
}

impl Claim for TextDequeEntry {}

/// Monotonic deque of `(position, View)` pairs backed by a power-of-two `AcVec` ring buffer.
struct TextDeque {
    buf: AcVec<TextDequeEntry>,
    head: usize,
    len: usize,
}

impl TextDeque {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            buf: AcVec::new_in(allocator.clone()),
            head: 0,
            len: 0,
        }
    }

    #[inline(always)]
    fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
    }

    #[inline(always)]
    fn front(&self) -> Option<TextDequeEntry> {
        (self.len > 0).then(|| self.buf[self.head])
    }

    #[inline(always)]
    fn back(&self) -> Option<TextDequeEntry> {
        (self.len > 0).then(|| {
            let mask = self.buf.len() - 1;
            self.buf[(self.head + self.len - 1) & mask]
        })
    }

    #[inline(always)]
    fn pop_front(&mut self) {
        let mask = self.buf.len() - 1;
        self.head = (self.head + 1) & mask;
        self.len -= 1;
    }

    #[inline(always)]
    fn pop_back(&mut self) {
        self.len -= 1;
    }

    #[inline(always)]
    fn pop_front_before(&mut self, min_pos: usize) {
        while self.front().is_some_and(|e| e.pos < min_pos) {
            self.pop_front();
        }
    }

    fn push_back(&mut self, entry: TextDequeEntry) -> KernelResult<()> {
        if self.len == self.buf.len() {
            let new_cap = (self.buf.len().saturating_mul(2)).max(32);
            let mut next = AcVec::new_in(self.buf.allocator().clone());
            next.resize(new_cap, TextDequeEntry::default())?;
            if self.len > 0 {
                let old_cap = self.buf.len();
                let first = (old_cap - self.head).min(self.len);
                next[..first].copy_from_slice(&self.buf[self.head..self.head + first]);
                if first < self.len {
                    next[first..self.len].copy_from_slice(&self.buf[..self.len - first]);
                }
            }
            self.buf = next;
            self.head = 0;
        }
        let mask = self.buf.len() - 1;
        let tail = (self.head + self.len) & mask;
        self.buf[tail] = entry;
        self.len += 1;
        Ok(())
    }

    fn allocated_bytes(&self) -> usize {
        self.buf.capacity() * size_of::<TextDequeEntry>()
    }

    fn trim(&mut self, max_bytes: usize) {
        self.clear();
        if self.allocated_bytes() > max_bytes {
            let alloc = self.buf.allocator().clone();
            self.buf = AcVec::new_in(alloc);
        }
    }

    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        self.buf.renew(excess);
    }
}

/// Returns true if `cand` replaces or dominates `existing` for `min` (`!is_max`) / `max` (`is_max`).
#[inline(always)]
unsafe fn text_dominates(cand: View, existing: View, is_utf8: bool, is_max: bool) -> bool {
    let ord = if is_utf8 {
        let (ra, rb) = (
            <Utf8 as Units>::rank(cand.prefix()),
            <Utf8 as Units>::rank(existing.prefix()),
        );
        if ra != rb {
            ra.cmp(&rb)
        } else {
            // SAFETY: both views are valid non-null UTF-8 views.
            unsafe { cand.units::<Utf8>().cmp(existing.units::<Utf8>()) }
        }
    } else {
        let (ra, rb) = (
            <Utf16 as Units>::rank(cand.prefix()),
            <Utf16 as Units>::rank(existing.prefix()),
        );
        if ra != rb {
            ra.cmp(&rb)
        } else {
            // SAFETY: both views are valid non-null UTF-16 views.
            unsafe { compare_utf16(cand.units::<Utf16>(), existing.units::<Utf16>()) }
        }
    };
    if is_max {
        ord != Ordering::Less
    } else {
        ord != Ordering::Greater
    }
}

/// Writes one variable-width `View` (`VARCHAR`/`STRING`/`BINARY`) into `out_vec[orig_row]`,
/// copying bytes into `out_vec`'s owned arena.
#[inline(always)]
unsafe fn write_text_view(
    ty: SqlType,
    view: View,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    let (dst_views, dst_arena) = out_vec.views(total_rows)?;
    let dst = dst_views
        .get_mut(orig_row)
        .ok_or_else(|| KernelError::invalid("sliding text row out of bounds"))?;
    // SAFETY: forwarded to the caller.
    *dst = unsafe { view.copy_to(ty, dst_arena) }?;
    Ok(())
}

/// Active type-specialized sliding data structure (at most one live per driver at a time).
enum ActiveEngine {
    None,
    DistinctShort(RefCountMap<i16>),
    DistinctInt(RefCountMap<i32>),
    DistinctIpv4(RefCountMap<u32>),
    DistinctLong(RefCountMap<i64>),
    DistinctUuid(RefCountMap<UuidKey>),
    DistinctLong256(RefCountMap<Long256Key>),
    DistinctVarchar(RefCountMap<TextKey<Utf8>>),
    DistinctString(RefCountMap<TextKey<Utf16>>),
    /// Exact percentile (`f64` or `i64`) via `RadixKey` stored in `OsBTree`.
    Percentile {
        tree: OsBTree,
    },
    /// Approximate percentile (`LONG` or `DOUBLE`) via `OsBTree` of histogram slots.
    Approx {
        tree: OsBTree,
        /// Count of exact `0.0` / `-0.0` values (`DOUBLE` mode only).
        zero_count: u64,
        /// Count of special values (`< 0.0`, subnormal, near-subnormal, `>= 2^800`) requiring
        /// exact `agg::histogram::ApproxPercentile` fallback (`DOUBLE` mode only).
        special_count: u64,
    },
}

/// Dispatches a uniform method call across all 8 `Distinct*` variants of [`ActiveEngine`].
macro_rules! for_distinct_map {
    ($engine:expr, |$map:ident| $body:expr, $other:expr) => {
        match $engine {
            ActiveEngine::DistinctShort($map) => $body,
            ActiveEngine::DistinctInt($map) => $body,
            ActiveEngine::DistinctIpv4($map) => $body,
            ActiveEngine::DistinctLong($map) => $body,
            ActiveEngine::DistinctUuid($map) => $body,
            ActiveEngine::DistinctLong256($map) => $body,
            ActiveEngine::DistinctVarchar($map) => $body,
            ActiveEngine::DistinctString($map) => $body,
            _ => $other,
        }
    };
}

impl ActiveEngine {
    fn clear_for_next(&mut self, next_hint: usize) {
        for_distinct_map!(
            self,
            |m| m.clear_for_next(next_hint),
            match self {
                Self::Percentile { tree } => tree.clear(),
                Self::Approx { tree, zero_count, special_count } => {
                    tree.clear();
                    *zero_count = 0;
                    *special_count = 0;
                }
                _ => {}
            }
        );
    }

    fn capacity_hint(&self) -> usize {
        for_distinct_map!(
            self,
            |m| m.capacity_slots(),
            match self {
                Self::Percentile { tree } | Self::Approx { tree, .. } =>
                    tree.allocated_bytes() / 16,
                _ => 0,
            }
        )
    }

    fn trim(&mut self, max_bytes: usize) {
        for_distinct_map!(
            self,
            |m| m.trim(max_bytes),
            match self {
                Self::Percentile { tree } => tree.trim(max_bytes),
                Self::Approx { tree, zero_count, special_count } => {
                    tree.trim(max_bytes);
                    *zero_count = 0;
                    *special_count = 0;
                }
                _ => {}
            }
        );
    }

    fn renew(&mut self, excess: &mut Excess) {
        for_distinct_map!(
            self,
            |m| m.renew(excess),
            match self {
                Self::Percentile { tree } => tree.renew(excess),
                Self::Approx { tree, zero_count, special_count } => {
                    tree.renew(excess);
                    *zero_count = 0;
                    *special_count = 0;
                }
                _ => {}
            }
        );
        *self = Self::None;
    }

    fn matches(&self, fast: &GrowingFast) -> bool {
        matches!(
            (self, fast),
            (
                Self::DistinctShort(_),
                GrowingFast::CountDistinct { kind: DistinctKind::Short, .. },
            ) | (
                Self::DistinctInt(_),
                GrowingFast::CountDistinct { kind: DistinctKind::Int, .. },
            ) | (
                Self::DistinctIpv4(_),
                GrowingFast::CountDistinct { kind: DistinctKind::Ipv4, .. },
            ) | (
                Self::DistinctLong(_),
                GrowingFast::CountDistinct { kind: DistinctKind::Long, .. },
            ) | (
                Self::DistinctUuid(_),
                GrowingFast::CountDistinct { kind: DistinctKind::Uuid, .. },
            ) | (
                Self::DistinctLong256(_),
                GrowingFast::CountDistinct { kind: DistinctKind::Long256, .. },
            ) | (
                Self::DistinctVarchar(_),
                GrowingFast::CountDistinct { kind: DistinctKind::Varchar, .. },
            ) | (
                Self::DistinctString(_),
                GrowingFast::CountDistinct { kind: DistinctKind::String, .. },
            ) | (Self::Percentile { .. }, GrowingFast::Percentile { .. })
                | (Self::Approx { .. }, GrowingFast::ApproxPercentile { .. })
        )
    }

    fn prepare_for(&mut self, fast: &GrowingFast, allocator: &QdbAllocator) {
        if self.matches(fast) {
            self.clear_for_next(0);
            return;
        }
        *self = match fast {
            GrowingFast::CountDistinct { kind: DistinctKind::Short, .. } => {
                Self::DistinctShort(RefCountMap::new(allocator))
            }
            GrowingFast::CountDistinct { kind: DistinctKind::Int, .. } => {
                Self::DistinctInt(RefCountMap::new(allocator))
            }
            GrowingFast::CountDistinct { kind: DistinctKind::Ipv4, .. } => {
                Self::DistinctIpv4(RefCountMap::new(allocator))
            }
            GrowingFast::CountDistinct { kind: DistinctKind::Long, .. } => {
                Self::DistinctLong(RefCountMap::new(allocator))
            }
            GrowingFast::CountDistinct { kind: DistinctKind::Uuid, .. } => {
                Self::DistinctUuid(RefCountMap::new(allocator))
            }
            GrowingFast::CountDistinct { kind: DistinctKind::Long256, .. } => {
                Self::DistinctLong256(RefCountMap::new(allocator))
            }
            GrowingFast::CountDistinct { kind: DistinctKind::Varchar, .. } => {
                Self::DistinctVarchar(RefCountMap::new(allocator))
            }
            GrowingFast::CountDistinct { kind: DistinctKind::String, .. } => {
                Self::DistinctString(RefCountMap::new(allocator))
            }
            GrowingFast::Percentile { .. } => Self::Percentile { tree: OsBTree::new(allocator) },
            GrowingFast::ApproxPercentile { .. } => Self::Approx {
                tree: OsBTree::new(allocator),
                zero_count: 0,
                special_count: 0,
            },
            GrowingFast::FirstLastText { .. } | GrowingFast::MinMaxText { .. } => Self::None,
        };
    }
}

/// Per-driver sliding-window execution state shared across growing calls in [`Totals`](super::totals::Totals).
pub(crate) struct SlidingState {
    allocator: QdbAllocator,
    engine: ActiveEngine,
    /// Currently loaded right-side position range inside `engine`.
    cur: Range<usize>,
    /// Call index and `Positions` generation ID currently cached in `engine` (0 = unmanaged).
    active_call: usize,
    active_positions_id: u64,
    /// Reusable monotonic deque for `min`/`max` over `VARCHAR`/`STRING`, kept separate from
    /// `engine` so mixed queries never drop and reallocate `RefCountMap`/`OsBTree` across calls.
    text_deque: TextDeque,
    /// Currently loaded right-side position range inside `text_deque`.
    text_cur: Range<usize>,
    /// Call index and `Positions` generation ID cached in `text_deque`.
    active_text_call: usize,
    active_text_positions_id: u64,
    /// Batch row visitation order (sorted by `(window.start, window.end)`).
    order: AcVec<u32>,
    /// Index into `order` for the current row being processed.
    order_pos: usize,
    /// Whether `cur` has already been reset/decided for `order[order_pos]`.
    is_row_transitioning: bool,
    /// Next right-side position inside `target` when paused mid-row in `ApproxPercentile<f64>` fallback.
    fallback_pos: usize,
    /// Whether `fallback_state` is initialized and mid-window for `order[order_pos]`.
    is_fallback_open: bool,
    /// Resumable scan cursor inside `target` for `first_not_null` / `last_not_null` text scans.
    text_scan_pos: Option<usize>,
    /// Bitset of left rows (`0..BATCH_ROWS`) that have a prevailing row in `PrevailingRows`.
    prev_bits: [u64; BATCH_ROWS / 64],
}

impl Renew for SlidingState {
    fn renew(&mut self, excess: &mut Excess) {
        self.engine.renew(excess);
        self.cur = 0..0;
        self.active_call = usize::MAX;
        self.active_positions_id = 0;
        self.text_deque.renew(excess);
        self.text_cur = 0..0;
        self.active_text_call = usize::MAX;
        self.active_text_positions_id = 0;
        self.order_pos = 0;
        self.is_row_transitioning = false;
        self.fallback_pos = 0;
        self.is_fallback_open = false;
        self.text_scan_pos = None;
        self.prev_bits = [0; BATCH_ROWS / 64];
        renew_all(&mut [&mut self.order], excess);
    }
}

impl SlidingState {
    pub(crate) fn new(allocator: &QdbAllocator) -> Self {
        const { assert!(BATCH_ROWS.is_multiple_of(64)) };
        Self {
            allocator: allocator.clone(),
            engine: ActiveEngine::None,
            cur: 0..0,
            active_call: usize::MAX,
            active_positions_id: 0,
            text_deque: TextDeque::new(allocator),
            text_cur: 0..0,
            active_text_call: usize::MAX,
            active_text_positions_id: 0,
            order: AcVec::new_in(allocator.clone()),
            order_pos: 0,
            is_row_transitioning: false,
            fallback_pos: 0,
            is_fallback_open: false,
            text_scan_pos: None,
            prev_bits: [0; BATCH_ROWS / 64],
        }
    }

    fn trim_keep_budget(&self) -> usize {
        self.allocator
            .query_limit()
            .map_or(GROWING_HEAP_KEEP, |limit| GROWING_HEAP_KEEP.min(limit / 8))
    }

    /// Drops cached contents and releases large buffers (called on errors or batch boundaries
    /// when carry-over is not applicable).
    pub(crate) fn release(&mut self) {
        self.engine = ActiveEngine::None;
        self.cur = 0..0;
        self.active_call = usize::MAX;
        self.active_positions_id = 0;
        self.text_deque = TextDeque::new(&self.allocator);
        self.text_cur = 0..0;
        self.active_text_call = usize::MAX;
        self.active_text_positions_id = 0;
        self.order_pos = 0;
        self.is_row_transitioning = false;
        self.fallback_pos = 0;
        self.is_fallback_open = false;
        self.text_scan_pos = None;
    }

    /// Drops contents and trims backing memory to the keep budget when not carrying over.
    pub(crate) fn trim(&mut self) {
        let keep = self.trim_keep_budget();
        self.engine.trim(keep);
        self.cur = 0..0;
        self.active_call = usize::MAX;
        self.active_positions_id = 0;
        self.text_deque.trim(keep);
        self.text_cur = 0..0;
        self.active_text_call = usize::MAX;
        self.active_text_positions_id = 0;
        self.order_pos = 0;
        self.is_row_transitioning = false;
        self.fallback_pos = 0;
        self.is_fallback_open = false;
        self.text_scan_pos = None;
    }

    /// Invalidates cached sliding state whenever the underlying `Positions` instance changes
    /// (new slice or new `Side`).
    pub(crate) fn invalidate_if_positions_changed(&mut self, positions_id: u64) {
        if positions_id == 0 || positions_id != self.active_positions_id {
            let keep = self.trim_keep_budget();
            self.engine.trim(keep);
            self.cur = 0..0;
            self.active_call = usize::MAX;
            self.active_positions_id = 0;
        }
        if positions_id == 0 || positions_id != self.active_text_positions_id {
            let keep = self.trim_keep_budget();
            self.text_deque.trim(keep);
            self.text_cur = 0..0;
            self.active_text_call = usize::MAX;
            self.active_text_positions_id = 0;
        }
        self.order_pos = 0;
        self.is_row_transitioning = false;
        self.fallback_pos = 0;
        self.is_fallback_open = false;
        self.text_scan_pos = None;
    }

    /// Initializes batch ordering and prevailing lookup bitset for a newly opened sliding call.
    pub(crate) fn open_call(
        &mut self,
        call_idx: usize,
        fast: &GrowingFast,
        positions_id: u64,
        windows: &[Range<usize>],
        prevailing: Option<&PrevailingRows>,
        rows: usize,
    ) -> KernelResult<()> {
        if rows > BATCH_ROWS {
            return Err(KernelError::invalid(format!(
                "sliding batch has {rows} rows, at most {BATCH_ROWS}"
            )));
        }
        match fast {
            GrowingFast::FirstLastText { .. } => {
                // Stateless O(1) direct pick: preserve `self.engine` and `self.text_deque` intact.
            }
            GrowingFast::MinMaxText { .. } => {
                let can_carry = positions_id != 0
                    && self.active_text_positions_id == positions_id
                    && self.active_text_call == call_idx;
                if !can_carry {
                    self.text_deque.clear();
                    self.text_cur = 0..0;
                    self.active_text_call = call_idx;
                    self.active_text_positions_id = positions_id;
                }
            }
            _ => {
                let can_carry = positions_id != 0
                    && self.active_positions_id == positions_id
                    && self.active_call == call_idx
                    && self.engine.matches(fast);
                if !can_carry {
                    self.engine.prepare_for(fast, &self.allocator);
                    self.cur = 0..0;
                    self.active_call = call_idx;
                    self.active_positions_id = positions_id;
                }
            }
        }

        // Build O(1) prevailing row membership bitset.
        self.prev_bits = [0; BATCH_ROWS / 64];
        if let Some(prev) = prevailing {
            for &r in prev.rows() {
                let r = r as usize;
                if r < rows {
                    self.prev_bits[r >> 6] |= 1u64 << (r & 63);
                }
            }
        }

        // Build visitation permutation `0..rows`, sorted by `(window.start, window.end)` so
        // interleaved keys and out-of-order timestamps group into monotone sliding runs.
        self.order.clear();
        self.order.extend(0..rows as u32)?;
        if !matches!(fast, GrowingFast::FirstLastText { .. }) && !windows.is_empty() && rows > 1 {
            let is_already_sorted = (1..rows).all(|i| {
                let a = windows.get(i - 1).map_or((0, 0), |w| (w.start, w.end));
                let b = windows.get(i).map_or((0, 0), |w| (w.start, w.end));
                a <= b
            });
            if !is_already_sorted {
                self.order.sort_unstable_by_key(|&row| {
                    windows
                        .get(row as usize)
                        .map_or((0usize, 0usize), |w| (w.start, w.end))
                });
            }
        }
        self.order_pos = 0;
        self.is_row_transitioning = false;
        self.fallback_pos = 0;
        self.is_fallback_open = false;
        self.text_scan_pos = None;
        Ok(())
    }

    #[inline(always)]
    fn has_prev(&self, row: usize) -> bool {
        (self.prev_bits[row >> 6] & (1u64 << (row & 63))) != 0
    }

    /// Advances the currently open sliding call up to `GROWING_WORK_BUDGET` row ops or
    /// `GROWING_ROW_BUDGET` empty/fast rows, returning [`Rest::Some`] to yield for preemption or
    /// [`Rest::Nothing`] once all `rows` of the call are complete.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn advance(
        &mut self,
        call: &Planned,
        fast: &GrowingFast,
        right: &Positions,
        prevailing: Option<&PrevailingRows>,
        windows: &[Range<usize>],
        rows: usize,
        out_vec: &mut OwnedVector,
        out_errors: &mut CellErrors,
        // Fallback resources used only by `ApproxPercentile<f64>` on special/extreme rows.
        fallback_state: &mut AcVec<u64>,
        fallback_heap: &mut Heap,
        fallback_args: &mut [Vector],
        fallback_tokens: &mut AcVec<i64>,
        scratch_out: &mut OwnedVector,
        scratch_errors: &mut CellErrors,
        work_rows: &mut usize,
        empty_rows: &mut usize,
    ) -> KernelResult<Rest> {
        let result = self.advance_inner(
            call,
            fast,
            right,
            prevailing,
            windows,
            rows,
            out_vec,
            out_errors,
            fallback_state,
            fallback_heap,
            fallback_args,
            fallback_tokens,
            scratch_out,
            scratch_errors,
            work_rows,
            empty_rows,
        );
        if result.is_err() {
            self.release();
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn advance_inner(
        &mut self,
        call: &Planned,
        fast: &GrowingFast,
        right: &Positions,
        prevailing: Option<&PrevailingRows>,
        windows: &[Range<usize>],
        rows: usize,
        out_vec: &mut OwnedVector,
        out_errors: &mut CellErrors,
        fallback_state: &mut AcVec<u64>,
        fallback_heap: &mut Heap,
        fallback_args: &mut [Vector],
        fallback_tokens: &mut AcVec<i64>,
        scratch_out: &mut OwnedVector,
        scratch_errors: &mut CellErrors,
        work_rows: &mut usize,
        empty_rows: &mut usize,
    ) -> KernelResult<Rest> {
        while self.order_pos < rows {
            let orig_row = self.order[self.order_pos] as usize;
            let target = windows.get(orig_row).cloned().unwrap_or(0..0);
            let has_prev = self.has_prev(orig_row);

            // Resume an in-progress chunked exact `ApproxPercentile<f64>` fallback directly.
            if self.is_fallback_open {
                let done = self.step_approx_fallback(
                    call,
                    Some((right, target)),
                    prevailing.filter(|_| has_prev),
                    orig_row,
                    rows,
                    out_vec,
                    out_errors,
                    fallback_state,
                    fallback_heap,
                    fallback_args,
                    fallback_tokens,
                    scratch_out,
                    scratch_errors,
                    work_rows,
                )?;
                if !done {
                    return Ok(Rest::Some);
                }
                self.order_pos += 1;
                self.is_row_transitioning = false;
                *empty_rows += 1;
                if (*work_rows >= GROWING_WORK_BUDGET || *empty_rows >= GROWING_ROW_BUDGET)
                    && self.order_pos < rows
                {
                    return Ok(Rest::Some);
                }
                continue;
            }

            // O(1) direct pick for `first`/`first_not_null`/`last`/`last_not_null` on text/binary,
            // yielding cooperatively within `GROWING_WORK_BUDGET` on huge all-NULL windows.
            if let GrowingFast::FirstLastText { col, ty, is_last, is_not_null } = fast {
                let prev = prevailing.filter(|_| has_prev);
                let chosen = if !*is_last {
                    let mut pick: Option<View> = None;
                    if self.text_scan_pos.is_none() {
                        if let Some(p) = prev {
                            let ptr = p.column(*col as usize)?.values as *const View;
                            // SAFETY: `orig_row` is a valid prevailing row.
                            let v = unsafe { ptr.add(orig_row).read_unaligned() };
                            if !*is_not_null || !v.is_null() {
                                pick = Some(v);
                            }
                        }
                    }
                    if pick.is_none() && !target.is_empty() {
                        let ptr = right.column(*col as usize)?.values as *const View;
                        if !*is_not_null {
                            *work_rows += 1;
                            // SAFETY: `target.start` lies in `right`.
                            pick = Some(unsafe { ptr.add(target.start).read_unaligned() });
                        } else {
                            let mut pos = self.text_scan_pos.unwrap_or(target.start);
                            while pos < target.end {
                                *work_rows += 1;
                                // SAFETY: `pos` lies in `right`.
                                let v = unsafe { ptr.add(pos).read_unaligned() };
                                pos += 1;
                                if !v.is_null() {
                                    pick = Some(v);
                                    break;
                                }
                                if *work_rows >= GROWING_WORK_BUDGET && pos < target.end {
                                    self.text_scan_pos = Some(pos);
                                    return Ok(Rest::Some);
                                }
                            }
                        }
                    } else {
                        *work_rows += 1;
                    }
                    self.text_scan_pos = None;
                    pick.unwrap_or(View::NULL)
                } else {
                    let mut pick: Option<View> = None;
                    if !target.is_empty() {
                        let ptr = right.column(*col as usize)?.values as *const View;
                        if !*is_not_null {
                            *work_rows += 1;
                            // SAFETY: `target.end - 1` lies in `right`.
                            pick = Some(unsafe { ptr.add(target.end - 1).read_unaligned() });
                        } else {
                            let mut pos = self.text_scan_pos.unwrap_or(target.end);
                            while pos > target.start {
                                pos -= 1;
                                *work_rows += 1;
                                // SAFETY: `pos` lies in `right`.
                                let v = unsafe { ptr.add(pos).read_unaligned() };
                                if !v.is_null() {
                                    pick = Some(v);
                                    break;
                                }
                                if *work_rows >= GROWING_WORK_BUDGET && pos > target.start {
                                    self.text_scan_pos = Some(pos);
                                    return Ok(Rest::Some);
                                }
                            }
                        }
                    } else {
                        *work_rows += 1;
                    }
                    self.text_scan_pos = None;
                    if pick.is_none() {
                        if let Some(p) = prev {
                            let ptr = p.column(*col as usize)?.values as *const View;
                            // SAFETY: `orig_row` is a valid prevailing row.
                            let v = unsafe { ptr.add(orig_row).read_unaligned() };
                            if !*is_not_null || !v.is_null() {
                                pick = Some(v);
                            }
                        }
                    }
                    pick.unwrap_or(View::NULL)
                };
                // SAFETY: `chosen` points into live `right` or `prevailing` buffers (or is NULL).
                unsafe { write_text_view(*ty, chosen, orig_row, rows, out_vec) }?;
                *empty_rows += 1;
                self.order_pos += 1;
                self.is_row_transitioning = false;
                if (*work_rows >= GROWING_WORK_BUDGET || *empty_rows >= GROWING_ROW_BUDGET)
                    && self.order_pos < rows
                {
                    return Ok(Rest::Some);
                }
                continue;
            }

            // Empty right window: emit directly without disturbing `self.cur`!
            if target.is_empty() {
                self.emit_empty(
                    call,
                    fast,
                    prevailing.filter(|_| has_prev),
                    orig_row,
                    rows,
                    out_vec,
                    out_errors,
                    fallback_state,
                    fallback_heap,
                    fallback_args,
                    fallback_tokens,
                    scratch_out,
                    scratch_errors,
                    work_rows,
                )?;
                *empty_rows += 1;
                self.order_pos += 1;
                self.is_row_transitioning = false;
                if (*work_rows >= GROWING_WORK_BUDGET || *empty_rows >= GROWING_ROW_BUDGET)
                    && self.order_pos < rows
                {
                    return Ok(Rest::Some);
                }
                continue;
            }

            // Tiny-window zero-heap fast path for exact percentiles when the tree is currently
            // empty or disjoint from `target`.
            if let GrowingFast::Percentile { col, is_continuous, is_long, percentiles } = fast {
                if !self.is_row_transitioning
                    && target.len() <= TINY_PERCENTILE_MAX
                    && (self.cur.is_empty()
                        || target.start >= self.cur.end
                        || target.end <= self.cur.start)
                {
                    emit_tiny_percentile(
                        *col,
                        *is_continuous,
                        *is_long,
                        percentiles,
                        right,
                        target.clone(),
                        prevailing.filter(|_| has_prev),
                        orig_row,
                        rows,
                        out_vec,
                    )?;
                    *work_rows += target.len();
                    *empty_rows += 1;
                    self.order_pos += 1;
                    if (*work_rows >= GROWING_WORK_BUDGET || *empty_rows >= GROWING_ROW_BUDGET)
                        && self.order_pos < rows
                    {
                        return Ok(Rest::Some);
                    }
                    continue;
                }
            }

            // Decide slide vs reset once per target window.
            if !self.is_row_transitioning {
                self.prepare_transition(fast, right, &target)?;
                self.is_row_transitioning = true;
            }

            // Advance `self.cur` toward `target` up to the remaining cooperative budget.
            let done = self.step_transition(call, fast, right, &target, work_rows)?;
            if !done {
                return Ok(Rest::Some);
            }

            // `self.cur == target`: emit result for `orig_row` without mutating `self.engine`.
            // Returns `false` if a chunked exact `ApproxPercentile<f64>` fallback yielded.
            if !self.emit_current(
                call,
                fast,
                right,
                target,
                prevailing.filter(|_| has_prev),
                orig_row,
                rows,
                out_vec,
                out_errors,
                fallback_state,
                fallback_heap,
                fallback_args,
                fallback_tokens,
                scratch_out,
                scratch_errors,
                work_rows,
            )? {
                return Ok(Rest::Some);
            }

            self.order_pos += 1;
            self.is_row_transitioning = false;
            *empty_rows += 1;

            if (*work_rows >= GROWING_WORK_BUDGET || *empty_rows >= GROWING_ROW_BUDGET)
                && self.order_pos < rows
            {
                return Ok(Rest::Some);
            }
        }
        Ok(Rest::Nothing)
    }

    /// Chooses between incremental sliding and reset before transitioning `self.cur` to `target`.
    fn prepare_transition(
        &mut self,
        fast: &GrowingFast,
        right: &Positions,
        target: &Range<usize>,
    ) -> KernelResult<()> {
        // Monotonic deque (`MinMaxText`) uses its own `text_deque`/`text_cur` and supports
        // forward-only sliding (`start` and `end` non-decreasing).
        if matches!(fast, GrowingFast::MinMaxText { .. }) {
            if self.text_cur.is_empty() {
                self.text_cur = target.start..target.start;
                return Ok(());
            }
            if target.start >= self.text_cur.start
                && target.end >= self.text_cur.end
                && target.start < self.text_cur.end
            {
                return Ok(());
            }
            self.text_deque.clear();
            self.text_cur = target.start..target.start;
            return Ok(());
        }
        if self.cur.is_empty() {
            self.cur = target.start..target.start;
            return Ok(());
        }
        let overlaps = target.start < self.cur.end && target.end > self.cur.start;
        if overlaps {
            let slide_ops =
                self.cur.start.abs_diff(target.start) + self.cur.end.abs_diff(target.end);
            let clear_cost = self.cur.len().min(self.engine.capacity_hint().max(16));
            if slide_ops < clear_cost + target.len() {
                return Ok(());
            }
        }
        // Reset is cheaper (or disjoint): remove individually if tiny inside a large map, else clear.
        if self.cur.len() <= 64 && self.cur.len().saturating_mul(8) < self.engine.capacity_hint() {
            let cur = self.cur.clone();
            remove_range(&mut self.engine, fast, right, cur)?;
        } else {
            self.engine.clear_for_next(target.len());
        }
        self.cur = target.start..target.start;
        Ok(())
    }

    /// Performs up to `budget` add/remove ops moving `self.cur` toward `target`. Returns `true`
    /// once `self.cur == *target`.
    fn step_transition(
        &mut self,
        call: &Planned,
        fast: &GrowingFast,
        right: &Positions,
        target: &Range<usize>,
        work_rows: &mut usize,
    ) -> KernelResult<bool> {
        if let GrowingFast::MinMaxText { col, is_utf8, is_max, .. } = fast {
            while self.text_cur != *target {
                if self.text_cur.is_empty() {
                    self.text_cur = target.start..target.start;
                }
                let budget = GROWING_WORK_BUDGET.saturating_sub(*work_rows).max(1);
                if self.text_cur.start < target.start {
                    let stop = target.start.min(self.text_cur.end);
                    let end = (self.text_cur.start + budget).min(stop);
                    let len = end - self.text_cur.start;
                    self.text_deque.pop_front_before(end);
                    self.text_cur.start = end;
                    *work_rows += len;
                } else if self.text_cur.end < target.end {
                    let end = (self.text_cur.end + budget).min(target.end);
                    let len = end - self.text_cur.end;
                    let ptr = right.column(*col as usize)?.values as *const View;
                    for pos in self.text_cur.end..end {
                        // SAFETY: `pos` is a valid right position with live text bytes.
                        let view = unsafe { ptr.add(pos).read_unaligned() };
                        if view.is_null() {
                            continue;
                        }
                        while let Some(back) = self.text_deque.back() {
                            // SAFETY: both views are valid non-null views in the declared encoding.
                            if unsafe { text_dominates(view, back.view, *is_utf8, *is_max) } {
                                self.text_deque.pop_back();
                            } else {
                                break;
                            }
                        }
                        call.located(self.text_deque.push_back(TextDequeEntry { pos, view }))?;
                    }
                    self.text_cur.end = end;
                    *work_rows += len;
                } else {
                    self.text_deque.clear();
                    self.text_cur = target.start..target.start;
                }
                if self.text_cur != *target && *work_rows >= GROWING_WORK_BUDGET {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        while self.cur != *target {
            if self.cur.is_empty() {
                self.cur = target.start..target.start;
            }
            let budget = GROWING_WORK_BUDGET.saturating_sub(*work_rows).max(1);
            if self.cur.start < target.start {
                let stop = target.start.min(self.cur.end);
                let end = (self.cur.start + budget).min(stop);
                let len = end - self.cur.start;
                remove_range(&mut self.engine, fast, right, self.cur.start..end)?;
                self.cur.start = end;
                *work_rows += len;
            } else if self.cur.end > target.end {
                let stop = target.end.max(self.cur.start);
                let start = self.cur.end.saturating_sub(budget).max(stop);
                let len = self.cur.end - start;
                remove_range(&mut self.engine, fast, right, start..self.cur.end)?;
                self.cur.end = start;
                *work_rows += len;
            } else if self.cur.start > target.start {
                let start = self.cur.start.saturating_sub(budget).max(target.start);
                let len = self.cur.start - start;
                call.located(add_range(
                    &mut self.engine,
                    fast,
                    right,
                    start..self.cur.start,
                ))?;
                self.cur.start = start;
                *work_rows += len;
            } else if self.cur.end < target.end {
                let end = (self.cur.end + budget).min(target.end);
                let len = end - self.cur.end;
                call.located(add_range(&mut self.engine, fast, right, self.cur.end..end))?;
                self.cur.end = end;
                *work_rows += len;
            }
            if self.cur != *target && *work_rows >= GROWING_WORK_BUDGET {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Emits the result for a row with an empty right window (plus optional prevailing row).
    #[allow(clippy::too_many_arguments)]
    fn emit_empty(
        &mut self,
        call: &Planned,
        fast: &GrowingFast,
        prevailing: Option<&PrevailingRows>,
        orig_row: usize,
        total_rows: usize,
        out_vec: &mut OwnedVector,
        out_errors: &mut CellErrors,
        fallback_state: &mut AcVec<u64>,
        fallback_heap: &mut Heap,
        fallback_args: &mut [Vector],
        fallback_tokens: &mut AcVec<i64>,
        scratch_out: &mut OwnedVector,
        scratch_errors: &mut CellErrors,
        work_rows: &mut usize,
    ) -> KernelResult<()> {
        match fast {
            GrowingFast::CountDistinct { col, kind } => {
                let val = match prevailing {
                    Some(prev) => distinct_prev_present(*col, *kind, prev, orig_row)? as i64,
                    None => 0i64,
                };
                out_vec.dense::<i64>(total_rows)?[orig_row] = val;
                Ok(())
            }
            GrowingFast::Percentile { col, is_long, percentiles, .. } => {
                let extra = match prevailing {
                    Some(prev) => read_radix_key(*col, *is_long, prev, orig_row)?,
                    None => None,
                };
                write_percentile_single_or_empty(
                    *is_long,
                    percentiles,
                    extra,
                    orig_row,
                    total_rows,
                    out_vec,
                )
            }
            GrowingFast::ApproxPercentile { col, scale, is_double, percentiles } => {
                let Some(prev) = prevailing else {
                    return write_approx_empty(percentiles, orig_row, total_rows, out_vec);
                };
                if *is_double {
                    let v = read_f64(prev, *col, orig_row)?;
                    if !v.is_finite() {
                        return write_approx_empty(percentiles, orig_row, total_rows, out_vec);
                    }
                    if v == 0.0 {
                        return write_approx_zero(percentiles, orig_row, total_rows, out_vec);
                    }
                    if let Some(abs_slot) = classify_double_fast(*scale, v) {
                        let min_exp = (abs_slot >> scale.half_bits) as u32;
                        return write_approx_double_single(
                            *scale,
                            percentiles,
                            abs_slot,
                            min_exp,
                            orig_row,
                            total_rows,
                            out_vec,
                        );
                    }
                    // Special value (negative / subnormal / >= 2^800): exact single-row fallback.
                    let done = self.step_approx_fallback(
                        call,
                        None,
                        Some(prev),
                        orig_row,
                        total_rows,
                        out_vec,
                        out_errors,
                        fallback_state,
                        fallback_heap,
                        fallback_args,
                        fallback_tokens,
                        scratch_out,
                        scratch_errors,
                        work_rows,
                    )?;
                    debug_assert!(done);
                    Ok(())
                } else {
                    let v = read_i64(prev, *col, orig_row)?;
                    if v == i64::NULL {
                        return write_approx_empty(percentiles, orig_row, total_rows, out_vec);
                    }
                    if v < 0 {
                        return Err(KernelError::query(
                            "Histogram recorded value cannot be negative.",
                        )
                        .at(call.position));
                    }
                    let slot = scale.slot(v);
                    write_approx_long_single(
                        *scale,
                        percentiles,
                        slot,
                        orig_row,
                        total_rows,
                        out_vec,
                    )
                }
            }
            GrowingFast::FirstLastText { col, ty, .. }
            | GrowingFast::MinMaxText { col, ty, .. } => {
                let view = match prevailing {
                    Some(prev) => {
                        let ptr = prev.column(*col as usize)?.values as *const View;
                        // SAFETY: `orig_row` is a valid prevailing row.
                        unsafe { ptr.add(orig_row).read_unaligned() }
                    }
                    None => View::NULL,
                };
                // SAFETY: `view` is live in `prevailing` (or NULL).
                unsafe { write_text_view(*ty, view, orig_row, total_rows, out_vec) }
            }
        }
    }

    /// Emits the result for `orig_row` from `self.engine` (holding `target`) plus optional
    /// prevailing row without mutating `self.engine`. Returns `false` if a chunked exact
    /// `ApproxPercentile<f64>` fallback exhausted the cooperative budget and needs to resume.
    #[allow(clippy::too_many_arguments)]
    fn emit_current(
        &mut self,
        call: &Planned,
        fast: &GrowingFast,
        right: &Positions,
        target: Range<usize>,
        prevailing: Option<&PrevailingRows>,
        orig_row: usize,
        total_rows: usize,
        out_vec: &mut OwnedVector,
        out_errors: &mut CellErrors,
        fallback_state: &mut AcVec<u64>,
        fallback_heap: &mut Heap,
        fallback_args: &mut [Vector],
        fallback_tokens: &mut AcVec<i64>,
        scratch_out: &mut OwnedVector,
        scratch_errors: &mut CellErrors,
        work_rows: &mut usize,
    ) -> KernelResult<bool> {
        match fast {
            GrowingFast::CountDistinct { col, kind } => {
                let count = distinct_query(&self.engine, *col, *kind, prevailing, orig_row)?;
                out_vec.dense::<i64>(total_rows)?[orig_row] = count;
                Ok(true)
            }
            GrowingFast::Percentile { col, is_continuous, is_long, percentiles } => {
                let ActiveEngine::Percentile { tree } = &self.engine else {
                    return Err(KernelError::invalid("sliding percentile engine mismatch"));
                };
                let extra = match prevailing {
                    Some(prev) => read_radix_key(*col, *is_long, prev, orig_row)?,
                    None => None,
                };
                write_percentile_from_tree(
                    tree,
                    *is_continuous,
                    *is_long,
                    percentiles,
                    extra,
                    orig_row,
                    total_rows,
                    out_vec,
                )?;
                Ok(true)
            }
            GrowingFast::ApproxPercentile { col, scale, is_double, percentiles } => {
                let ActiveEngine::Approx { tree, zero_count, special_count } = &self.engine else {
                    return Err(KernelError::invalid("sliding approx engine mismatch"));
                };
                if *is_double {
                    let mut extra_zero = 0u64;
                    let mut extra_slot: Option<u64> = None;
                    let mut prev_is_special = false;
                    if let Some(prev) = prevailing {
                        let v = read_f64(prev, *col, orig_row)?;
                        if v.is_finite() {
                            if v == 0.0 {
                                extra_zero = 1;
                            } else if let Some(slot) = classify_double_fast(*scale, v) {
                                extra_slot = Some(slot);
                            } else {
                                prev_is_special = true;
                            }
                        }
                    }
                    if *special_count > 0 || prev_is_special {
                        return self.step_approx_fallback(
                            call,
                            Some((right, target)),
                            prevailing,
                            orig_row,
                            total_rows,
                            out_vec,
                            out_errors,
                            fallback_state,
                            fallback_heap,
                            fallback_args,
                            fallback_tokens,
                            scratch_out,
                            scratch_errors,
                            work_rows,
                        );
                    }
                    let eff_zeros = *zero_count + extra_zero;
                    let eff_pos = tree.total() + u64::from(extra_slot.is_some());
                    let eff_total = eff_zeros + eff_pos;
                    if eff_total == 0 {
                        write_approx_empty(percentiles, orig_row, total_rows, out_vec)?;
                        return Ok(true);
                    }
                    if eff_pos == 0 {
                        write_approx_zero(percentiles, orig_row, total_rows, out_vec)?;
                        return Ok(true);
                    }
                    let min_abs = match (tree.min_key(), extra_slot) {
                        (Some(a), Some(b)) => a.min(b),
                        (Some(a), None) | (None, Some(a)) => a,
                        (None, None) => unreachable!(),
                    };
                    let max_abs = match (tree.max_key(), extra_slot) {
                        (Some(a), Some(b)) => a.max(b),
                        (Some(a), None) | (None, Some(a)) => a,
                        (None, None) => unreachable!(),
                    };
                    let min_exp = (min_abs >> scale.half_bits) as u32;
                    let max_exp = (max_abs >> scale.half_bits) as u32;
                    if max_exp - min_exp > DOUBLE_HIST_SAFE_SPREAD - scale.half_bits {
                        return self.step_approx_fallback(
                            call,
                            Some((right, target)),
                            prevailing,
                            orig_row,
                            total_rows,
                            out_vec,
                            out_errors,
                            fallback_state,
                            fallback_heap,
                            fallback_args,
                            fallback_tokens,
                            scratch_out,
                            scratch_errors,
                            work_rows,
                        );
                    }
                    let less = extra_slot.map_or(0, |s| tree.count_less_than(s));
                    let unit = f64::from_bits((min_exp as u64) << 52) / (scale.half as f64);
                    let offset = ((min_exp as i64) - 1) << scale.half_bits;
                    let eval_frac = |fraction: f64| -> f64 {
                        let percent = fraction * 100.0;
                        let rank = approx_rank(percent, eff_total);
                        if rank <= eff_zeros {
                            return 0.0;
                        }
                        let abs_slot = tree
                            .kth_with_extra(rank - eff_zeros - 1, extra_slot, less)
                            .unwrap_or(min_abs);
                        let slot = (abs_slot as i64) - offset;
                        let lowest = scale.lowest(slot);
                        let val_int = if percent == 0.0 {
                            lowest
                        } else {
                            scale.highest(lowest)
                        };
                        val_int as f64 * unit
                    };
                    write_f64_or_array(percentiles, orig_row, total_rows, out_vec, eval_frac)?;
                    Ok(true)
                } else {
                    let mut extra_slot: Option<u64> = None;
                    if let Some(prev) = prevailing {
                        let v = read_i64(prev, *col, orig_row)?;
                        if v != i64::NULL {
                            if v < 0 {
                                return Err(KernelError::query(
                                    "Histogram recorded value cannot be negative.",
                                )
                                .at(call.position));
                            }
                            extra_slot = Some(scale.slot(v) as u64);
                        }
                    }
                    let eff_total = tree.total() + u64::from(extra_slot.is_some());
                    if eff_total == 0 {
                        write_approx_empty(percentiles, orig_row, total_rows, out_vec)?;
                        return Ok(true);
                    }
                    let less = extra_slot.map_or(0, |s| tree.count_less_than(s));
                    let eval_frac = |fraction: f64| -> f64 {
                        let percent = fraction * 100.0;
                        let rank = approx_rank(percent, eff_total);
                        let slot =
                            tree.kth_with_extra(rank - 1, extra_slot, less).unwrap_or(0) as i64;
                        let lowest = scale.lowest(slot);
                        let val_int = if percent == 0.0 {
                            lowest
                        } else {
                            scale.highest(lowest)
                        };
                        val_int as f64
                    };
                    write_f64_or_array(percentiles, orig_row, total_rows, out_vec, eval_frac)?;
                    Ok(true)
                }
            }
            GrowingFast::FirstLastText { .. } => {
                Err(KernelError::invalid("FirstLastText bypasses emit_current"))
            }
            GrowingFast::MinMaxText { col, ty, is_utf8, is_max } => {
                let mut best = self.text_deque.front().map_or(View::NULL, |e| e.view);
                if let Some(prev) = prevailing {
                    let ptr = prev.column(*col as usize)?.values as *const View;
                    // SAFETY: `orig_row` is a valid prevailing row.
                    let pv = unsafe { ptr.add(orig_row).read_unaligned() };
                    if !pv.is_null()
                        && (best.is_null()
                            // SAFETY: both views are non-null in the declared encoding.
                            || unsafe { text_dominates(pv, best, *is_utf8, *is_max) })
                    {
                        best = pv;
                    }
                }
                // SAFETY: `best` points into live `right` or `prevailing` buffers (or is NULL).
                unsafe { write_text_view(*ty, best, orig_row, total_rows, out_vec) }?;
                Ok(true)
            }
        }
    }

    /// Incrementally runs the exact `agg::histogram::ApproxPercentile` aggregate for one row when
    /// `DOUBLE` values contain negatives, subnormals, values `>= 2^800`, or extreme dynamic ranges.
    /// Respects [`GROWING_WORK_BUDGET`] across chunks and returns `Ok(false)` to yield mid-window.
    #[cold]
    #[allow(clippy::too_many_arguments)]
    fn step_approx_fallback(
        &mut self,
        call: &Planned,
        right: Option<(&Positions, Range<usize>)>,
        prevailing: Option<&PrevailingRows>,
        orig_row: usize,
        total_rows: usize,
        out_vec: &mut OwnedVector,
        out_errors: &mut CellErrors,
        fallback_state: &mut AcVec<u64>,
        fallback_heap: &mut Heap,
        fallback_args: &mut [Vector],
        fallback_tokens: &mut AcVec<i64>,
        scratch_out: &mut OwnedVector,
        scratch_errors: &mut CellErrors,
        work_rows: &mut usize,
    ) -> KernelResult<bool> {
        let width = call
            .result
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("no value is a {}", call.result)))?;
        if !self.is_fallback_open {
            let keep = fallback_heap.held() <= GROWING_HEAP_KEEP;
            fallback_heap.clear(keep);
            let words = call.aggregate.state_size().div_ceil(8).max(1);
            fallback_state.clear();
            fallback_state.resize(words, 0)?;
            let addrs = [fallback_state.as_mut_ptr() as u64];
            // SAFETY: `addrs[0]` points to `fallback_state`, sized for `call.aggregate`.
            let states = unsafe { States::new(&addrs, 0) };
            let state = unsafe { State::at(addrs[0] as *mut u8) };
            call.aggregate.init(states);
            if let Some(prev) = prevailing {
                if let Err(err) = update_range(
                    call,
                    prev,
                    orig_row..orig_row + 1,
                    state,
                    fallback_heap,
                    fallback_args,
                    fallback_tokens,
                ) {
                    fallback_heap.clear(false);
                    return Err(err);
                }
                *work_rows += 1;
            }
            self.fallback_pos = right.as_ref().map_or(0, |(_, w)| w.start);
            self.is_fallback_open = true;
        }

        let addrs = [fallback_state.as_mut_ptr() as u64];
        // SAFETY: `addrs[0]` points to `fallback_state`, initialized above.
        let states = unsafe { States::new(&addrs, 0) };
        let state = unsafe { State::at(addrs[0] as *mut u8) };

        if let Some((positions, window)) = right {
            if self.fallback_pos < window.end {
                let budget = GROWING_WORK_BUDGET.saturating_sub(*work_rows).max(1);
                let chunk_end = (self.fallback_pos + budget).min(window.end);
                let chunk_len = chunk_end - self.fallback_pos;
                if let Err(err) = update_range(
                    call,
                    positions,
                    self.fallback_pos..chunk_end,
                    state,
                    fallback_heap,
                    fallback_args,
                    fallback_tokens,
                ) {
                    fallback_heap.clear(false);
                    self.is_fallback_open = false;
                    return Err(err);
                }
                self.fallback_pos = chunk_end;
                *work_rows += chunk_len;
                if self.fallback_pos < window.end {
                    return Ok(false);
                }
            }
        }

        let finish_res = (|| -> KernelResult<()> {
            scratch_out.reuse(width);
            scratch_errors.clear();
            call.located(call.aggregate.finish(
                states,
                scratch_out,
                fallback_heap,
                scratch_errors,
            ))?;
            for &err in scratch_errors.records() {
                // SAFETY: `err` payload lives inside `scratch_errors` and is copied into `out_errors`.
                unsafe { out_errors.push(CellError { row: orig_row as u32, ..err }) }?;
            }
            copy_single_result(
                call.result,
                width,
                orig_row,
                total_rows,
                scratch_out,
                out_vec,
            )
        })();

        self.is_fallback_open = false;
        self.fallback_pos = 0;
        if finish_res.is_err() {
            fallback_heap.clear(false);
            finish_res?;
        } else {
            fallback_heap.clear(fallback_heap.held() <= GROWING_HEAP_KEEP);
        }
        Ok(true)
    }
}

/// Exact `DoubleHistogram` rank formula (`histogram.rs:771-773`).
#[inline(always)]
fn approx_rank(percent: f64, total: u64) -> u64 {
    let below = percent.next_down().clamp(0.0, 100.0);
    ((below * total as f64 / 100.0).ceil() as i64).max(1) as u64
}

/// Returns `Some(abs_slot)` for a positive normal `f64` inside the exact sliding range, or `None`
/// if the value requires the `DoubleHistogram` exact fallback (negative, subnormal, near-subnormal,
/// or `>= FIRST_LOWEST`). Caller already filtered out `!v.is_finite()` and `v == 0.0`.
#[inline(always)]
fn classify_double_fast(scale: Scale, v: f64) -> Option<u64> {
    if v < 0.0 {
        return None;
    }
    let bits = v.to_bits();
    let exp = ((bits >> 52) & 0x7FF) as u32;
    if exp >= scale.half_bits + 2 && exp < DOUBLE_HIST_MAX_EXP {
        Some(bits >> (52 - scale.half_bits))
    } else {
        None
    }
}

/// Adds right-side positions `range` into `engine`.
fn add_range(
    engine: &mut ActiveEngine,
    fast: &GrowingFast,
    right: &Positions,
    range: Range<usize>,
) -> KernelResult<()> {
    match (engine, fast) {
        (ActiveEngine::DistinctShort(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const i16;
            for pos in range {
                // SAFETY: `pos` is a valid right position.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                map.insert(v)?;
            }
        }
        (ActiveEngine::DistinctInt(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const i32;
            for pos in range {
                // SAFETY: `pos` is a valid right position.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if v != i32::MIN {
                    map.insert(v)?;
                }
            }
        }
        (ActiveEngine::DistinctIpv4(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const u32;
            for pos in range {
                // SAFETY: `pos` is a valid right position.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if v != Ipv4::NULL.0 {
                    map.insert(v)?;
                }
            }
        }
        (ActiveEngine::DistinctLong(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const i64;
            for pos in range {
                // SAFETY: `pos` is a valid right position.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if v != i64::NULL {
                    map.insert(v)?;
                }
            }
        }
        (ActiveEngine::DistinctUuid(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const Uuid;
            for pos in range {
                // SAFETY: `pos` is a valid right position.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if !v.is_null() {
                    map.insert(UuidKey(v.0))?;
                }
            }
        }
        (ActiveEngine::DistinctLong256(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const Long256;
            for pos in range {
                // SAFETY: `pos` is a valid right position.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if !v.is_null() {
                    map.insert(Long256Key(v.0))?;
                }
            }
        }
        (ActiveEngine::DistinctVarchar(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const View;
            for pos in range {
                // SAFETY: `pos` is a valid right position with live UTF-8 bytes.
                let view = unsafe { ptr.add(pos).read_unaligned() };
                if !view.is_null() {
                    map.insert(unsafe { TextKey::<Utf8>::from_view(view) })?;
                }
            }
        }
        (ActiveEngine::DistinctString(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const View;
            for pos in range {
                // SAFETY: `pos` is a valid right position with live UTF-16 bytes.
                let view = unsafe { ptr.add(pos).read_unaligned() };
                if !view.is_null() {
                    map.insert(unsafe { TextKey::<Utf16>::from_view(view) })?;
                }
            }
        }
        (ActiveEngine::Percentile { tree }, GrowingFast::Percentile { col, is_long, .. }) => {
            let ptr = right.column(*col as usize)?.values;
            if *is_long {
                let ptr = ptr as *const i64;
                for pos in range {
                    // SAFETY: `pos` is a valid right position.
                    let (valid, key) = unsafe { ptr.add(pos).read_unaligned() }.to_radix_key();
                    if valid {
                        tree.insert(key)?;
                    }
                }
            } else {
                let ptr = ptr as *const f64;
                for pos in range {
                    // SAFETY: `pos` is a valid right position.
                    let (valid, key) = unsafe { ptr.add(pos).read_unaligned() }.to_radix_key();
                    if valid {
                        tree.insert(key)?;
                    }
                }
            }
        }
        (
            ActiveEngine::Approx { tree, zero_count, special_count },
            GrowingFast::ApproxPercentile { col, scale, is_double, .. },
        ) => {
            let ptr = right.column(*col as usize)?.values;
            if *is_double {
                let ptr = ptr as *const f64;
                for pos in range {
                    // SAFETY: `pos` is a valid right position.
                    let v = unsafe { ptr.add(pos).read_unaligned() };
                    if !v.is_finite() {
                        continue;
                    }
                    if v == 0.0 {
                        *zero_count += 1;
                    } else if let Some(abs_slot) = classify_double_fast(*scale, v) {
                        tree.insert(abs_slot)?;
                    } else {
                        *special_count += 1;
                    }
                }
            } else {
                let ptr = ptr as *const i64;
                for pos in range {
                    // SAFETY: `pos` is a valid right position.
                    let v = unsafe { ptr.add(pos).read_unaligned() };
                    if v == i64::NULL {
                        continue;
                    }
                    if v < 0 {
                        return Err(KernelError::query(
                            "Histogram recorded value cannot be negative.",
                        ));
                    }
                    tree.insert(scale.slot(v) as u64)?;
                }
            }
        }
        _ => return Err(KernelError::invalid("sliding engine mismatch on add")),
    }
    Ok(())
}

/// Removes right-side positions `range` from `engine`.
fn remove_range(
    engine: &mut ActiveEngine,
    fast: &GrowingFast,
    right: &Positions,
    range: Range<usize>,
) -> KernelResult<()> {
    match (engine, fast) {
        (ActiveEngine::DistinctShort(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const i16;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                map.remove(unsafe { ptr.add(pos).read_unaligned() });
            }
        }
        (ActiveEngine::DistinctInt(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const i32;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if v != i32::MIN {
                    map.remove(v);
                }
            }
        }
        (ActiveEngine::DistinctIpv4(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const u32;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if v != Ipv4::NULL.0 {
                    map.remove(v);
                }
            }
        }
        (ActiveEngine::DistinctLong(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const i64;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if v != i64::NULL {
                    map.remove(v);
                }
            }
        }
        (ActiveEngine::DistinctUuid(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const Uuid;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if !v.is_null() {
                    map.remove(UuidKey(v.0));
                }
            }
        }
        (ActiveEngine::DistinctLong256(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const Long256;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                let v = unsafe { ptr.add(pos).read_unaligned() };
                if !v.is_null() {
                    map.remove(Long256Key(v.0));
                }
            }
        }
        (ActiveEngine::DistinctVarchar(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const View;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                let view = unsafe { ptr.add(pos).read_unaligned() };
                if !view.is_null() {
                    map.remove(unsafe { TextKey::<Utf8>::from_view(view) });
                }
            }
        }
        (ActiveEngine::DistinctString(map), GrowingFast::CountDistinct { col, .. }) => {
            let ptr = right.column(*col as usize)?.values as *const View;
            for pos in range {
                // SAFETY: `pos` was previously added from `right`.
                let view = unsafe { ptr.add(pos).read_unaligned() };
                if !view.is_null() {
                    map.remove(unsafe { TextKey::<Utf16>::from_view(view) });
                }
            }
        }
        (ActiveEngine::Percentile { tree }, GrowingFast::Percentile { col, is_long, .. }) => {
            let ptr = right.column(*col as usize)?.values;
            if *is_long {
                let ptr = ptr as *const i64;
                for pos in range {
                    // SAFETY: `pos` was previously added from `right`.
                    let (valid, key) = unsafe { ptr.add(pos).read_unaligned() }.to_radix_key();
                    if valid {
                        tree.remove(key);
                    }
                }
            } else {
                let ptr = ptr as *const f64;
                for pos in range {
                    // SAFETY: `pos` was previously added from `right`.
                    let (valid, key) = unsafe { ptr.add(pos).read_unaligned() }.to_radix_key();
                    if valid {
                        tree.remove(key);
                    }
                }
            }
        }
        (
            ActiveEngine::Approx { tree, zero_count, special_count },
            GrowingFast::ApproxPercentile { col, scale, is_double, .. },
        ) => {
            let ptr = right.column(*col as usize)?.values;
            if *is_double {
                let ptr = ptr as *const f64;
                for pos in range {
                    // SAFETY: `pos` was previously added from `right`.
                    let v = unsafe { ptr.add(pos).read_unaligned() };
                    if !v.is_finite() {
                        continue;
                    }
                    if v == 0.0 {
                        *zero_count -= 1;
                    } else if let Some(abs_slot) = classify_double_fast(*scale, v) {
                        tree.remove(abs_slot);
                    } else {
                        *special_count -= 1;
                    }
                }
            } else {
                let ptr = ptr as *const i64;
                for pos in range {
                    // SAFETY: `pos` was previously added from `right`.
                    let v = unsafe { ptr.add(pos).read_unaligned() };
                    if v != i64::NULL && v >= 0 {
                        tree.remove(scale.slot(v) as u64);
                    }
                }
            }
        }
        _ => return Err(KernelError::invalid("sliding engine mismatch on remove")),
    }
    Ok(())
}

/// Checks whether a prevailing row has a non-null value for `COUNT(DISTINCT)` on an empty window.
fn distinct_prev_present(
    col: u32,
    kind: DistinctKind,
    prev: &PrevailingRows,
    row: usize,
) -> KernelResult<bool> {
    let ptr = prev.column(col as usize)?.values;
    // SAFETY: `prev` has a valid value at `row` for every column.
    unsafe {
        Ok(match kind {
            DistinctKind::Short => true,
            DistinctKind::Int => (ptr as *const i32).add(row).read_unaligned() != i32::MIN,
            DistinctKind::Ipv4 => (ptr as *const u32).add(row).read_unaligned() != Ipv4::NULL.0,
            DistinctKind::Long => (ptr as *const i64).add(row).read_unaligned() != i64::NULL,
            DistinctKind::Uuid => !(ptr as *const Uuid).add(row).read_unaligned().is_null(),
            DistinctKind::Long256 => !(ptr as *const Long256).add(row).read_unaligned().is_null(),
            DistinctKind::Varchar | DistinctKind::String => {
                !(ptr as *const View).add(row).read_unaligned().is_null()
            }
        })
    }
}

/// Non-mutating `COUNT(DISTINCT)` query combining the active `RefCountMap` with an optional
/// prevailing row.
fn distinct_query(
    engine: &ActiveEngine,
    col: u32,
    kind: DistinctKind,
    prevailing: Option<&PrevailingRows>,
    row: usize,
) -> KernelResult<i64> {
    match (engine, kind) {
        (ActiveEngine::DistinctShort(map), DistinctKind::Short) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const i16;
                // SAFETY: `prev` holds a valid `i16` at `row`.
                let v = unsafe { ptr.add(row).read_unaligned() };
                if !map.contains(v) {
                    count += 1;
                }
            }
            Ok(count)
        }
        (ActiveEngine::DistinctInt(map), DistinctKind::Int) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const i32;
                // SAFETY: `prev` holds a valid `i32` at `row`.
                let v = unsafe { ptr.add(row).read_unaligned() };
                if v != i32::MIN && !map.contains(v) {
                    count += 1;
                }
            }
            Ok(count)
        }
        (ActiveEngine::DistinctIpv4(map), DistinctKind::Ipv4) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const u32;
                // SAFETY: `prev` holds a valid `u32` at `row`.
                let v = unsafe { ptr.add(row).read_unaligned() };
                if v != Ipv4::NULL.0 && !map.contains(v) {
                    count += 1;
                }
            }
            Ok(count)
        }
        (ActiveEngine::DistinctLong(map), DistinctKind::Long) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const i64;
                // SAFETY: `prev` holds a valid `i64` at `row`.
                let v = unsafe { ptr.add(row).read_unaligned() };
                if v != i64::NULL && !map.contains(v) {
                    count += 1;
                }
            }
            Ok(count)
        }
        (ActiveEngine::DistinctUuid(map), DistinctKind::Uuid) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const Uuid;
                // SAFETY: `prev` holds a valid `Uuid` at `row`.
                let v = unsafe { ptr.add(row).read_unaligned() };
                if !v.is_null() && !map.contains(UuidKey(v.0)) {
                    count += 1;
                }
            }
            Ok(count)
        }
        (ActiveEngine::DistinctLong256(map), DistinctKind::Long256) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const Long256;
                // SAFETY: `prev` holds a valid `Long256` at `row`.
                let v = unsafe { ptr.add(row).read_unaligned() };
                if !v.is_null() && !map.contains(Long256Key(v.0)) {
                    count += 1;
                }
            }
            Ok(count)
        }
        (ActiveEngine::DistinctVarchar(map), DistinctKind::Varchar) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const View;
                // SAFETY: `prev` holds a valid UTF-8 `View` at `row` for this batch.
                let view = unsafe { ptr.add(row).read_unaligned() };
                if !view.is_null() && !map.contains(unsafe { TextKey::<Utf8>::from_view(view) }) {
                    count += 1;
                }
            }
            Ok(count)
        }
        (ActiveEngine::DistinctString(map), DistinctKind::String) => {
            let mut count = map.distinct_count() as i64;
            if let Some(prev) = prevailing {
                let ptr = prev.column(col as usize)?.values as *const View;
                // SAFETY: `prev` holds a valid UTF-16 `View` at `row` for this batch.
                let view = unsafe { ptr.add(row).read_unaligned() };
                if !view.is_null() && !map.contains(unsafe { TextKey::<Utf16>::from_view(view) }) {
                    count += 1;
                }
            }
            Ok(count)
        }
        _ => Err(KernelError::invalid("sliding distinct engine mismatch")),
    }
}

#[inline(always)]
fn read_f64(arrays: &impl Arrays, col: u32, pos: usize) -> KernelResult<f64> {
    let ptr = arrays.column(col as usize)?.values as *const f64;
    // SAFETY: `pos` is in bounds of `arrays`.
    Ok(unsafe { ptr.add(pos).read_unaligned() })
}

#[inline(always)]
fn read_i64(arrays: &impl Arrays, col: u32, pos: usize) -> KernelResult<i64> {
    let ptr = arrays.column(col as usize)?.values as *const i64;
    // SAFETY: `pos` is in bounds of `arrays`.
    Ok(unsafe { ptr.add(pos).read_unaligned() })
}

#[inline(always)]
fn read_radix_key(
    col: u32,
    is_long: bool,
    arrays: &impl Arrays,
    pos: usize,
) -> KernelResult<Option<u64>> {
    if is_long {
        let (valid, key) = read_i64(arrays, col, pos)?.to_radix_key();
        Ok(valid.then_some(key))
    } else {
        let (valid, key) = read_f64(arrays, col, pos)?.to_radix_key();
        Ok(valid.then_some(key))
    }
}

/// Evaluates an exact percentile on a tiny window (`<= TINY_PERCENTILE_MAX` rows) on the stack
/// without allocating heap memory.
#[allow(clippy::too_many_arguments)]
fn emit_tiny_percentile(
    col: u32,
    is_continuous: bool,
    is_long: bool,
    percentiles: &Percentiles,
    right: &Positions,
    window: Range<usize>,
    prevailing: Option<&PrevailingRows>,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    let mut keys = [0u64; TINY_PERCENTILE_MAX + 1];
    let mut count = 0usize;
    if let Some(prev) = prevailing {
        if let Some(key) = read_radix_key(col, is_long, prev, orig_row)? {
            keys[count] = key;
            count += 1;
        }
    }
    let ptr = right.column(col as usize)?.values;
    if is_long {
        let ptr = ptr as *const i64;
        for pos in window {
            // SAFETY: `pos` is a valid right position.
            let (valid, key) = unsafe { ptr.add(pos).read_unaligned() }.to_radix_key();
            if valid {
                keys[count] = key;
                count += 1;
            }
        }
    } else {
        let ptr = ptr as *const f64;
        for pos in window {
            // SAFETY: `pos` is a valid right position.
            let (valid, key) = unsafe { ptr.add(pos).read_unaligned() }.to_radix_key();
            if valid {
                keys[count] = key;
                count += 1;
            }
        }
    }
    let slice = &mut keys[..count];
    if count == 0 {
        return write_percentile_single_or_empty(
            is_long,
            percentiles,
            None,
            orig_row,
            total_rows,
            out_vec,
        );
    }
    if count == 1 {
        return write_percentile_single_or_empty(
            is_long,
            percentiles,
            Some(slice[0]),
            orig_row,
            total_rows,
            out_vec,
        );
    }
    slice.sort_unstable();
    if is_long {
        let fraction = percentiles.fractions.first().copied().unwrap_or(f64::NAN);
        let (place, _) = Percentile::<i64, false>::place(fraction, count);
        out_vec.dense::<i64>(total_rows)?[orig_row] = i64::from_radix_key(slice[place]);
        return Ok(());
    }
    let eval_frac = |fraction: f64| -> f64 {
        let (place, rest) = if is_continuous {
            Percentile::<f64, true>::place(fraction, count)
        } else {
            Percentile::<f64, false>::place(fraction, count)
        };
        let lo = f64::from_radix_key(slice[place]);
        if rest > 0.0 {
            interpolate(lo, f64::from_radix_key(slice[place + 1]), rest)
        } else {
            lo
        }
    };
    write_f64_or_array(percentiles, orig_row, total_rows, out_vec, eval_frac)
}

/// Writes exact percentile output for 0 or 1 valid key.
fn write_percentile_single_or_empty(
    is_long: bool,
    percentiles: &Percentiles,
    only: Option<u64>,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    if is_long {
        out_vec.dense::<i64>(total_rows)?[orig_row] = only.map_or(i64::NULL, i64::from_radix_key);
        return Ok(());
    }
    match only {
        None => write_approx_empty(percentiles, orig_row, total_rows, out_vec),
        Some(key) => {
            let v = f64::from_radix_key(key);
            write_f64_or_array(percentiles, orig_row, total_rows, out_vec, |_| v)
        }
    }
}

/// Evaluates exact percentiles from `tree` plus optional virtual `extra` key without mutation.
#[allow(clippy::too_many_arguments)]
fn write_percentile_from_tree(
    tree: &OsBTree,
    is_continuous: bool,
    is_long: bool,
    percentiles: &Percentiles,
    extra: Option<u64>,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    let valid_count = tree.total() as usize + usize::from(extra.is_some());
    if valid_count == 0 {
        return write_percentile_single_or_empty(
            is_long,
            percentiles,
            None,
            orig_row,
            total_rows,
            out_vec,
        );
    }
    let less = extra.map_or(0, |k| tree.count_less_than(k));
    if is_long {
        let fraction = percentiles.fractions.first().copied().unwrap_or(f64::NAN);
        let (place, _) = Percentile::<i64, false>::place(fraction, valid_count);
        let key = tree.kth_with_extra(place as u64, extra, less);
        out_vec.dense::<i64>(total_rows)?[orig_row] = key.map_or(i64::NULL, i64::from_radix_key);
        return Ok(());
    }
    let eval_frac = |fraction: f64| -> f64 {
        let (place, rest) = if is_continuous {
            Percentile::<f64, true>::place(fraction, valid_count)
        } else {
            Percentile::<f64, false>::place(fraction, valid_count)
        };
        let lo = tree
            .kth_with_extra(place as u64, extra, less)
            .map_or(f64::NAN, f64::from_radix_key);
        if rest > 0.0 {
            let hi = tree
                .kth_with_extra((place + 1) as u64, extra, less)
                .map_or(f64::NAN, f64::from_radix_key);
            interpolate(lo, hi, rest)
        } else {
            lo
        }
    };
    write_f64_or_array(percentiles, orig_row, total_rows, out_vec, eval_frac)
}

fn write_approx_empty(
    percentiles: &Percentiles,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    if percentiles.list.is_some() {
        let (views, _) = out_vec.views(total_rows)?;
        views[orig_row] = View::NULL;
    } else {
        out_vec.dense::<f64>(total_rows)?[orig_row] = f64::NAN;
    }
    Ok(())
}

fn write_approx_zero(
    percentiles: &Percentiles,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    write_f64_or_array(percentiles, orig_row, total_rows, out_vec, |_| 0.0)
}

fn write_approx_double_single(
    scale: Scale,
    percentiles: &Percentiles,
    abs_slot: u64,
    min_exp: u32,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    let unit = f64::from_bits((min_exp as u64) << 52) / (scale.half as f64);
    let slot = (abs_slot as i64) - (((min_exp as i64) - 1) << scale.half_bits);
    let lowest = scale.lowest(slot);
    write_f64_or_array(percentiles, orig_row, total_rows, out_vec, |fraction| {
        let val_int = if fraction * 100.0 == 0.0 {
            lowest
        } else {
            scale.highest(lowest)
        };
        val_int as f64 * unit
    })
}

fn write_approx_long_single(
    scale: Scale,
    percentiles: &Percentiles,
    slot: i64,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
) -> KernelResult<()> {
    let lowest = scale.lowest(slot);
    write_f64_or_array(percentiles, orig_row, total_rows, out_vec, |fraction| {
        let val_int = if fraction * 100.0 == 0.0 {
            lowest
        } else {
            scale.highest(lowest)
        };
        val_int as f64
    })
}

/// Writes either a scalar `f64` or a 1D `DOUBLE[]` array at `orig_row`.
fn write_f64_or_array(
    percentiles: &Percentiles,
    orig_row: usize,
    total_rows: usize,
    out_vec: &mut OwnedVector,
    mut eval: impl FnMut(f64) -> f64,
) -> KernelResult<()> {
    if let Some(ty) = percentiles.list {
        let (views, arena) = out_vec.views(total_rows)?;
        let shape = [to_int(percentiles.fractions.len())];
        views[orig_row] = array::write(arena, ty, &shape, |dst| {
            for (slot, &fraction) in dst.iter_mut().zip(percentiles.fractions.iter()) {
                *slot = eval(fraction);
            }
            Ok(())
        })?;
    } else {
        let fraction = percentiles.fractions.first().copied().unwrap_or(f64::NAN);
        out_vec.dense::<f64>(total_rows)?[orig_row] = eval(fraction);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::{aggregate, Call, Function};
    use crate::kernel::agg::types::{Ipv4, Long256, Uuid, Views};
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::tests::layouts::Column as FixtureColumn;
    use crate::kernel::fixtures::Cell;
    use crate::kernel::join::KeyColumn;
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::RowBatch;
    use crate::kernel::simd::Tier;
    use crate::kernel::time::reach::Reach;
    use crate::kernel::time::right::{RightParts, RightSpec};
    use crate::kernel::time::side::{Side, SideDriver};
    use crate::kernel::time::window::driver::WindowDriver;
    use crate::kernel::time::window::frames::{FrameParts, Prevailing};
    use crate::kernel::time::window::prevailing::PrevailingParts;
    use crate::kernel::time::window::{Source, WindowCall, WindowSpec};
    use crate::kernel::tokens::Tokens;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::collections::HashSet;
    use std::sync::Arc;

    fn fixed_desc<T>(ty: SqlType, slice: &[T]) -> ColumnDesc {
        ColumnDesc {
            ty: ty.code(),
            layout: layout::FIXED,
            data: slice.as_ptr() as u64,
            data_size: std::mem::size_of_val(slice) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn build_side(
        right_spec: &Arc<RightSpec, QdbAllocator>,
        window_spec: &Arc<WindowSpec, QdbAllocator>,
        cols: &[ColumnDesc],
        rows: usize,
        allocator: &QdbAllocator,
    ) -> Side {
        let side = Side::new(right_spec, Some(window_spec), rows as u64, 1, allocator).unwrap();
        let mut sd = SideDriver::new(right_spec, Some(window_spec), 0, allocator).unwrap();
        let lasting = vec![0u8; cols.len()];
        // SAFETY: `cols` outlives `push` and `next_round`.
        unsafe {
            sd.right
                .push(&side.right, cols, rows, Tokens::From(0), &lasting)
                .unwrap();
        }
        side.right.finish(&mut sd.right).unwrap();
        let symbols = vec![0u64; cols.len()];
        loop {
            // SAFETY: no SYMBOL dictionaries referenced.
            let tasks = unsafe { side.next_round(&symbols) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                side.merge(&mut sd, task).unwrap();
            }
        }
        side
    }

    fn eval_oracle_f64(
        func: Function,
        ty: SqlType,
        params: &[i64],
        vals: &[f64],
        allocator: &QdbAllocator,
    ) -> f64 {
        let call = Call {
            function: func,
            args: &[ty],
            result: SqlType::DOUBLE,
            params,
            allocator,
        };
        let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
        let mut state_buf = vec![0u64; agg.state_size().div_ceil(8).max(1)];
        let addr = [state_buf.as_mut_ptr() as u64];
        let mut heap = Heap::new(allocator.clone());
        // SAFETY: `addr[0]` points to `state_buf` sized for `agg`.
        let states = unsafe { States::new(&addr, 0) };
        let state = unsafe { State::at(addr[0] as *mut u8) };
        agg.init(states);
        if !vals.is_empty() {
            let mut vec = Vector::new(size_of::<f64>());
            // SAFETY: `vals` stays live across `update_all`.
            unsafe { vec.borrow(vals.as_ptr().cast(), vals.len(), false) };
            agg.update_all(
                &[vec],
                crate::kernel::expr::vector::Sel::All(vals.len()),
                state,
                &mut heap,
            )
            .unwrap();
        }
        let mut out = OwnedVector::new(size_of::<f64>(), allocator.clone());
        let mut errs = CellErrors::new(allocator.clone());
        agg.finish(states, &mut out, &mut heap, &mut errs).unwrap();
        assert!(errs.records().is_empty());
        out.dense::<f64>(1).unwrap()[0]
    }

    fn eval_oracle_i64_to_f64(
        func: Function,
        params: &[i64],
        vals: &[i64],
        allocator: &QdbAllocator,
    ) -> f64 {
        let call = Call {
            function: func,
            args: &[SqlType::LONG],
            result: SqlType::DOUBLE,
            params,
            allocator,
        };
        let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
        let mut state_buf = vec![0u64; agg.state_size().div_ceil(8).max(1)];
        let addr = [state_buf.as_mut_ptr() as u64];
        let mut heap = Heap::new(allocator.clone());
        let states = unsafe { States::new(&addr, 0) };
        let state = unsafe { State::at(addr[0] as *mut u8) };
        agg.init(states);
        if !vals.is_empty() {
            let mut vec = Vector::new(size_of::<i64>());
            unsafe { vec.borrow(vals.as_ptr().cast(), vals.len(), false) };
            agg.update_all(
                &[vec],
                crate::kernel::expr::vector::Sel::All(vals.len()),
                state,
                &mut heap,
            )
            .unwrap();
        }
        let mut out = OwnedVector::new(size_of::<f64>(), allocator.clone());
        let mut errs = CellErrors::new(allocator.clone());
        agg.finish(states, &mut out, &mut heap, &mut errs).unwrap();
        out.dense::<f64>(1).unwrap()[0]
    }

    fn same_f64_bits(a: f64, b: f64) -> bool {
        (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits()
    }

    #[test]
    fn sliding_count_distinct_all_types_matches_oracle_across_batches_and_prevailing() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0xD157_1CC7);

        const N: usize = 320;
        let r_keys: Vec<i32> = (0..N).map(|i| (i % 3) as i32).collect();
        let r_ts: Vec<i64> = (0..N).map(|i| ((i / 3) as i64 + 1) * 10).collect();
        let r_short: Vec<i16> = (0..N).map(|_| rng.random_range(-12i16..12)).collect();
        let r_int: Vec<i32> = (0..N)
            .map(|i| {
                if i % 9 == 0 {
                    i32::MIN
                } else {
                    rng.random_range(-8i32..8)
                }
            })
            .collect();
        let r_ipv4: Vec<Ipv4> = (0..N)
            .map(|i| {
                if i % 8 == 0 {
                    Ipv4(0)
                } else {
                    Ipv4(rng.random_range(1u32..15))
                }
            })
            .collect();
        let r_long: Vec<i64> = (0..N)
            .map(|i| {
                if i % 10 == 0 {
                    i64::NULL
                } else {
                    rng.random_range(-6i64..6)
                }
            })
            .collect();
        let r_uuid: Vec<Uuid> = (0..N)
            .map(|i| {
                if i % 7 == 0 {
                    Uuid::NULL
                } else {
                    let v = rng.random_range(0u64..10);
                    Uuid([v, v ^ 0xAA])
                }
            })
            .collect();
        let r_l256: Vec<Long256> = (0..N)
            .map(|i| {
                if i % 11 == 0 {
                    Long256::NULL
                } else {
                    let v = rng.random_range(0u64..10);
                    Long256([v, 1, 2, 3])
                }
            })
            .collect();

        // VARCHAR values: NULL, empty "", short inline, multi-byte UTF-8, and long > 6B heap strings.
        let vc_pool: Vec<&[u8]> = vec![
            b"",
            b"a",
            b"ab",
            "é".as_bytes(),
            "🚀".as_bytes(),
            b"short6",
            b"longer_heap_string_alpha",
            b"longer_heap_string_beta",
            b"longer_heap_string_gamma_12345",
        ];
        let r_vc_idx: Vec<Option<usize>> = (0..N)
            .map(|i| {
                if i % 6 == 0 {
                    None
                } else {
                    Some(rng.random_range(0..vc_pool.len()))
                }
            })
            .collect();
        let r_vc_cells: Vec<Cell> = r_vc_idx
            .iter()
            .map(|opt| opt.map(|idx| vc_pool[idx].to_vec()))
            .collect();
        let r_vc_col = FixtureColumn::varchar(&r_vc_cells);

        // STRING (UTF-16) values: NULL, empty, short, long, surrogate pair.
        let str_pool: Vec<Vec<u16>> = vec![
            vec![],
            "x".encode_utf16().collect(),
            "abc".encode_utf16().collect(),
            "🚀".encode_utf16().collect(),
            "utf16_long_alpha".encode_utf16().collect(),
            "utf16_long_beta".encode_utf16().collect(),
        ];
        let r_str_idx: Vec<Option<usize>> = (0..N)
            .map(|i| {
                if i % 5 == 0 {
                    None
                } else {
                    Some(rng.random_range(0..str_pool.len()))
                }
            })
            .collect();
        let r_str_cells: Vec<Cell> = r_str_idx
            .iter()
            .map(|opt| {
                opt.map(|idx| {
                    str_pool[idx]
                        .iter()
                        .flat_map(|u| u.to_le_bytes())
                        .collect::<Vec<u8>>()
                })
            })
            .collect();
        let r_str_col = FixtureColumn::strings(&r_str_cells);

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[KeyColumn {
                        ty: SqlType::INT,
                        build: 0,
                        probe: 0,
                        is_null_equal: true,
                    }],
                    columns: 10,
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[
                        (2, SqlType::SHORT),
                        (3, SqlType::INT),
                        (4, SqlType::IPV4),
                        (5, SqlType::LONG),
                        (6, SqlType::UUID),
                        (7, SqlType::LONG256),
                        (8, SqlType::VARCHAR),
                        (9, SqlType::STRING),
                    ],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let col_args: [[u32; 1]; 8] = std::array::from_fn(|i| [i as u32]);
        let calls: Vec<WindowCall> = col_args
            .iter()
            .enumerate()
            .map(|(col, args)| WindowCall {
                function: Function::CountDistinct,
                args,
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: (col + 1) as i32 * 10,
            })
            .collect();

        // Include prevailing (InLeft) + non-monotone/unsorted left timestamps + 3 batches to verify
        // both prevailing non-mutating probes and multi-batch sliding carry-over / resets.
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(180),
                    after: Reach::Constant(40),
                    prevailing: Prevailing::InLeft,
                },
                Some(PrevailingParts { time: 10, values: &[2, 3, 4, 5, 6, 7, 8, 9] }),
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let r_cols = [
            fixed_desc(SqlType::INT, &r_keys),
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::SHORT, &r_short),
            fixed_desc(SqlType::INT, &r_int),
            fixed_desc(SqlType::IPV4, &r_ipv4),
            fixed_desc(SqlType::LONG, &r_long),
            fixed_desc(SqlType::UUID, &r_uuid),
            fixed_desc(SqlType::LONG256, &r_l256),
            r_vc_col.desc(),
            r_str_col.desc(),
        ];
        let side = build_side(&right_spec, &spec, &r_cols, N, &alloc);
        let mut driver = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut out = RowBatch::new(&alloc);

        // Run 3 batches (including unsorted timestamps, empty windows, interleaved keys, prevailing inside/outside/NULL).
        for batch_no in 0..3usize {
            let m = 60usize;
            let mut l_keys = Vec::with_capacity(m);
            let mut l_ts = Vec::with_capacity(m);
            let mut p_short = Vec::with_capacity(m);
            let mut p_int = Vec::with_capacity(m);
            let mut p_ipv4 = Vec::with_capacity(m);
            let mut p_long = Vec::with_capacity(m);
            let mut p_uuid = Vec::with_capacity(m);
            let mut p_l256 = Vec::with_capacity(m);
            let mut p_vc_idx = Vec::with_capacity(m);
            let mut p_str_idx = Vec::with_capacity(m);
            let mut p_has = Vec::with_capacity(m);
            let mut p_ts = Vec::with_capacity(m);
            for i in 0..m {
                l_keys.push(if i % 15 == 0 { 99 } else { (i % 3) as i32 });
                let t = if i % 12 == 0 {
                    -500 // empty window
                } else if batch_no == 1 {
                    rng.random_range(0i64..1200) // unsorted random jumps
                } else {
                    (batch_no as i64 * 300 + i as i64 * 12) % 1100
                };
                l_ts.push(t);
                p_short.push(rng.random_range(-15i16..15));
                p_int.push(if i % 4 == 0 {
                    i32::MIN
                } else {
                    rng.random_range(-10i32..10)
                });
                p_ipv4.push(if i % 4 == 0 {
                    Ipv4(0)
                } else {
                    Ipv4(rng.random_range(1u32..18))
                });
                p_long.push(if i % 4 == 0 {
                    i64::NULL
                } else {
                    rng.random_range(-8i64..8)
                });
                p_uuid.push(if i % 4 == 0 {
                    Uuid::NULL
                } else {
                    let v = rng.random_range(0u64..12);
                    Uuid([v, v ^ 0xAA])
                });
                p_l256.push(if i % 4 == 0 {
                    Long256::NULL
                } else {
                    let v = rng.random_range(0u64..12);
                    Long256([v, 1, 2, 3])
                });
                p_vc_idx.push(if i % 4 == 0 {
                    None
                } else {
                    Some(rng.random_range(0..vc_pool.len()))
                });
                p_str_idx.push(if i % 4 == 0 {
                    None
                } else {
                    Some(rng.random_range(0..str_pool.len()))
                });
                let hp = i % 2 == 0;
                p_has.push(u8::from(hp));
                p_ts.push(if hp { t - 1000 } else { i64::NULL });
            }
            let p_vc_cells: Vec<Cell> = p_vc_idx
                .iter()
                .map(|opt| opt.map(|idx| vc_pool[idx].to_vec()))
                .collect();
            let p_vc_col = FixtureColumn::varchar(&p_vc_cells);
            let p_str_cells: Vec<Cell> = p_str_idx
                .iter()
                .map(|opt| {
                    opt.map(|idx| {
                        str_pool[idx]
                            .iter()
                            .flat_map(|u| u.to_le_bytes())
                            .collect::<Vec<u8>>()
                    })
                })
                .collect();
            let p_str_col = FixtureColumn::strings(&p_str_cells);
            let l_cols = [
                fixed_desc(SqlType::INT, &l_keys),
                fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts),
                fixed_desc(SqlType::SHORT, &p_short),
                fixed_desc(SqlType::INT, &p_int),
                fixed_desc(SqlType::IPV4, &p_ipv4),
                fixed_desc(SqlType::LONG, &p_long),
                fixed_desc(SqlType::UUID, &p_uuid),
                fixed_desc(SqlType::LONG256, &p_l256),
                p_vc_col.desc(),
                p_str_col.desc(),
                fixed_desc(SqlType::TIMESTAMP_MICRO, &p_ts),
            ];
            unsafe {
                driver.begin(&side, &l_cols, m).unwrap();
                loop {
                    match driver.next(Some(&side), &mut out).unwrap() {
                        Progress::NotDone => {}
                        Progress::HasOutput => break,
                        other => panic!("unexpected progress: {other:?}"),
                    }
                }
            }
            assert_eq!(out.rows(), m);

            let out_slices: Vec<&[i64]> = (0..8)
                .map(|c| unsafe {
                    std::slice::from_raw_parts(out.columns()[11 + c].data as *const i64, m)
                })
                .collect();

            for row in 0..m {
                let k = l_keys[row];
                let lo_t = l_ts[row] - 180;
                let hi_t = l_ts[row] + 40;
                let matching: Vec<usize> = (0..N)
                    .filter(|&j| r_keys[j] == k && r_ts[j] >= lo_t && r_ts[j] <= hi_t)
                    .collect();
                let is_open = matching.iter().all(|&j| r_ts[j] > lo_t);
                let has_p = p_has[row] != 0 && is_open;

                // 0: SHORT
                let mut s_short: HashSet<i16> = matching.iter().map(|&j| r_short[j]).collect();
                if has_p {
                    s_short.insert(p_short[row]);
                }
                assert_eq!(out_slices[0][row], s_short.len() as i64);

                // 1: INT
                let mut s_int: HashSet<i32> = matching
                    .iter()
                    .map(|&j| r_int[j])
                    .filter(|&v| v != i32::MIN)
                    .collect();
                if has_p && p_int[row] != i32::MIN {
                    s_int.insert(p_int[row]);
                }
                assert_eq!(out_slices[1][row], s_int.len() as i64);

                // 2: IPV4
                let mut s_ip: HashSet<u32> = matching
                    .iter()
                    .map(|&j| r_ipv4[j].0)
                    .filter(|&v| v != 0)
                    .collect();
                if has_p && p_ipv4[row].0 != 0 {
                    s_ip.insert(p_ipv4[row].0);
                }
                assert_eq!(out_slices[2][row], s_ip.len() as i64);

                // 3: LONG
                let mut s_long: HashSet<i64> = matching
                    .iter()
                    .map(|&j| r_long[j])
                    .filter(|&v| v != i64::NULL)
                    .collect();
                if has_p && p_long[row] != i64::NULL {
                    s_long.insert(p_long[row]);
                }
                assert_eq!(out_slices[3][row], s_long.len() as i64);

                // 4: UUID
                let mut s_uuid: HashSet<[u64; 2]> = matching
                    .iter()
                    .map(|&j| r_uuid[j])
                    .filter(|v| !v.is_null())
                    .map(|v| v.0)
                    .collect();
                if has_p && !p_uuid[row].is_null() {
                    s_uuid.insert(p_uuid[row].0);
                }
                assert_eq!(out_slices[4][row], s_uuid.len() as i64);

                // 5: LONG256
                let mut s_l256: HashSet<[u64; 4]> = matching
                    .iter()
                    .map(|&j| r_l256[j])
                    .filter(|v| !v.is_null())
                    .map(|v| v.0)
                    .collect();
                if has_p && !p_l256[row].is_null() {
                    s_l256.insert(p_l256[row].0);
                }
                assert_eq!(out_slices[5][row], s_l256.len() as i64);

                // 6: VARCHAR
                let mut s_vc: HashSet<&[u8]> = matching
                    .iter()
                    .filter_map(|&j| r_vc_idx[j].map(|idx| vc_pool[idx]))
                    .collect();
                if has_p {
                    if let Some(idx) = p_vc_idx[row] {
                        s_vc.insert(vc_pool[idx]);
                    }
                }
                assert_eq!(out_slices[6][row], s_vc.len() as i64);

                // 7: STRING
                let mut s_str: HashSet<&[u16]> = matching
                    .iter()
                    .filter_map(|&j| r_str_idx[j].map(|idx| str_pool[idx].as_slice()))
                    .collect();
                if has_p {
                    if let Some(idx) = p_str_idx[row] {
                        s_str.insert(str_pool[idx].as_slice());
                    }
                }
                assert_eq!(out_slices[7][row], s_str.len() as i64);
            }
        }
    }

    #[test]
    fn sliding_exact_percentiles_match_oracle_bit_for_bit() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x9E7C_E471);

        const N: usize = 200;
        let r_ts: Vec<i64> = (1..=N as i64).map(|i| i * 10).collect();
        let r_d: Vec<f64> = (0..N)
            .map(|i| match i % 13 {
                0 => f64::NAN,
                1 => f64::INFINITY,
                2 => f64::NEG_INFINITY,
                3 => -0.0,
                4 => 0.0,
                5 => f64::MIN / 4.0,
                6 => f64::MAX / 4.0,
                _ => rng.random_range(-50.0..50.0),
            })
            .collect();
        let r_l: Vec<i64> = (0..N)
            .map(|i| match i % 11 {
                0 => i64::NULL,
                1 => i64::MIN + 1,
                2 => i64::MAX,
                _ => rng.random_range(-20i64..20),
            })
            .collect();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::DOUBLE), (2, SqlType::LONG)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let p0 = [0, 0, 0.0f64.to_bits() as i64];
        let p25 = [0, 0, 0.25f64.to_bits() as i64];
        let p50 = [0, 0, 0.5f64.to_bits() as i64];
        let p75 = [0, 0, 0.75f64.to_bits() as i64];
        let p100 = [0, 0, 1.0f64.to_bits() as i64];
        let p_unsorted_arr = [
            0,
            1,
            0.9f64.to_bits() as i64,
            0.0f64.to_bits() as i64,
            0.5f64.to_bits() as i64,
        ];
        let p_empty_arr = [0, 1];
        let arr_ty = SqlType::double_array(1);

        let calls = [
            WindowCall {
                function: Function::PercentileCont,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p0,
                position: 10,
            },
            WindowCall {
                function: Function::PercentileCont,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p25,
                position: 20,
            },
            WindowCall {
                function: Function::PercentileCont,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p50,
                position: 30,
            },
            WindowCall {
                function: Function::PercentileCont,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p100,
                position: 40,
            },
            WindowCall {
                function: Function::PercentileDisc,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p75,
                position: 50,
            },
            WindowCall {
                function: Function::PercentileDisc,
                args: &[1],
                condition: None,
                result: SqlType::LONG,
                params: &p50,
                position: 60,
            },
            WindowCall {
                function: Function::PercentileCont,
                args: &[0],
                condition: None,
                result: arr_ty,
                params: &p_unsorted_arr,
                position: 70,
            },
            WindowCall {
                function: Function::PercentileDisc,
                args: &[0],
                condition: None,
                result: arr_ty,
                params: &p_empty_arr,
                position: 80,
            },
        ];

        // Test BOTH tiny windows (<= 16 stack fast path) AND wide windows (> 16 OsBTree path) with
        // Prevailing::InLeft and random left timestamps.
        for before_span in [80i64, 450i64] {
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Collected(Arc::clone(&right_spec)),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(before_span),
                        after: Reach::Constant(30),
                        prevailing: Prevailing::InLeft,
                    },
                    Some(PrevailingParts { time: 3, values: &[1, 2] }),
                    None,
                    &calls,
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let r_cols = [
                fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
                fixed_desc(SqlType::DOUBLE, &r_d),
                fixed_desc(SqlType::LONG, &r_l),
            ];
            let side = build_side(&right_spec, &spec, &r_cols, N, &alloc);

            let m = 120usize;
            let l_ts: Vec<i64> = (0..m)
                .map(|i| match i {
                    0 => -1000, // empty right window
                    1 => 10,    // 1-4 rows
                    _ => rng.random_range(0i64..2200),
                })
                .collect();
            let p_d: Vec<f64> = (0..m)
                .map(|i| match i % 5 {
                    0 => f64::NAN,
                    1 => -0.0,
                    _ => rng.random_range(-60.0..60.0),
                })
                .collect();
            let p_l: Vec<i64> = (0..m)
                .map(|i| {
                    if i % 4 == 0 {
                        i64::NULL
                    } else {
                        rng.random_range(-30i64..30)
                    }
                })
                .collect();
            let p_has: Vec<u8> = (0..m).map(|i| u8::from(i % 2 == 0)).collect();
            let p_ts: Vec<i64> = (0..m)
                .map(|i| {
                    if p_has[i] != 0 {
                        l_ts[i] - 5_000
                    } else {
                        i64::NULL
                    }
                })
                .collect();
            let l_cols = [
                fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts),
                fixed_desc(SqlType::DOUBLE, &p_d),
                fixed_desc(SqlType::LONG, &p_l),
                fixed_desc(SqlType::TIMESTAMP_MICRO, &p_ts),
            ];

            let mut driver = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            unsafe {
                driver.begin(&side, &l_cols, m).unwrap();
                loop {
                    match driver.next(Some(&side), &mut out).unwrap() {
                        Progress::NotDone => {}
                        Progress::HasOutput => break,
                        other => panic!("unexpected progress: {other:?}"),
                    }
                }
            }

            let out_p0 =
                unsafe { std::slice::from_raw_parts(out.columns()[4].data as *const f64, m) };
            let out_p25 =
                unsafe { std::slice::from_raw_parts(out.columns()[5].data as *const f64, m) };
            let out_p50 =
                unsafe { std::slice::from_raw_parts(out.columns()[6].data as *const f64, m) };
            let out_p100 =
                unsafe { std::slice::from_raw_parts(out.columns()[7].data as *const f64, m) };
            let out_disc_d =
                unsafe { std::slice::from_raw_parts(out.columns()[8].data as *const f64, m) };
            let out_disc_l =
                unsafe { std::slice::from_raw_parts(out.columns()[9].data as *const i64, m) };
            let out_arr_unsorted = read_f64_arrays(&out.columns()[10], arr_ty, m, &alloc);
            let out_arr_empty = read_f64_arrays(&out.columns()[11], arr_ty, m, &alloc);

            for row in 0..m {
                let lo = r_ts.partition_point(|&x| x < l_ts[row] - before_span);
                let hi = r_ts.partition_point(|&x| x <= l_ts[row] + 30);
                let is_open = lo == hi || r_ts[lo] > l_ts[row] - before_span;
                let mut d_vals: Vec<f64> = Vec::new();
                let mut l_vals: Vec<i64> = Vec::new();
                if p_has[row] != 0 && is_open {
                    d_vals.push(p_d[row]);
                    l_vals.push(p_l[row]);
                }
                d_vals.extend_from_slice(&r_d[lo..hi]);
                l_vals.extend_from_slice(&r_l[lo..hi]);

                let exp_p0 = eval_oracle_f64(
                    Function::PercentileCont,
                    SqlType::DOUBLE,
                    &p0,
                    &d_vals,
                    &alloc,
                );
                let exp_p25 = eval_oracle_f64(
                    Function::PercentileCont,
                    SqlType::DOUBLE,
                    &p25,
                    &d_vals,
                    &alloc,
                );
                let exp_p50 = eval_oracle_f64(
                    Function::PercentileCont,
                    SqlType::DOUBLE,
                    &p50,
                    &d_vals,
                    &alloc,
                );
                let exp_p100 = eval_oracle_f64(
                    Function::PercentileCont,
                    SqlType::DOUBLE,
                    &p100,
                    &d_vals,
                    &alloc,
                );
                let exp_disc = eval_oracle_f64(
                    Function::PercentileDisc,
                    SqlType::DOUBLE,
                    &p75,
                    &d_vals,
                    &alloc,
                );
                let exp_arr_unsorted = eval_oracle_f64_array(
                    Function::PercentileCont,
                    SqlType::DOUBLE,
                    arr_ty,
                    &p_unsorted_arr,
                    &d_vals,
                    &alloc,
                );
                let exp_arr_empty = eval_oracle_f64_array(
                    Function::PercentileDisc,
                    SqlType::DOUBLE,
                    arr_ty,
                    &p_empty_arr,
                    &d_vals,
                    &alloc,
                );
                assert_opt_f64_vec_eq(
                    out_arr_unsorted[row].as_deref(),
                    exp_arr_unsorted.as_deref(),
                    &format!("percentile unsorted array row={row} before={before_span}"),
                );
                assert_opt_f64_vec_eq(
                    out_arr_empty[row].as_deref(),
                    exp_arr_empty.as_deref(),
                    &format!("percentile empty array row={row} before={before_span}"),
                );

                assert!(
                    same_f64_bits(out_p0[row], exp_p0),
                    "p0 mismatch row={row} before={before_span}: got={} exp={}",
                    out_p0[row],
                    exp_p0
                );
                assert!(
                    same_f64_bits(out_p25[row], exp_p25),
                    "p25 mismatch row={row}: got={} exp={}",
                    out_p25[row],
                    exp_p25
                );
                assert!(
                    same_f64_bits(out_p50[row], exp_p50),
                    "p50 mismatch row={row}: got={} exp={}",
                    out_p50[row],
                    exp_p50
                );
                assert!(
                    same_f64_bits(out_p100[row], exp_p100),
                    "p100 mismatch row={row}: got={} exp={}",
                    out_p100[row],
                    exp_p100
                );
                assert!(
                    same_f64_bits(out_disc_d[row], exp_disc),
                    "disc_d mismatch row={row}: got={} exp={}",
                    out_disc_d[row],
                    exp_disc
                );

                let mut valid_l: Vec<i64> =
                    l_vals.into_iter().filter(|&v| v != i64::NULL).collect();
                valid_l.sort_unstable();
                let exp_l = if valid_l.is_empty() {
                    i64::NULL
                } else {
                    let (idx, _) = Percentile::<i64, false>::place(0.5, valid_l.len());
                    valid_l[idx]
                };
                assert_eq!(out_disc_l[row], exp_l);
            }
        }
    }

    #[test]
    fn sliding_approx_percentile_matches_oracle_bit_for_bit_across_all_precisions_and_fallbacks() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0xA990_C501);

        const N: usize = 160;
        // Strictly ascending timestamps:
        // - 0..120: normal band (ts=10..=1200) including NaN, +/-Inf, 0.0, -0.0
        // - 120..122: near-subnormal band (ts=5000..=5010) exercising exp < half_bits + 2 fallback
        // - 122..124: >= 2^800 band (ts=10000..=10010) exercising >= FIRST_LOWEST fallback
        // - 124..126: wide-spread band (ts=15000..=15010) exercising spread fallback
        // - 126..160: second normal band (ts=20000..)
        let mut r_ts: Vec<i64> = Vec::with_capacity(N);
        let mut r_d: Vec<f64> = Vec::with_capacity(N);
        for i in 0..N {
            match i {
                0 => {
                    r_ts.push(10);
                    r_d.push(f64::NAN);
                }
                1 => {
                    r_ts.push(20);
                    r_d.push(f64::INFINITY);
                }
                2 => {
                    r_ts.push(30);
                    r_d.push(f64::NEG_INFINITY);
                }
                3 => {
                    r_ts.push(40);
                    r_d.push(0.0);
                }
                4 => {
                    r_ts.push(50);
                    r_d.push(-0.0);
                }
                i if i < 120 => {
                    r_ts.push((i as i64 + 1) * 10);
                    r_d.push(((rng.random_range(1u32..50_000)) as f64) / 100.0);
                }
                120 => {
                    r_ts.push(5_000);
                    r_d.push(f64::from_bits(18u64 << 52)); // 2^-1005: near-subnormal fallback at high prec
                }
                121 => {
                    r_ts.push(5_010);
                    r_d.push(f64::from_bits(19u64 << 52));
                }
                122 => {
                    r_ts.push(10_000);
                    r_d.push(f64::from_bits((1023 + 810) << 52)); // >= 2^800 -> fallback
                }
                123 => {
                    r_ts.push(10_010);
                    r_d.push(f64::from_bits((1023 + 812) << 52));
                }
                124 => {
                    r_ts.push(15_000);
                    r_d.push(1.0); // wide spread (> 58 - half_bits for precision >= 4) -> fallback
                }
                125 => {
                    r_ts.push(15_010);
                    r_d.push((1u64 << 44) as f64);
                }
                i => {
                    r_ts.push(20_000 + (i as i64) * 10);
                    r_d.push(((rng.random_range(1u32..50_000)) as f64) / 100.0);
                }
            }
        }
        let r_l: Vec<i64> = (0..N)
            .map(|i| match i % 10 {
                0 => i64::NULL,
                1 => 0,
                _ => rng.random_range(0i64..1_000_000),
            })
            .collect();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::DOUBLE), (2, SqlType::LONG)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // Check every precision 0..=5 for BOTH DOUBLE and LONG with p = 0.0, 0.5, 0.99, 1.0 and Prevailing::InLeft!
        for precision in 0..=5i64 {
            let p0 = [precision, 0, 0, 0.0f64.to_bits() as i64];
            let p50 = [precision, 0, 0, 0.5f64.to_bits() as i64];
            let p99 = [precision, 0, 0, 0.99f64.to_bits() as i64];
            let p100 = [precision, 0, 0, 1.0f64.to_bits() as i64];
            let calls = [
                WindowCall {
                    function: Function::ApproxPercentile,
                    args: &[0],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &p0,
                    position: 10,
                },
                WindowCall {
                    function: Function::ApproxPercentile,
                    args: &[0],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &p50,
                    position: 20,
                },
                WindowCall {
                    function: Function::ApproxPercentile,
                    args: &[0],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &p99,
                    position: 30,
                },
                WindowCall {
                    function: Function::ApproxPercentile,
                    args: &[1],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &p50,
                    position: 40,
                },
                WindowCall {
                    function: Function::ApproxPercentile,
                    args: &[1],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &p100,
                    position: 50,
                },
            ];
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Collected(Arc::clone(&right_spec)),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(240),
                        after: Reach::Constant(20),
                        prevailing: Prevailing::InLeft,
                    },
                    Some(PrevailingParts { time: 3, values: &[1, 2] }),
                    None,
                    &calls,
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let r_cols = [
                fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
                fixed_desc(SqlType::DOUBLE, &r_d),
                fixed_desc(SqlType::LONG, &r_l),
            ];
            let side = build_side(&right_spec, &spec, &r_cols, N, &alloc);

            let m = 80usize;
            let l_ts: Vec<i64> = (0..m)
                .map(|i| match i {
                    0 => -100,   // empty window
                    1 => 40,     // only NaN/Inf/0.0/-0.0
                    2 => 5_015,  // hits subnormal fallback
                    3 => 10_015, // hits >= 2^800 fallback
                    4 => 15_015, // hits wide spread fallback
                    _ => rng.random_range(0i64..1150),
                })
                .collect();
            let p_d: Vec<f64> = (0..m)
                .map(|i| match i {
                    2 => f64::from_bits(18u64 << 52),
                    3 => f64::from_bits((1023 + 811) << 52),
                    4 => 4.0,
                    _ => match i % 6 {
                        0 => f64::NAN,
                        1 => 0.0,
                        2 => -0.0,
                        _ => ((rng.random_range(1u32..5000)) as f64) / 100.0,
                    },
                })
                .collect();
            let p_l: Vec<i64> = (0..m)
                .map(|i| {
                    if i % 4 == 0 {
                        i64::NULL
                    } else {
                        rng.random_range(0i64..50_000)
                    }
                })
                .collect();
            let p_has: Vec<u8> = (0..m).map(|i| u8::from(i % 2 == 0)).collect();
            let p_ts: Vec<i64> = (0..m)
                .map(|i| {
                    if p_has[i] != 0 {
                        l_ts[i] - 5_000
                    } else {
                        i64::NULL
                    }
                })
                .collect();
            let l_cols = [
                fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts),
                fixed_desc(SqlType::DOUBLE, &p_d),
                fixed_desc(SqlType::LONG, &p_l),
                fixed_desc(SqlType::TIMESTAMP_MICRO, &p_ts),
            ];
            let mut driver = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            unsafe {
                driver.begin(&side, &l_cols, m).unwrap();
                loop {
                    match driver.next(Some(&side), &mut out).unwrap() {
                        Progress::NotDone => {}
                        Progress::HasOutput => break,
                        other => panic!("unexpected progress: {other:?}"),
                    }
                }
            }
            let out_d0 =
                unsafe { std::slice::from_raw_parts(out.columns()[4].data as *const f64, m) };
            let out_d50 =
                unsafe { std::slice::from_raw_parts(out.columns()[5].data as *const f64, m) };
            let out_d99 =
                unsafe { std::slice::from_raw_parts(out.columns()[6].data as *const f64, m) };
            let out_l50 =
                unsafe { std::slice::from_raw_parts(out.columns()[7].data as *const f64, m) };
            let out_l100 =
                unsafe { std::slice::from_raw_parts(out.columns()[8].data as *const f64, m) };

            for row in 0..m {
                let lo = r_ts.partition_point(|&x| x < l_ts[row] - 240);
                let hi = r_ts.partition_point(|&x| x <= l_ts[row] + 20);
                let is_open = lo == hi || r_ts[lo] > l_ts[row] - 240;
                let mut d_vals = Vec::new();
                let mut l_vals = Vec::new();
                if p_has[row] != 0 && is_open {
                    d_vals.push(p_d[row]);
                    l_vals.push(p_l[row]);
                }
                d_vals.extend_from_slice(&r_d[lo..hi]);
                l_vals.extend_from_slice(&r_l[lo..hi]);

                let exp_d0 = eval_oracle_f64(
                    Function::ApproxPercentile,
                    SqlType::DOUBLE,
                    &p0,
                    &d_vals,
                    &alloc,
                );
                let exp_d50 = eval_oracle_f64(
                    Function::ApproxPercentile,
                    SqlType::DOUBLE,
                    &p50,
                    &d_vals,
                    &alloc,
                );
                let exp_d99 = eval_oracle_f64(
                    Function::ApproxPercentile,
                    SqlType::DOUBLE,
                    &p99,
                    &d_vals,
                    &alloc,
                );
                let exp_l50 =
                    eval_oracle_i64_to_f64(Function::ApproxPercentile, &p50, &l_vals, &alloc);
                let exp_l100 =
                    eval_oracle_i64_to_f64(Function::ApproxPercentile, &p100, &l_vals, &alloc);

                assert!(
                    same_f64_bits(out_d0[row], exp_d0),
                    "precision={precision} d0 row={row}: got={} exp={}",
                    out_d0[row],
                    exp_d0
                );
                assert!(
                    same_f64_bits(out_d50[row], exp_d50),
                    "precision={precision} d50 row={row}: got={} exp={}",
                    out_d50[row],
                    exp_d50
                );
                assert!(
                    same_f64_bits(out_d99[row], exp_d99),
                    "precision={precision} d99 row={row}: got={} exp={}",
                    out_d99[row],
                    exp_d99
                );
                assert!(
                    same_f64_bits(out_l50[row], exp_l50),
                    "precision={precision} l50 row={row}: got={} exp={}",
                    out_l50[row],
                    exp_l50
                );
                assert!(
                    same_f64_bits(out_l100[row], exp_l100),
                    "precision={precision} l100 row={row}: got={} exp={}",
                    out_l100[row],
                    exp_l100
                );
            }
        }

        // Negative LONG value must emit earlier valid master rows first and then return query error.
        let neg_p50 = [2, 0, 0, 0.5f64.to_bits() as i64];
        let neg_calls = [WindowCall {
            function: Function::ApproxPercentile,
            args: &[1],
            condition: None,
            result: SqlType::DOUBLE,
            params: &neg_p50,
            position: 42,
        }];
        let neg_spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(10),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &neg_calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let neg_ts = [10i64, 20, 30, 40];
        let neg_d = [1.0f64; 4];
        let neg_l = [10i64, 20, -5, 40];
        let neg_r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &neg_ts),
            fixed_desc(SqlType::DOUBLE, &neg_d),
            fixed_desc(SqlType::LONG, &neg_l),
        ];
        let neg_side = build_side(&right_spec, &neg_spec, &neg_r_cols, 4, &alloc);
        let mut neg_driver = WindowDriver::new(Arc::clone(&neg_spec), &alloc).unwrap();
        let mut neg_out = RowBatch::new(&alloc);
        // Row 0 (ts=20) valid, Row 1 (ts=30) touches -5 -> must emit Row 0 then error!
        let neg_l_ts = [20i64, 30, 40];
        let neg_l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &neg_l_ts)];
        unsafe {
            neg_driver.begin(&neg_side, &neg_l_cols, 3).unwrap();
            loop {
                match neg_driver.next(Some(&neg_side), &mut neg_out).unwrap() {
                    Progress::NotDone => {}
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
            assert_eq!(neg_out.rows(), 1);
            let err = neg_driver.next(Some(&neg_side), &mut neg_out).unwrap_err();
            assert!(err.is_query());
            assert_eq!(err.position(), 42);
        }
    }

    #[test]
    fn sliding_preemption_budget_and_oom_zero_leaks() {
        // 1. Preemption on a 45,000-row window: every sliding engine yields >= 20 times at
        //    GROWING_WORK_BUDGET = 2,048 while touching O(N + M) instead of O(N * W).
        const RIGHT_ROWS: usize = 45_000;
        const MASTER_ROWS: usize = 64;
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG), (2, SqlType::DOUBLE)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let r_ts: Vec<i64> = (1..=RIGHT_ROWS as i64).map(|i| i * 10).collect();
        let r_l: Vec<i64> = (1..=RIGHT_ROWS as i64).map(|i| i % 2_000).collect();
        let r_d: Vec<f64> = (1..=RIGHT_ROWS as i64)
            .map(|i| (i % 5_000) as f64 + 1.0)
            .collect();
        let r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::LONG, &r_l),
            fixed_desc(SqlType::DOUBLE, &r_d),
        ];
        let l_ts: Vec<i64> = (0..MASTER_ROWS as i64)
            .map(|i| (RIGHT_ROWS as i64 - MASTER_ROWS as i64 + 1 + i) * 10)
            .collect();
        let l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts)];

        let p_cont = [0, 0, 0.5f64.to_bits() as i64];
        let p_approx = [2, 0, 0, 0.5f64.to_bits() as i64];
        let test_cases: [(&str, WindowCall); 3] = [
            (
                "CountDistinct",
                WindowCall {
                    function: Function::CountDistinct,
                    args: &[0],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 10,
                },
            ),
            (
                "PercentileCont",
                WindowCall {
                    function: Function::PercentileCont,
                    args: &[1],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &p_cont,
                    position: 20,
                },
            ),
            (
                "ApproxPercentile",
                WindowCall {
                    function: Function::ApproxPercentile,
                    args: &[1],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &p_approx,
                    position: 30,
                },
            ),
        ];

        for (name, call) in test_cases {
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Collected(Arc::clone(&right_spec)),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant((RIGHT_ROWS as i64) * 10),
                        after: Reach::Constant(0),
                        prevailing: Prevailing::Nowhere,
                    },
                    None,
                    None,
                    &[call],
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let side = build_side(&right_spec, &spec, &r_cols, RIGHT_ROWS, &alloc);
            let mut driver = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            let mut yields = 0usize;
            unsafe {
                driver.begin(&side, &l_cols, MASTER_ROWS).unwrap();
                loop {
                    match driver.next(Some(&side), &mut out).unwrap() {
                        Progress::NotDone => yields += 1,
                        Progress::HasOutput => break,
                        other => panic!("{name}: unexpected progress {other:?}"),
                    }
                }
            }
            assert_eq!(out.rows(), MASTER_ROWS);
            assert!(
                (20..=30).contains(&yields),
                "{name}: expected O(N+M) cooperative yields in 20..=30 for 45K rows, got {yields}"
            );
        }

        // 2. OOM breach test across sliding engines: fail cleanly with zero leaked bytes.
        let side_tas = TestAllocatorState::new();
        let side_alloc = side_tas.allocator();
        let side_right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG), (2, SqlType::DOUBLE)],
                },
                &side_alloc,
            )
            .unwrap(),
            side_alloc.clone(),
        )
        .unwrap();
        let small_n = 4_000usize;
        let sr_ts: Vec<i64> = (1..=small_n as i64).map(|i| i * 10).collect();
        let sr_l: Vec<i64> = (1..=small_n as i64).collect();
        let sr_d: Vec<f64> = (1..=small_n as i64).map(|i| i as f64).collect();
        let sr_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &sr_ts),
            fixed_desc(SqlType::LONG, &sr_l),
            fixed_desc(SqlType::DOUBLE, &sr_d),
        ];
        let sl_ts = [small_n as i64 * 10];
        let sl_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &sl_ts)];

        for (_, call) in test_cases {
            let side_spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Collected(Arc::clone(&side_right_spec)),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(small_n as i64 * 10),
                        after: Reach::Constant(0),
                        prevailing: Prevailing::Nowhere,
                    },
                    None,
                    None,
                    &[call],
                    &side_alloc,
                )
                .unwrap(),
                side_alloc.clone(),
            )
            .unwrap();
            let side = build_side(&side_right_spec, &side_spec, &sr_cols, small_n, &side_alloc);

            let oom_tas = TestAllocatorState::new().with_memory_tracker();
            let oom_alloc = oom_tas.allocator();
            let drv_spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Collected(Arc::clone(&side_right_spec)),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(small_n as i64 * 10),
                        after: Reach::Constant(0),
                        prevailing: Prevailing::Nowhere,
                    },
                    None,
                    None,
                    &[call],
                    &oom_alloc,
                )
                .unwrap(),
                oom_alloc.clone(),
            )
            .unwrap();
            {
                let mut drv = WindowDriver::new(Arc::clone(&drv_spec), &oom_alloc).unwrap();
                let mut out = RowBatch::new(&oom_alloc);
                // Restrict memory so inserting 4,000 unique items MUST trigger OOM.
                oom_tas.set_tracker_limit(oom_tas.tracker_used() + 8 * 1024);
                let res = unsafe {
                    drv.begin(&side, &sl_cols, 1).and_then(|()| loop {
                        match drv.next(Some(&side), &mut out)? {
                            Progress::NotDone => {}
                            Progress::HasOutput => break Ok(()),
                            other => panic!("unexpected progress: {other:?}"),
                        }
                    })
                };
                assert!(res.is_err(), "tight limit must trigger OOM");
            }
            drop(drv_spec);
            assert_eq!(oom_tas.rss_mem_used(), 0, "OOM breach must leak 0 bytes");
            assert_eq!(
                oom_tas.tracker_used(),
                0,
                "OOM breach must leak 0 tracker bytes"
            );
        }
    }

    fn read_f64_arrays(
        desc: &ColumnDesc,
        ty: SqlType,
        rows: usize,
        allocator: &QdbAllocator,
    ) -> Vec<Option<Vec<f64>>> {
        use crate::kernel::row_store::ColumnReader;
        let mut reader = ColumnReader::new(ty, allocator).unwrap();
        // SAFETY: `desc` points into the live `RowBatch` output column.
        unsafe { reader.read(desc, 0, rows, Tier::detect()).unwrap() };
        let views = reader.vector().values::<View>().unwrap();
        (0..rows)
            .map(|r| {
                // SAFETY: `views[r]` lives inside `reader` / `desc`.
                unsafe { array::Array::read(views[r], ty).unwrap() }.map(|arr| {
                    arr.contiguous()
                        .unwrap()
                        .iter()
                        .map(array::double)
                        .collect::<Vec<f64>>()
                })
            })
            .collect()
    }

    fn eval_oracle_f64_array(
        func: Function,
        arg_ty: SqlType,
        arr_ty: SqlType,
        params: &[i64],
        vals: &[f64],
        allocator: &QdbAllocator,
    ) -> Option<Vec<f64>> {
        let call = Call {
            function: func,
            args: &[arg_ty],
            result: arr_ty,
            params,
            allocator,
        };
        let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
        let mut state_buf = vec![0u64; agg.state_size().div_ceil(8).max(1)];
        let addr = [state_buf.as_mut_ptr() as u64];
        let mut heap = Heap::new(allocator.clone());
        let states = unsafe { States::new(&addr, 0) };
        let state = unsafe { State::at(addr[0] as *mut u8) };
        agg.init(states);
        if !vals.is_empty() {
            let mut vec = Vector::new(size_of::<f64>());
            unsafe { vec.borrow(vals.as_ptr().cast(), vals.len(), false) };
            agg.update_all(
                &[vec],
                crate::kernel::expr::vector::Sel::All(vals.len()),
                state,
                &mut heap,
            )
            .unwrap();
        }
        let mut out = OwnedVector::new(size_of::<View>(), allocator.clone());
        let mut errs = CellErrors::new(allocator.clone());
        agg.finish(states, &mut out, &mut heap, &mut errs).unwrap();
        assert!(errs.records().is_empty());
        let view = out.vector_mut().values::<View>().unwrap()[0];
        unsafe { array::Array::read(view, arr_ty).unwrap() }.map(|arr| {
            arr.contiguous()
                .unwrap()
                .iter()
                .map(array::double)
                .collect()
        })
    }

    fn eval_oracle_i64_array(
        func: Function,
        arr_ty: SqlType,
        params: &[i64],
        vals: &[i64],
        allocator: &QdbAllocator,
    ) -> Option<Vec<f64>> {
        let call = Call {
            function: func,
            args: &[SqlType::LONG],
            result: arr_ty,
            params,
            allocator,
        };
        let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
        let mut state_buf = vec![0u64; agg.state_size().div_ceil(8).max(1)];
        let addr = [state_buf.as_mut_ptr() as u64];
        let mut heap = Heap::new(allocator.clone());
        let states = unsafe { States::new(&addr, 0) };
        let state = unsafe { State::at(addr[0] as *mut u8) };
        agg.init(states);
        if !vals.is_empty() {
            let mut vec = Vector::new(size_of::<i64>());
            unsafe { vec.borrow(vals.as_ptr().cast(), vals.len(), false) };
            agg.update_all(
                &[vec],
                crate::kernel::expr::vector::Sel::All(vals.len()),
                state,
                &mut heap,
            )
            .unwrap();
        }
        let mut out = OwnedVector::new(size_of::<View>(), allocator.clone());
        let mut errs = CellErrors::new(allocator.clone());
        agg.finish(states, &mut out, &mut heap, &mut errs).unwrap();
        assert!(errs.records().is_empty());
        let view = out.vector_mut().values::<View>().unwrap()[0];
        unsafe { array::Array::read(view, arr_ty).unwrap() }.map(|arr| {
            arr.contiguous()
                .unwrap()
                .iter()
                .map(array::double)
                .collect()
        })
    }

    fn assert_opt_f64_vec_eq(got: Option<&[f64]>, exp: Option<&[f64]>, ctx: &str) {
        match (got, exp) {
            (None, None) => {}
            (Some(a), Some(b)) => {
                assert_eq!(a.len(), b.len(), "{ctx}: len mismatch {a:?} vs {b:?}");
                for (i, (&x, &y)) in a.iter().zip(b.iter()).enumerate() {
                    assert!(same_f64_bits(x, y), "{ctx}[{i}]: got={x} exp={y}");
                }
            }
            _ => panic!("{ctx}: nullability mismatch got={got:?} exp={exp:?}"),
        }
    }

    #[test]
    fn sliding_approx_arrays_fallback_preemption_negative_double_and_invalid_p() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let arr_ty = SqlType::double_array(1);

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::DOUBLE), (2, SqlType::LONG)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // 1. DOUBLE[] array oracle test for ApproxPercentile (DOUBLE + LONG, unsorted & empty arrays,
        //    empty window -> NULL, zero-only window -> [0.0, ...], fallback >= 2^800 window -> bit-exact).
        let p_unsorted = [
            3,
            0,
            1,
            0.99f64.to_bits() as i64,
            0.0f64.to_bits() as i64,
            0.5f64.to_bits() as i64,
        ];
        let p_empty = [2, 0, 1];
        let calls = [
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: None,
                result: arr_ty,
                params: &p_unsorted,
                position: 10,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: None,
                result: arr_ty,
                params: &p_empty,
                position: 20,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[1],
                condition: None,
                result: arr_ty,
                params: &p_unsorted,
                position: 30,
            },
        ];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(100),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let r_ts = [10i64, 20, 30, 500, 510, 520, 1_000, 1_010];
        let r_d = [
            0.0,
            -0.0,
            f64::NAN,
            10.5,
            25.25,
            100.75,
            f64::from_bits((1023 + 810) << 52),
            f64::from_bits((1023 + 812) << 52),
        ];
        let r_l = [0i64, i64::NULL, 0, 10, 50, 200, 1_000, 2_000];
        let r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::DOUBLE, &r_d),
            fixed_desc(SqlType::LONG, &r_l),
        ];
        let side = build_side(&right_spec, &spec, &r_cols, r_ts.len(), &alloc);
        let l_ts = [-50i64, 30, 520, 1_010];
        let l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts)];
        let mut drv = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut out = RowBatch::new(&alloc);
        unsafe {
            drv.begin(&side, &l_cols, l_ts.len()).unwrap();
            loop {
                match drv.next(Some(&side), &mut out).unwrap() {
                    Progress::NotDone => {}
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
        }
        let got_d_arr = read_f64_arrays(&out.columns()[1], arr_ty, l_ts.len(), &alloc);
        let got_d_empty = read_f64_arrays(&out.columns()[2], arr_ty, l_ts.len(), &alloc);
        let got_l_arr = read_f64_arrays(&out.columns()[3], arr_ty, l_ts.len(), &alloc);
        for (row, &t) in l_ts.iter().enumerate() {
            let lo = r_ts.partition_point(|&x| x < t - 100);
            let hi = r_ts.partition_point(|&x| x <= t);
            let exp_d = eval_oracle_f64_array(
                Function::ApproxPercentile,
                SqlType::DOUBLE,
                arr_ty,
                &p_unsorted,
                &r_d[lo..hi],
                &alloc,
            );
            let exp_e = eval_oracle_f64_array(
                Function::ApproxPercentile,
                SqlType::DOUBLE,
                arr_ty,
                &p_empty,
                &r_d[lo..hi],
                &alloc,
            );
            let exp_l = eval_oracle_i64_array(
                Function::ApproxPercentile,
                arr_ty,
                &p_unsorted,
                &r_l[lo..hi],
                &alloc,
            );
            assert_opt_f64_vec_eq(got_d_arr[row].as_deref(), exp_d.as_deref(), "approx d arr");
            assert_opt_f64_vec_eq(
                got_d_empty[row].as_deref(),
                exp_e.as_deref(),
                "approx empty arr",
            );
            assert_opt_f64_vec_eq(got_l_arr[row].as_deref(), exp_l.as_deref(), "approx l arr");
        }

        // 2. Wide-window `ApproxPercentile<f64>` fallback preemption test:
        //    20,000-row window containing values >= 2^800 forces `step_approx_fallback` on 4 master
        //    rows -> must yield cooperatively every GROWING_WORK_BUDGET (2,048) rows (>= 35 yields!).
        const BIG: usize = 20_000;
        let big_ts: Vec<i64> = (1..=BIG as i64).map(|i| i * 10).collect();
        let base_hi = f64::from_bits((1023 + 805) << 52);
        let big_d: Vec<f64> = (0..BIG)
            .map(|i| base_hi * (1.0 + (i % 100) as f64))
            .collect();
        let big_l = vec![0i64; BIG];
        let big_r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &big_ts),
            fixed_desc(SqlType::DOUBLE, &big_d),
            fixed_desc(SqlType::LONG, &big_l),
        ];
        let p50 = [2, 0, 0, 0.5f64.to_bits() as i64];
        let fb_calls = [WindowCall {
            function: Function::ApproxPercentile,
            args: &[0],
            condition: None,
            result: SqlType::DOUBLE,
            params: &p50,
            position: 10,
        }];
        let fb_spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(BIG as i64 * 10),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &fb_calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let fb_side = build_side(&right_spec, &fb_spec, &big_r_cols, BIG, &alloc);
        let fb_l_ts = [
            (BIG as i64 - 3) * 10,
            (BIG as i64 - 2) * 10,
            (BIG as i64 - 1) * 10,
            (BIG as i64) * 10,
        ];
        let fb_l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &fb_l_ts)];
        let mut fb_drv = WindowDriver::new(Arc::clone(&fb_spec), &alloc).unwrap();
        let mut fb_out = RowBatch::new(&alloc);
        let mut yields = 0usize;
        unsafe {
            fb_drv.begin(&fb_side, &fb_l_cols, fb_l_ts.len()).unwrap();
            loop {
                match fb_drv.next(Some(&fb_side), &mut fb_out).unwrap() {
                    Progress::NotDone => yields += 1,
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
        }
        assert!(
            yields >= 35,
            "chunked approx fallback must yield cooperatively every GROWING_WORK_BUDGET rows, got {yields}"
        );
        let got_fb =
            unsafe { std::slice::from_raw_parts(fb_out.columns()[1].data as *const f64, 4) };
        let exp_last = eval_oracle_f64(
            Function::ApproxPercentile,
            SqlType::DOUBLE,
            &p50,
            &big_d,
            &alloc,
        );
        assert!(same_f64_bits(got_fb[3], exp_last));

        // 3. Negative DOUBLE triggers `look_for_overflow`: emits row 0 first, then query error.
        let neg_d_ts = [10i64, 20, 30, 40];
        let neg_d_vals = [1.0, 2.0, -3.5, 4.0];
        let neg_d_l = [0i64; 4];
        let neg_d_r = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &neg_d_ts),
            fixed_desc(SqlType::DOUBLE, &neg_d_vals),
            fixed_desc(SqlType::LONG, &neg_d_l),
        ];
        let neg_spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(10),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &fb_calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let neg_side = build_side(&right_spec, &neg_spec, &neg_d_r, 4, &alloc);
        let mut neg_drv = WindowDriver::new(Arc::clone(&neg_spec), &alloc).unwrap();
        let mut neg_out = RowBatch::new(&alloc);
        let neg_l = [20i64, 30, 40];
        let neg_l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &neg_l)];
        unsafe {
            neg_drv.begin(&neg_side, &neg_l_cols, 3).unwrap();
            loop {
                match neg_drv.next(Some(&neg_side), &mut neg_out).unwrap() {
                    Progress::NotDone => {}
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
            assert_eq!(neg_out.rows(), 1);
            let err = neg_drv.next(Some(&neg_side), &mut neg_out).unwrap_err();
            assert!(err.is_query());
        }

        // 4. Invalid percentile (`p = 1.5`, `p = NaN`) returns `GrowingFast::new == None` and
        //    delegates to exact generic path emitting `CellErrors` on non-empty windows.
        for bad_bits in [1.5f64.to_bits() as i64, f64::NAN.to_bits() as i64] {
            let p_bad_cont = [77, 0, bad_bits];
            assert!(GrowingFast::new(
                Function::PercentileCont,
                &[0],
                &[SqlType::DOUBLE],
                SqlType::DOUBLE,
                &p_bad_cont,
                &alloc,
            )
            .unwrap()
            .is_none());
            let p_bad_approx = [2, 88, 0, bad_bits];
            assert!(GrowingFast::new(
                Function::ApproxPercentile,
                &[0],
                &[SqlType::DOUBLE],
                SqlType::DOUBLE,
                &p_bad_approx,
                &alloc,
            )
            .unwrap()
            .is_none());

            let bad_calls = [WindowCall {
                function: Function::PercentileCont,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p_bad_cont,
                position: 77,
            }];
            let bad_spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Collected(Arc::clone(&right_spec)),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(10),
                        after: Reach::Constant(0),
                        prevailing: Prevailing::Nowhere,
                    },
                    None,
                    None,
                    &bad_calls,
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let bad_side = build_side(&right_spec, &bad_spec, &neg_d_r, 4, &alloc);
            let mut bad_drv = WindowDriver::new(Arc::clone(&bad_spec), &alloc).unwrap();
            let mut bad_out = RowBatch::new(&alloc);
            let bad_l = [-10i64, 20];
            let bad_l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &bad_l)];
            unsafe {
                bad_drv.begin(&bad_side, &bad_l_cols, 2).unwrap();
                loop {
                    match bad_drv.next(Some(&bad_side), &mut bad_out).unwrap() {
                        Progress::NotDone => {}
                        Progress::HasOutput => break,
                        other => panic!("unexpected progress: {other:?}"),
                    }
                }
            }
            assert_eq!(bad_out.columns()[1].error_count, 1);
        }
    }

    #[test]
    fn sliding_single_call_carry_over_symbol_date_ts_in_side_cell_errors_and_map_load() {
        use crate::kernel::fixtures::{cell_error, Dictionary};

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        // 1. RefCountMap::insert at 75% load factor (12 occupied / 16 slots): inserting existing
        //    keys MUST NOT grow or trigger spurious OOM under 0 free headroom!
        {
            let mut map = RefCountMap::<i64>::new(&alloc);
            for k in 0..12i64 {
                map.insert(k).unwrap();
            }
            assert_eq!(map.capacity_slots(), 16);
            assert_eq!(map.distinct_count(), 12);
            let used = tas.tracker_used();
            tas.set_tracker_limit(used);
            for k in 0..12i64 {
                map.insert(k).unwrap();
            }
            assert_eq!(tas.tracker_used(), used);
            assert_eq!(map.capacity_slots(), 16);
            assert_eq!(map.distinct_count(), 12);
            tas.set_tracker_limit(64 << 20);
        }

        // 2. Single-call (`growing_count == 1`, `can_carry == true`) multi-batch test across:
        //    forward -> forward overlap -> backward overlap (`target.start < cur.start`) ->
        //    empty windows -> disjoint jump -> `Side::renew` + rebuild with new data!
        //    Covers VARCHAR (non-inline heap strings), STRING, SYMBOL, DATE, TIMESTAMP,
        //    PercentileCont(DOUBLE), and ApproxPercentile(DOUBLE), plus Prevailing::InSide!
        let sym_dict = Dictionary::new(
            vec![
                "alpha".encode_utf16().flat_map(u16::to_le_bytes).collect(),
                "beta".encode_utf16().flat_map(u16::to_le_bytes).collect(),
                "gamma".encode_utf16().flat_map(u16::to_le_bytes).collect(),
                "delta".encode_utf16().flat_map(u16::to_le_bytes).collect(),
            ],
            1,
        );
        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 7,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[
                        (1, SqlType::VARCHAR),
                        (2, SqlType::STRING),
                        (3, SqlType::SYMBOL),
                        (4, SqlType::DATE),
                        (5, SqlType::TIMESTAMP_MICRO),
                        (6, SqlType::DOUBLE),
                    ],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        const N: usize = 80;
        let make_data = |epoch: i64| {
            let r_ts: Vec<i64> = (1..=N as i64).map(|i| i * 10).collect();
            let vc_cells: Vec<Cell> = (0..N)
                .map(|i| {
                    if i % 9 == 0 {
                        None
                    } else {
                        Some(
                            format!("ep{epoch}_heap_vc_val_{}", (i + epoch as usize) % 11)
                                .into_bytes(),
                        )
                    }
                })
                .collect();
            let str_cells: Vec<Cell> = (0..N)
                .map(|i| {
                    if i % 8 == 0 {
                        None
                    } else {
                        let s = format!("ep{epoch}_heap_str_{}", (i + epoch as usize) % 9);
                        Some(s.encode_utf16().flat_map(u16::to_le_bytes).collect())
                    }
                })
                .collect();
            let r_sym: Vec<i32> = (0..N)
                .map(|i| {
                    if i % 7 == 0 {
                        i32::MIN
                    } else {
                        ((i + epoch as usize) % 4) as i32
                    }
                })
                .collect();
            let r_date: Vec<i64> = (0..N)
                .map(|i| {
                    if i % 6 == 0 {
                        i64::NULL
                    } else {
                        epoch * 100 + (i as i64 % 7)
                    }
                })
                .collect();
            let r_tscol: Vec<i64> = (0..N)
                .map(|i| {
                    if i % 5 == 0 {
                        i64::NULL
                    } else {
                        epoch * 1_000 + (i as i64 % 10)
                    }
                })
                .collect();
            let r_d: Vec<f64> = (0..N)
                .map(|i| {
                    if i % 10 == 0 {
                        f64::NAN
                    } else {
                        (epoch as f64 + 1.0) * 10.0 + (i % 13) as f64
                    }
                })
                .collect();
            (r_ts, vc_cells, str_cells, r_sym, r_date, r_tscol, r_d)
        };

        let p_cont = [0, 0, 0.5f64.to_bits() as i64];
        let p_approx = [2, 0, 0, 0.5f64.to_bits() as i64];
        let single_calls: [WindowCall; 7] = [
            WindowCall {
                function: Function::CountDistinct,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 10,
            },
            WindowCall {
                function: Function::CountDistinct,
                args: &[1],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 20,
            },
            WindowCall {
                function: Function::CountDistinct,
                args: &[2],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 30,
            },
            WindowCall {
                function: Function::CountDistinct,
                args: &[3],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 40,
            },
            WindowCall {
                function: Function::CountDistinct,
                args: &[4],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 50,
            },
            WindowCall {
                function: Function::PercentileCont,
                args: &[5],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p_cont,
                position: 60,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[5],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p_approx,
                position: 70,
            },
        ];

        // Sequence of batches exercising carry-over: forward -> forward overlap -> backward overlap
        // -> empty windows -> disjoint jump.
        let batches: [&[i64]; 5] = [
            &[150, 180, 220, 260],
            &[280, 320, 360], // forward overlap carry-over
            &[240, 200, 170], // backward overlap (`target.start < cur.start`)
            &[-100, -50],     // all-empty intermediate batch
            &[650, 700, 780], // disjoint jump
        ];

        for (call_idx, &call) in single_calls.iter().enumerate() {
            // Test with Prevailing::InSide!
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Collected(Arc::clone(&right_spec)),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(125),
                        after: Reach::Constant(15),
                        prevailing: Prevailing::InSide,
                    },
                    None,
                    None,
                    &[call],
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            assert_eq!(spec.growing_count(), 1);
            let mut side = Side::new(&right_spec, Some(&spec), N as u64, 1, &alloc).unwrap();
            let mut sd = SideDriver::new(&right_spec, Some(&spec), 0, &alloc).unwrap();
            let mut drv = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);

            // Run across 2 epochs using `Side::renew` to verify stale `TextKey` / `positions_id` invalidation!
            for epoch in 0..2i64 {
                if epoch > 0 {
                    let mut excess = Excess::new(usize::MAX);
                    sd.renew(&mut side, &mut excess);
                    side.renew(N as u64, 1, &mut excess).unwrap();
                }
                let (r_ts, vc_cells, str_cells, r_sym, r_date, r_tscol, r_d) = make_data(epoch);
                let vc_col = FixtureColumn::varchar(&vc_cells);
                let str_col = FixtureColumn::strings(&str_cells);
                let mut sym_desc = fixed_desc(SqlType::SYMBOL, &r_sym);
                sym_desc.symbols = sym_dict.address();
                let r_cols = [
                    fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
                    vc_col.desc(),
                    str_col.desc(),
                    sym_desc,
                    fixed_desc(SqlType::DATE, &r_date),
                    fixed_desc(SqlType::TIMESTAMP_MICRO, &r_tscol),
                    fixed_desc(SqlType::DOUBLE, &r_d),
                ];
                let syms = [0, 0, 0, sym_dict.address(), 0, 0, 0];
                unsafe {
                    sd.right
                        .push(&side.right, &r_cols, N, Tokens::From(0), &[0u8; 7])
                        .unwrap();
                }
                side.right.finish(&mut sd.right).unwrap();
                loop {
                    let tasks = unsafe { side.next_round(&syms) }.unwrap();
                    if tasks == 0 {
                        break;
                    }
                    for task in 0..tasks {
                        side.merge(&mut sd, task).unwrap();
                    }
                }

                for &l_ts in &batches {
                    let l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, l_ts)];
                    unsafe {
                        drv.begin(&side, &l_cols, l_ts.len()).unwrap();
                        loop {
                            match drv.next(Some(&side), &mut out).unwrap() {
                                Progress::NotDone => {}
                                Progress::HasOutput => break,
                                other => panic!("unexpected progress: {other:?}"),
                            }
                        }
                    }
                    for (row, &t) in l_ts.iter().enumerate() {
                        let start = t - 125;
                        let mut lo = r_ts.partition_point(|&x| x < start);
                        let hi = r_ts.partition_point(|&x| x <= t + 15);
                        if lo > 0 && (lo == N || r_ts[lo] > start) {
                            lo -= 1; // Prevailing::InSide open boundary
                        }
                        let hi = hi.max(lo);
                        match call_idx {
                            0 => {
                                let got = unsafe {
                                    std::slice::from_raw_parts(
                                        out.columns()[1].data as *const i64,
                                        l_ts.len(),
                                    )
                                }[row];
                                let exp: HashSet<&[u8]> = vc_cells[lo..hi]
                                    .iter()
                                    .filter_map(|c| c.as_deref())
                                    .collect();
                                assert_eq!(got, exp.len() as i64);
                            }
                            1 => {
                                let got = unsafe {
                                    std::slice::from_raw_parts(
                                        out.columns()[1].data as *const i64,
                                        l_ts.len(),
                                    )
                                }[row];
                                let exp: HashSet<&[u8]> = str_cells[lo..hi]
                                    .iter()
                                    .filter_map(|c| c.as_deref())
                                    .collect();
                                assert_eq!(got, exp.len() as i64);
                            }
                            2 => {
                                let got = unsafe {
                                    std::slice::from_raw_parts(
                                        out.columns()[1].data as *const i64,
                                        l_ts.len(),
                                    )
                                }[row];
                                let exp: HashSet<i32> = r_sym[lo..hi]
                                    .iter()
                                    .copied()
                                    .filter(|&v| v != i32::MIN)
                                    .collect();
                                assert_eq!(got, exp.len() as i64);
                            }
                            3 => {
                                let got = unsafe {
                                    std::slice::from_raw_parts(
                                        out.columns()[1].data as *const i64,
                                        l_ts.len(),
                                    )
                                }[row];
                                let exp: HashSet<i64> = r_date[lo..hi]
                                    .iter()
                                    .copied()
                                    .filter(|&v| v != i64::NULL)
                                    .collect();
                                assert_eq!(got, exp.len() as i64);
                            }
                            4 => {
                                let got = unsafe {
                                    std::slice::from_raw_parts(
                                        out.columns()[1].data as *const i64,
                                        l_ts.len(),
                                    )
                                }[row];
                                let exp: HashSet<i64> = r_tscol[lo..hi]
                                    .iter()
                                    .copied()
                                    .filter(|&v| v != i64::NULL)
                                    .collect();
                                assert_eq!(got, exp.len() as i64);
                            }
                            5 => {
                                let got = unsafe {
                                    std::slice::from_raw_parts(
                                        out.columns()[1].data as *const f64,
                                        l_ts.len(),
                                    )
                                }[row];
                                let exp = eval_oracle_f64(
                                    Function::PercentileCont,
                                    SqlType::DOUBLE,
                                    &p_cont,
                                    &r_d[lo..hi],
                                    &alloc,
                                );
                                assert!(same_f64_bits(got, exp));
                            }
                            _ => {
                                let got = unsafe {
                                    std::slice::from_raw_parts(
                                        out.columns()[1].data as *const f64,
                                        l_ts.len(),
                                    )
                                }[row];
                                let exp = eval_oracle_f64(
                                    Function::ApproxPercentile,
                                    SqlType::DOUBLE,
                                    &p_approx,
                                    &r_d[lo..hi],
                                    &alloc,
                                );
                                assert!(same_f64_bits(got, exp));
                            }
                        }
                    }
                }
            }
        }

        // 3. Right-side `CellErrors` with sliding `CountDistinct` + `PercentileCont`:
        //    Error at pos 3 truncates batch before the first left row reading pos 3; error at pos 0
        //    outside rows 0..2 does not affect rows 0..2.
        let ce_right = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG), (2, SqlType::DOUBLE)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let ce_calls = [
            WindowCall {
                function: Function::CountDistinct,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 10,
            },
            WindowCall {
                function: Function::PercentileCont,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p_cont,
                position: 20,
            },
        ];
        let ce_spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&ce_right)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(10),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &ce_calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let ce_ts = [10i64, 30, 40, 70];
        let ce_l = [1i64, 10, 20, 30];
        let ce_d = [1.0, 10.0, 20.0, 30.0];
        let err_payload = 42u64;
        let l_errs = [
            CellError {
                row: 0,
                data: &raw const err_payload as u64,
                data_size: 8,
                ..cell_error(11)
            },
            CellError {
                row: 3,
                data: &raw const err_payload as u64,
                data_size: 8,
                ..cell_error(22)
            },
        ];
        let mut l_desc = fixed_desc(SqlType::LONG, &ce_l);
        l_desc.errors = l_errs.as_ptr() as u64;
        l_desc.error_count = l_errs.len() as u64;
        let ce_r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &ce_ts),
            l_desc,
            fixed_desc(SqlType::DOUBLE, &ce_d),
        ];
        let ce_side = build_side(&ce_right, &ce_spec, &ce_r_cols, 4, &alloc);
        let ce_l_ts = [40i64, 70];
        let ce_l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &ce_l_ts)];
        let mut ce_drv = WindowDriver::new(Arc::clone(&ce_spec), &alloc).unwrap();
        let mut ce_out = RowBatch::new(&alloc);
        unsafe {
            ce_drv.begin(&ce_side, &ce_l_cols, 2).unwrap();
            loop {
                match ce_drv.next(Some(&ce_side), &mut ce_out).unwrap() {
                    Progress::NotDone => {}
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
            assert_eq!(ce_out.rows(), 1);
            assert_eq!(
                std::slice::from_raw_parts(ce_out.columns()[1].data as *const i64, 1)[0],
                2
            );
            assert_eq!(
                std::slice::from_raw_parts(ce_out.columns()[2].data as *const f64, 1)[0],
                15.0
            );
            assert_eq!(
                ce_drv.next(Some(&ce_side), &mut ce_out).unwrap(),
                Progress::Failed
            );
        }
    }
}
