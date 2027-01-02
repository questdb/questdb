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

//! `approx_count_distinct`: HyperLogLog++ sketches, after S. Heule, M. Nunkesser, A. Hall,
//! "HyperLogLog in Practice".
//!
//! A sketch starts as the set of the registers that have a value, at a higher precision,
//! and becomes one byte per register before the set takes more memory than those.
//!
//! A batch hashes its values first, a loop of vector code, and then goes to the registers
//! row by row. By the estimate of `llvm-mca` the hash of a LONG takes 34 instructions by
//! itself, 18 with AVX2, which puts 64-bit products together from three, and 3.4 with
//! AVX-512, which has them.

use crate::kernel::agg::fold::{argument, each_pair, gather, Column};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::hll_bias::{BIASES, RAW_ESTIMATES, THRESHOLDS};
use crate::kernel::agg::runs::count;
use crate::kernel::agg::sets::{Block, Set, Slot, NEAR_BYTES};
use crate::kernel::agg::types::{numbers, Ipv4, Nullable};
use crate::kernel::agg::{Aggregate, Finish, Groups, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::vmath;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::simd::cmp::{SimdOrd, SimdPartialEq};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::Simd;

const MIN_PRECISION: u32 = 4;
const MAX_PRECISION: u32 = 18;
/// The precision of the registers in a set.
const SET_PRECISION: u32 = 25;

/// A value that a sketch hashes, `Hash.murmur3ToLong` of Java.
pub trait Hashed: Nullable + Send + Sync {
    fn hash(self) -> u64;

    /// Hashes `values` into `out` (`out.len() == values.len()`) using 8-lane SIMD Murmur3.
    fn hash_batch(values: &[Self], out: &mut [u64]);
}

impl Hashed for i64 {
    #[inline(always)]
    fn hash(self) -> u64 {
        murmur3(self as u64, 8)
    }

    #[inline(always)]
    fn hash_batch(values: &[Self], out: &mut [u64]) {
        let (v_chunks, v_tail) = values.as_chunks::<8>();
        let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
        for (vc, oc) in v_chunks.iter().zip(o_chunks.iter_mut()) {
            let keys = Simd::<i64, 8>::from_array(*vc).cast::<u64>();
            *oc = murmur3_lanes(keys, 8);
        }
        for (o, &v) in o_tail.iter_mut().zip(v_tail) {
            *o = v.hash();
        }
    }
}

impl Hashed for i32 {
    #[inline(always)]
    fn hash(self) -> u64 {
        murmur3(self as u32 as u64, 4)
    }

    #[inline(always)]
    fn hash_batch(values: &[Self], out: &mut [u64]) {
        let (v_chunks, v_tail) = values.as_chunks::<8>();
        let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
        for (vc, oc) in v_chunks.iter().zip(o_chunks.iter_mut()) {
            let keys = Simd::<i32, 8>::from_array(*vc).cast::<u32>().cast::<u64>();
            *oc = murmur3_lanes(keys, 4);
        }
        for (o, &v) in o_tail.iter_mut().zip(v_tail) {
            *o = v.hash();
        }
    }
}

impl Hashed for Ipv4 {
    #[inline(always)]
    fn hash(self) -> u64 {
        murmur3(self.0 as u64, 4)
    }

    #[inline(always)]
    fn hash_batch(values: &[Self], out: &mut [u64]) {
        let raw = numbers(values);
        let (v_chunks, v_tail) = raw.as_chunks::<8>();
        let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
        for (vc, oc) in v_chunks.iter().zip(o_chunks.iter_mut()) {
            let keys = Simd::<u32, 8>::from_array(*vc).cast::<u64>();
            *oc = murmur3_lanes(keys, 4);
        }
        for (o, &v) in o_tail.iter_mut().zip(v_tail) {
            *o = murmur3(v as u64, 4);
        }
    }
}

/// 8-lane SIMD MurmurHash3_x64_128 first half, bit-identical to [`murmur3`].
#[inline(always)]
fn murmur3_lanes(keys: Simd<u64, 8>, size: u64) -> [u64; 8] {
    const SEED: u64 = 95_967;
    let c1 = Simd::splat(0x87c3_7b91_1142_53d5u64);
    let c2 = Simd::splat(0x4cf5_ad43_2745_937fu64);
    let f1 = Simd::splat(0xff51_afd7_ed55_8ccdu64);
    let f2 = Simd::splat(0xc4ce_b9fe_1a85_ec53u64);
    let seed_sz = Simd::splat(SEED ^ size);
    let s31 = Simd::splat(31u64);
    let s33 = Simd::splat(33u64);

    let k = keys * c1;
    let k = ((k << s31) | (k >> s33)) * c2;
    let mut first = seed_sz ^ k;
    let mut second = seed_sz;
    first += second;
    second += first;

    first ^= first >> s33;
    first *= f1;
    first ^= first >> s33;
    first *= f2;
    first ^= first >> s33;

    second ^= second >> s33;
    second *= f1;
    second ^= second >> s33;
    second *= f2;
    second ^= second >> s33;

    (first + second).to_array()
}

/// The first half of MurmurHash3_x64_128 of a key of `size` bytes, up to 8.
#[inline(always)]
fn murmur3(key: u64, size: u64) -> u64 {
    const SEED: u64 = 95_967;
    let mixed = key
        .wrapping_mul(0x87c3_7b91_1142_53d5)
        .rotate_left(31)
        .wrapping_mul(0x4cf5_ad43_2745_937f);
    let (first, second) = (SEED ^ mixed ^ size, SEED ^ size);
    let first = first.wrapping_add(second);
    let second = second.wrapping_add(first);
    let finish = |hash: u64| {
        let hash = (hash ^ hash >> 33).wrapping_mul(0xff51_afd7_ed55_8ccd);
        let hash = (hash ^ hash >> 33).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        hash ^ hash >> 33
    };
    finish(first).wrapping_add(finish(second))
}

/// A register of a set: its index at [`SET_PRECISION`], and in the low 7 bits its value.
///
/// The lowest bit is 0 when the bits of the hash between the two precisions are, and the
/// others are then the value of the register. Else all 7 bits are set, and the index has
/// the value. So of two entries of a register the smaller one has the higher value.
#[derive(Copy, Clone)]
#[repr(transparent)]
struct Entry(u32);

impl Slot for Entry {
    const FREE: Self = Self(0);

    #[inline(always)]
    fn is_free(&self) -> bool {
        self.0 == 0
    }

    /// The index has the first bits of a hash.
    #[inline(always)]
    fn hash(&self) -> u64 {
        (self.0 >> 7) as u64
    }

    #[inline(always)]
    fn is_same(&self, other: &Self) -> bool {
        self.0 >> 7 == other.0 >> 7 && self.is_free() == other.is_free()
    }

    #[inline(always)]
    fn combine(&mut self, other: &Self) {
        self.0 = self.0.min(other.0);
    }
}

/// The sketch of a group.
#[derive(Copy, Clone)]
#[repr(C)]
struct Sketch {
    /// The registers of the set, or [`Sketch::DENSE`].
    count: usize,
    /// The table of the set, or the registers.
    block: u64,
}

impl Sketch {
    const DENSE: usize = usize::MAX;
    const EMPTY: Self = Self { count: 0, block: 0 };

    #[inline(always)]
    fn set(self) -> Set<Entry> {
        Set {
            count: self.count,
            table: Block::of_word(self.block),
        }
    }

    fn of_set(set: Set<Entry>) -> Self {
        Self { count: set.count, block: set.table.word() }
    }

    #[inline(always)]
    fn is_dense(self) -> bool {
        self.count == Self::DENSE
    }

    #[inline(always)]
    fn registers(self) -> *mut u8 {
        Block::<u8>::of_word(self.block).values()
    }
}

/// `approx_count_distinct` of the values of type `T`.
pub struct ApproxCountDistinct<T> {
    tier: Tier,
    precision: u32,
    /// The registers from which on a set is no longer smaller.
    max_set: usize,
    values: PhantomData<T>,
}

impl<T: Hashed> ApproxCountDistinct<T> {
    pub fn new(precision: i64, tier: Tier) -> KernelResult<Self> {
        if !(MIN_PRECISION as i64..=MAX_PRECISION as i64).contains(&precision) {
            return Err(KernelError::invalid(format!(
                "a sketch of 2^{precision} registers"
            )));
        }
        // the bytes of the headers of the two forms in the row-by-row engine, whose sketches
        // change their form with the same value
        const DENSE_HEADER: usize = 9;
        const SET_HEADER: usize = 24;
        let size = (1usize << precision) + DENSE_HEADER;
        Ok(Self {
            tier,
            precision: precision as u32,
            max_set: size.saturating_sub(SET_HEADER) / size_of::<Entry>(),
            values: PhantomData,
        })
    }

    fn add<const IS_ONE: bool>(
        &self,
        args: &[Vector],
        sel: Sel,
        groups: impl Groups,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::of(argument(args, 0)?, sel)?;
        let task = AddValues::<T, _, IS_ONE> { kernel: self, values, sel, groups, heap };
        dispatch(self.tier, task)
    }

    fn registers(&self) -> usize {
        1 << self.precision
    }

    /// Hints the CPU to load what a hash changes of `sketch`.
    #[inline(always)]
    fn prefetch(&self, sketch: Sketch, hash: u64, seed: u64) {
        if sketch.is_dense() {
            prefetch_read(sketch.registers().wrapping_add(self.register(hash).0));
        } else {
            prefetch_read(sketch.set().bucket(self.entry(hash).hash_seeded(seed)));
        }
    }

    /// The register of a hash and the value it has there: one more than the zeros in front
    /// of the bits that follow the index.
    #[inline(always)]
    fn register(&self, hash: u64) -> (usize, u8) {
        let guard = 1 << (self.precision - 1);
        let zeros = (hash << self.precision | guard).leading_zeros();
        ((hash >> (64 - self.precision)) as usize, zeros as u8 + 1)
    }

    #[inline(always)]
    fn entry(&self, hash: u64) -> Entry {
        let index = (hash >> (64 - SET_PRECISION)) as u32;
        // the bits between the two precisions
        let between = (index << (32 - SET_PRECISION)) << self.precision;
        let value = match between {
            0 => (self.register(hash).1 as u32) << 1,
            _ => 0x7F,
        };
        Entry(index << 7 | value)
    }

    /// The register of an entry and its value.
    #[inline(always)]
    fn decode(&self, Entry(entry): Entry) -> (usize, u8) {
        let value = match entry & 1 {
            0 => entry >> 1 & 0x3F,
            _ => (entry << self.precision).leading_zeros() + 1,
        };
        ((entry >> (32 - self.precision)) as usize, value as u8)
    }

    /// Raises the register `index` of a dense sketch to `value`.
    #[inline(always)]
    fn raise(&self, sketch: Sketch, (index, value): (usize, u8)) {
        debug_assert!(index < self.registers());
        // SAFETY: a dense sketch has as many registers as an index has values.
        unsafe {
            let register = sketch.registers().add(index);
            *register = (*register).max(value);
        }
    }

    /// Adds a hash to a sketch that is not dense.
    #[inline(always)]
    fn add_to_set(&self, sketch: Sketch, hash: u64, heap: &mut Heap) -> KernelResult<Sketch> {
        if self.max_set == 0 {
            let sketch = self.dense(Set::EMPTY, heap)?;
            self.raise(sketch, self.register(hash));
            return Ok(sketch);
        }
        let entry = self.entry(hash);
        let mut set = sketch.set();
        set.add::<true>(&entry, entry.hash_seeded(heap.hash_seed()), heap)?;
        self.settle(set, heap)
    }

    /// The sketch of `set`, dense when it is too large.
    #[inline(always)]
    fn settle(&self, set: Set<Entry>, heap: &mut Heap) -> KernelResult<Sketch> {
        match set.count >= self.max_set {
            true => self.dense(set, heap),
            false => Ok(Sketch::of_set(set)),
        }
    }

    #[cold]
    fn dense(&self, set: Set<Entry>, heap: &mut Heap) -> KernelResult<Sketch> {
        let registers = Block::<u8>::allocate(self.registers(), heap)?;
        // SAFETY: the block has as many bytes.
        unsafe { registers.values().write_bytes(0, self.registers()) };
        let sketch = Sketch { count: Sketch::DENSE, block: registers.word() };
        self.raise_all(sketch, set, heap);
        Ok(sketch)
    }

    /// Adds the registers of `set` to a dense sketch.
    fn raise_all(&self, sketch: Sketch, set: Set<Entry>, heap: &mut Heap) {
        for &entry in set.iter() {
            self.raise(sketch, self.decode(entry));
        }
        set.table.free(heap);
    }

    fn merge_one(&self, sketch: Sketch, other: Sketch, heap: &mut Heap) -> KernelResult<Sketch> {
        match (sketch.is_dense(), other.is_dense()) {
            (true, true) => {
                let len = self.registers();
                // SAFETY: these are the registers of two groups.
                let (into, from) = unsafe {
                    (
                        std::slice::from_raw_parts_mut(sketch.registers(), len),
                        std::slice::from_raw_parts(other.registers(), len),
                    )
                };
                dispatch(self.tier, Raise { into, from });
                Block::<u8>::of_word(other.block).free(heap);
                Ok(sketch)
            }
            (true, false) => {
                self.raise_all(sketch, other.set(), heap);
                Ok(sketch)
            }
            (false, true) => {
                if heap.reown_on_merge {
                    let len = self.registers();
                    let registers = Block::<u8>::allocate(len, heap)?;
                    // SAFETY: both register buffers hold `len` bytes.
                    unsafe {
                        std::ptr::copy_nonoverlapping(other.registers(), registers.values(), len);
                    }
                    let copy = Sketch { count: Sketch::DENSE, block: registers.word() };
                    self.raise_all(copy, sketch.set(), heap);
                    Block::<u8>::of_word(other.block).free(heap);
                    Ok(copy)
                } else {
                    self.raise_all(other, sketch.set(), heap);
                    Ok(other)
                }
            }
            (false, false) => {
                let set = sketch.set().merge(other.set(), heap)?;
                self.settle(set, heap)
            }
        }
    }

    #[inline(always)]
    fn estimate<S: IsaSimd>(&self, simd: S, sketch: Sketch) -> i64 {
        if !sketch.is_dense() {
            let total = (1 << SET_PRECISION) as f64;
            return round(total * log(total / (total - sketch.count as f64)));
        }
        let len = self.registers();
        // SAFETY: a dense sketch has as many registers.
        let registers = unsafe { std::slice::from_raw_parts(sketch.registers(), len) };
        let (sum, zeros) = powers(simd, registers);
        let count = len as f64;
        let index = (self.precision - MIN_PRECISION) as usize;
        if zeros > 0 {
            // the balls in bins of which as many stay empty
            let estimate = count * log(count / zeros as f64);
            if THRESHOLDS.get(index).is_some_and(|&most| estimate < most) {
                return round(estimate);
            }
        }
        let alpha = match len {
            16 => 0.673,
            32 => 0.697,
            64 => 0.709,
            _ => 0.7213 / (1.0 + 1.079 / count),
        };
        let raw = alpha * count * count * (1.0 / sum);
        round(match raw <= 5.0 * count {
            true => raw - bias(index, raw),
            false => raw,
        })
    }
}

/// Raises each register to the one of another sketch.
struct Raise<'a> {
    into: &'a mut [u8],
    from: &'a [u8],
}

impl SimdTask for Raise<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let len = self.into.len().min(self.from.len());
        let into_ptr = self.into.as_mut_ptr();
        let from_ptr = self.from.as_ptr();
        let mut i = 0usize;
        while i + 64 <= len {
            // SAFETY: `i + 64 <= len <= self.into.len().min(self.from.len())`.
            unsafe {
                let a = into_ptr.add(i).cast::<Simd<u8, 64>>().read_unaligned();
                let b = from_ptr.add(i).cast::<Simd<u8, 64>>().read_unaligned();
                into_ptr
                    .add(i)
                    .cast::<Simd<u8, 64>>()
                    .write_unaligned(a.simd_max(b));
            }
            i += 64;
        }
        while i + 16 <= len {
            // SAFETY: `i + 16 <= len`.
            unsafe {
                let a = into_ptr.add(i).cast::<Simd<u8, 16>>().read_unaligned();
                let b = from_ptr.add(i).cast::<Simd<u8, 16>>().read_unaligned();
                into_ptr
                    .add(i)
                    .cast::<Simd<u8, 16>>()
                    .write_unaligned(a.simd_max(b));
            }
            i += 16;
        }
        while i < len {
            // SAFETY: `i < len`.
            unsafe {
                let dst = into_ptr.add(i);
                *dst = (*dst).max(*from_ptr.add(i));
            }
            i += 1;
        }
    }
}

/// The sum of 2^-register over all registers, and how many of them are 0.
#[inline(always)]
fn powers<S: IsaSimd>(simd: S, registers: &[u8]) -> (f64, i64) {
    // there are at least 16 registers, a power of two. The sum is exact, so the order does
    // not matter
    let mut sums = Simd::<f64, 8>::splat(0.0);
    for registers in registers.as_chunks::<8>().0 {
        let exponents = Simd::splat(1023) - Simd::from_array(*registers).cast::<u64>();
        sums += Simd::<f64, 8>::from_bits(exponents << Simd::splat(52));
    }
    let zeros = count(
        simd,
        registers,
        1,
        #[inline(always)]
        |registers: Simd<u8, 64>| registers.simd_eq(Simd::splat(0)),
    );
    (sums.reduce_sum(), zeros)
}

/// `StrictMath.log`.
#[inline(always)]
fn log(value: f64) -> f64 {
    vmath::log(Simd::splat(value))[0]
}

/// Writes the estimate of each sketch.
struct Estimates<'a, T> {
    kernel: &'a ApproxCountDistinct<T>,
    states: States<'a>,
    out: &'a mut [i64],
}

impl<T: Hashed> SimdTask for Estimates<'_, T> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) {
        for (state, out) in self.states.iter().zip(self.out) {
            *out = self.kernel.estimate(simd, state.read());
        }
    }
}

/// Adds the values of a batch to the sketches of their groups.
struct AddValues<'a, T, G, const IS_ONE: bool> {
    kernel: &'a ApproxCountDistinct<T>,
    values: Column<'a, T>,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
}

/// The rows that hash together.
const ROWS: usize = 256;

impl<T: Hashed, G: Groups, const IS_ONE: bool> SimdTask for AddValues<'_, T, G, IS_ONE> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { kernel, values, sel, groups, heap } = self;
        groups.check(sel.len())?;
        if sel.is_empty() {
            return Ok(());
        }
        // SAFETY: the rows of the selection are those of the check.
        let state_of = #[inline(always)]
        |index: usize| unsafe { groups.state(index) };
        let is_far = !IS_ONE && groups.is_far();
        let mut batch = [const { MaybeUninit::<T>::uninit() }; ROWS];
        let mut hashes = [0; ROWS];
        let single_state = if IS_ONE { Some(state_of(0)) } else { None };
        let mut single_sketch = single_state.map(State::read::<Sketch>);
        let prec = kernel.precision;
        let shift = 64 - prec;
        let guard = 1u64 << (prec - 1);

        for from in (0..sel.len()).step_by(ROWS) {
            let count = (sel.len() - from).min(ROWS);
            let dense = match sel {
                Sel::All(_) => values.dense().and_then(|all| all.get(from..from + count)),
                Sel::Rows(_) => None,
            };
            let batch = match dense {
                Some(slice) => slice,
                None => gather(
                    &values,
                    sel,
                    from,
                    batch.get_mut(..count).unwrap_or_default(),
                ),
            };
            if is_far {
                groups.prefetch(from..from + count);
            }
            let hashes = hashes.get_mut(..count).unwrap_or_default();
            T::hash_batch(batch, hashes);

            if IS_ONE {
                let (Some(state), Some(sketch)) = (single_state, single_sketch.as_mut()) else {
                    continue;
                };
                if sketch.is_dense() {
                    let regs = sketch.registers();
                    for (value, &hash) in batch.iter().zip(&*hashes) {
                        if value.is_null() {
                            continue;
                        }
                        let idx = (hash >> shift) as usize;
                        let val = (hash << prec | guard).leading_zeros() as u8 + 1;
                        // SAFETY: `idx < kernel.registers()`, valid for `regs`.
                        unsafe {
                            let r = regs.add(idx);
                            *r = (*r).max(val);
                        }
                    }
                } else {
                    for (value, &hash) in batch.iter().zip(&*hashes) {
                        if value.is_null() {
                            continue;
                        }
                        if sketch.is_dense() {
                            kernel.raise(*sketch, kernel.register(hash));
                        } else {
                            *sketch = kernel.add_to_set(*sketch, hash, heap)?;
                            state.write(*sketch);
                        }
                    }
                }
                continue;
            }

            if is_far || heap.allocated() > NEAR_BYTES {
                let seed = heap.hash_seed();
                for (index, &hash) in hashes.iter().enumerate() {
                    kernel.prefetch(state_of(from + index).read(), hash, seed);
                }
            }
            for (index, (value, &hash)) in batch.iter().zip(&*hashes).enumerate() {
                if value.is_null() {
                    continue;
                }
                let state = state_of(from + index);
                let sketch: Sketch = state.read();
                if sketch.is_dense() {
                    kernel.raise(sketch, kernel.register(hash));
                } else {
                    state.write(kernel.add_to_set(sketch, hash, heap)?);
                }
            }
        }
        Ok(())
    }
}

/// `Math.round`: halves go up.
fn round(value: f64) -> i64 {
    let floor = value.floor();
    floor as i64 + (value - floor >= 0.5) as i64
}

/// How much too high the raw estimate `raw` is on average: the mean of the biases of the 6
/// nearest estimates in the table at `index`.
fn bias(index: usize, raw: f64) -> f64 {
    const NEAREST: usize = 6;
    let (Some(estimates), Some(biases)) = (RAW_ESTIMATES.get(index), BIASES.get(index)) else {
        return 0.0;
    };
    // the last estimate that is not above, then the nearest ones on both sides
    let above = estimates.partition_point(|&estimate| estimate <= raw);
    let mut from = above.saturating_sub(1);
    let mut to = from + 1;
    while to - from < NEAREST {
        let left = from.checked_sub(1).and_then(|left| estimates.get(left));
        match (left, estimates.get(to)) {
            (Some(left), Some(right)) if raw - left < right - raw => from -= 1,
            (Some(_), None) => from -= 1,
            _ => to += 1,
        }
    }
    biases.get(from..to).unwrap_or_default().iter().sum::<f64>() / NEAREST as f64
}

impl<T: Hashed> Aggregate for ApproxCountDistinct<T> {
    fn state_size(&self) -> usize {
        size_of::<Sketch>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn is_morsel_ordered(&self) -> bool {
        false
    }

    fn init(&self, states: States) {
        states.iter().for_each(|state| state.write(Sketch::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add::<false>(args, sel, states, heap)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add::<true>(args, sel, state, heap)
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            into.write(self.merge_one(into.read(), from.read(), heap)?);
            Ok(())
        })
    }
}

impl<T: Hashed> Finish for ApproxCountDistinct<T> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let out = out.dense::<i64>(states.len())?;
        dispatch(self.tier, Estimates { kernel: self, states, out });
        Ok(())
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn hll_simd_raise_and_murmur3_lanes_match_scalar_all_tiers() {
        // 1. `Raise` SIMD max across 16B, 32B, 64B, 128B, 16384B + non-aligned sizes.
        for &len in &[16usize, 32, 48, 64, 80, 128, 256, 1_024, 16_384] {
            let init_a: Vec<u8> = (0..len).map(|i| ((i * 37 + 11) % 64) as u8).collect();
            let b: Vec<u8> = (0..len).map(|i| ((i * 53 + 7) % 64) as u8).collect();
            let expected: Vec<u8> = init_a.iter().zip(&b).map(|(&x, &y)| x.max(y)).collect();
            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else {
                    continue;
                };
                let mut a = init_a.clone();
                dispatch(tier, Raise { into: &mut a, from: &b });
                assert_eq!(a, expected, "Raise mismatch isa={isa:?} len={len}");
            }
        }

        // 2. `Hashed::hash_batch` bit-exact vs scalar `Hashed::hash` for i64, i32, Ipv4.
        struct CheckHashBatch<'a, T>(&'a [T], &'a mut [u64]);
        impl<T: Hashed> SimdTask for CheckHashBatch<'_, T> {
            type Output = ();
            #[inline(always)]
            fn run<S: IsaSimd>(self, _simd: S) {
                T::hash_batch(self.0, self.1);
            }
        }

        for &len in &[0usize, 1, 7, 8, 9, 15, 16, 17, 65] {
            let v64: Vec<i64> = (0..len)
                .map(|i| match i {
                    0 => i64::MIN,
                    1 => i64::MIN + 1,
                    2 => -1,
                    3 => 0,
                    4 => i64::MAX,
                    _ => (i as i64).wrapping_mul(0x1234_5678_9ABC_DEF1),
                })
                .collect();
            let exp64: Vec<u64> = v64.iter().map(|&x| x.hash()).collect();

            let v32: Vec<i32> = (0..len)
                .map(|i| match i {
                    0 => i32::MIN,
                    1 => -1,
                    2 => 0,
                    3 => i32::MAX,
                    _ => (i as i32).wrapping_mul(0x1234_5679),
                })
                .collect();
            let exp32: Vec<u64> = v32.iter().map(|&x| x.hash()).collect();

            let vip: Vec<Ipv4> = v32.iter().map(|&x| Ipv4(x as u32)).collect();
            let expip: Vec<u64> = vip.iter().map(|&x| x.hash()).collect();

            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else {
                    continue;
                };
                let mut out64 = vec![0u64; len];
                dispatch(tier, CheckHashBatch(&v64, &mut out64));
                assert_eq!(out64, exp64, "i64 hash_batch isa={isa:?} len={len}");

                let mut out32 = vec![0u64; len];
                dispatch(tier, CheckHashBatch(&v32, &mut out32));
                assert_eq!(out32, exp32, "i32 hash_batch isa={isa:?} len={len}");

                let mut outip = vec![0u64; len];
                dispatch(tier, CheckHashBatch(&vip, &mut outip));
                assert_eq!(outip, expip, "Ipv4 hash_batch isa={isa:?} len={len}");
            }
        }
    }
}
