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

//! `array_elem_avg`, `array_elem_max`, `array_elem_min` and `array_elem_sum`: an aggregate
//! for each position of the DOUBLE arrays of a group.
//!
//! The result covers the longest arrays along each dimension. A position aggregates the
//! finite values there. One without any has the value of the first array of the group, by
//! the token of its row, or NaN where that has none.

use crate::kernel::agg::fold::{argument, each_pair, Column};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::sets::{each_element, Block};
use crate::kernel::agg::text::check_dims;
use crate::kernel::agg::types::Source;
use crate::kernel::agg::{Aggregate, Finish, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::array::{
    self, count, double, int, to_int, walk, Array, Dims, Element, Int, MAX_DIMS,
};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::run::Loop;
use std::marker::PhantomData;

/// The longest dimension of an array: `ArrayView.DIM_MAX_LEN`.
const MAX_LENGTH: usize = (1 << 28) - 1;

/// The elements of an array with gaps that are gathered before they are added.
const GATHERED: usize = 32;

/// What a position aggregates, in `P` numbers, of which the first is a sum or an extreme.
/// A position without a finite value has another value there.
pub trait Position<const P: usize>: Copy + Send + Sync + 'static {
    /// Whether the first number is the result, as [`Position::finish`] gives it.
    const HOLDS_RESULT: bool = true;

    /// Adds `value`, finite. The position `has_value` when its first number is finite.
    fn add(held: [f64; P], has_value: bool, value: f64) -> [f64; P];

    /// Adds the numbers of `other`; each `has_value`, or not.
    fn merge(held: [f64; P], has_value: bool, other: [f64; P], other_has: bool) -> [f64; P];

    #[inline(always)]
    fn finish(held: [f64; P]) -> f64 {
        held[0]
    }
}

/// The greatest value for `IS_MAX`, else the least.
#[derive(Copy, Clone)]
pub struct Extreme<const IS_MAX: bool>;

impl<const IS_MAX: bool> Position<1> for Extreme<IS_MAX> {
    #[inline(always)]
    fn add([held]: [f64; 1], has_value: bool, value: f64) -> [f64; 1] {
        // the bits of the zeros differ in the sign alone
        let (held_bits, value_bits) = (held.to_bits(), value.to_bits());
        let (greatest, least) = (held_bits & value_bits, held_bits | value_bits);
        let best = match IS_MAX {
            true if held > value => held_bits,
            true if value > held => value_bits,
            true => greatest,
            false if held < value => held_bits,
            false if value < held => value_bits,
            false => least,
        };
        [f64::from_bits(if has_value { best } else { value_bits })]
    }

    #[inline(always)]
    fn merge(held: [f64; 1], has_value: bool, other: [f64; 1], other_has: bool) -> [f64; 1] {
        match other_has {
            true => Self::add(held, has_value, other[0]),
            false => held,
        }
    }
}

/// The sum, by Kahan's algorithm: the sum and what it has too much.
#[derive(Copy, Clone)]
pub struct Sum;

impl Position<2> for Sum {
    /// A sum past the range of a DOUBLE starts again with the next value.
    #[inline(always)]
    fn add([sum, excess]: [f64; 2], has_value: bool, value: f64) -> [f64; 2] {
        let added = value - excess;
        let total = sum + added;
        match has_value {
            true => [total, (total - sum) - added],
            false => [value, 0.0],
        }
    }

    #[inline(always)]
    fn merge(held: [f64; 2], has_value: bool, other: [f64; 2], other_has: bool) -> [f64; 2] {
        match (has_value, other_has) {
            (true, true) => Self::add([held[0], held[1] + other[1]], true, other[0]),
            (false, true) => other,
            _ => held,
        }
    }
}

/// The mean: the sum and the number of the values.
#[derive(Copy, Clone)]
pub struct Mean;

impl Position<3> for Mean {
    const HOLDS_RESULT: bool = false;

    #[inline(always)]
    fn add([sum, excess, rows]: [f64; 3], has_value: bool, value: f64) -> [f64; 3] {
        let [sum, excess] = Sum::add([sum, excess], has_value, value);
        [sum, excess, rows + 1.0]
    }

    #[inline(always)]
    fn merge(held: [f64; 3], has_value: bool, other: [f64; 3], other_has: bool) -> [f64; 3] {
        let rows = held[2] + other[2];
        let (held, other) = ([held[0], held[1]], [other[0], other[1]]);
        let [sum, excess] = Sum::merge(held, has_value, other, other_has);
        [sum, excess, rows]
    }

    #[inline(always)]
    fn finish([sum, _, rows]: [f64; 3]) -> f64 {
        match sum.is_finite() {
            true => sum / rows,
            false => f64::NAN,
        }
    }
}

/// The positions of a group. The block has the lengths of the dimensions, and then a part
/// for each number of a position, as long as its room allows. So it starts with the data entry
/// of an array of the first numbers.
#[derive(Copy, Clone)]
#[repr(C)]
struct Grid {
    /// The token of the first row of the group.
    first: i64,
    /// The positions, 0 for a group without elements.
    len: usize,
    block: Block<u64>,
}

impl Grid {
    const EMPTY: Self = Self { first: 0, len: 0, block: Block::NONE };
}

/// The aggregate `O` of `P` numbers per position, over the arrays of `V`.
pub struct Elementwise<O, const P: usize, V = View> {
    ty: SqlType,
    dims: usize,
    /// The elements an array may have.
    max: usize,
    tier: Tier,
    types: PhantomData<(O, V)>,
}

impl<O: Position<P>, const P: usize, V: Source> Elementwise<O, P, V> {
    /// Over arrays of the type `ty` for results of at most `max` elements.
    pub fn new(ty: SqlType, max: usize, tier: Tier) -> KernelResult<Self> {
        let dims = ty.array_dims();
        if dims == 0 || dims > MAX_DIMS {
            return Err(KernelError::invalid(format!("{ty} has no positions")));
        }
        Ok(Self { ty, dims, max, tier, types: PhantomData })
    }

    /// The words of a block in front of its parts.
    fn head(&self) -> usize {
        self.dims.div_ceil(2)
    }

    /// The positions a block has room for.
    fn room(&self, block: Block<u64>) -> usize {
        block.capacity().saturating_sub(self.head()) / P
    }

    fn shape<'a>(&self, block: Block<u64>) -> &'a [Int] {
        // SAFETY: a block starts with the lengths, which last until the next change of the
        // state (`Grid`).
        unsafe { std::slice::from_raw_parts(block.values() as *const Int, self.dims) }
    }

    /// The parts of the first `len` positions of `block`.
    ///
    /// # Safety
    /// The block has room for as many positions, holds numbers there, and no other
    /// reference to them is in use.
    #[inline(always)]
    unsafe fn parts<'a>(&self, block: Block<u64>, len: usize) -> [&'a mut [f64]; P] {
        let (start, room) = (block.values().wrapping_add(self.head()), self.room(block));
        std::array::from_fn(|part| {
            // SAFETY: the parts lie one after another; the rest is up to the caller.
            unsafe { std::slice::from_raw_parts_mut(start.add(part * room) as *mut f64, len) }
        })
    }

    /// A block of the lengths `shape` for `len` positions, which hold anything.
    fn block(&self, shape: &[Int], len: usize, heap: &mut Heap) -> KernelResult<Block<u64>> {
        let words = len.saturating_mul(P).saturating_add(self.head());
        let block = Block::<u64>::allocate(words.next_power_of_two(), heap)?;
        self.set_shape(block, shape);
        Ok(block)
    }

    fn set_shape(&self, block: Block<u64>, shape: &[Int]) {
        let lengths = shape.iter().take(self.dims).copied();
        // the last word may have half of its room left
        let lengths = lengths.chain([to_int(0)]).take(2 * self.head());
        for (at, length) in lengths.enumerate() {
            // SAFETY: the block starts with the room for as many lengths.
            unsafe { (block.values() as *mut Int).add(at).write(length) };
        }
    }

    /// The group of the row of `token` with `array`, which is not empty, alone.
    #[inline(always)]
    fn start(&self, array: Array, token: i64, heap: &mut Heap) -> KernelResult<Grid> {
        let len = array.len();
        let block = self.block(array.shape(), len, heap)?;
        // SAFETY: the block is new, and every bit pattern is a number.
        let mut parts = unsafe { self.parts(block, len) };
        if let Some(values) = parts.first_mut() {
            array.copy_to(values)?;
        }
        change::<f64, P, 0>(
            parts,
            [],
            #[inline(always)]
            |held, []| match held[0].is_finite() {
                true => O::add([0.0; P], false, held[0]),
                false => std::array::from_fn(|part| if part == 0 { held[0] } else { 0.0 }),
            },
        );
        Ok(Grid { first: token, len, block })
    }

    /// Makes room for arrays of the lengths `shape` and returns the strides of the
    /// positions.
    fn cover(&self, grid: &mut Grid, shape: &[Int], heap: &mut Heap) -> KernelResult<Dims> {
        let held = self.shape(grid.block);
        let mut lengths = [to_int(0); MAX_DIMS];
        let mut is_covered = true;
        for (dim, ((length, held), other)) in lengths.iter_mut().zip(held).zip(shape).enumerate() {
            let longest = int(held).max(int(other));
            if longest > MAX_LENGTH {
                return Err(KernelError::query(format!(
                    "array dimension length out of range [dim={dim}, dimLen={longest}, \
                     maxLen={MAX_LENGTH}]"
                )));
            }
            is_covered &= longest == int(held);
            *length = to_int(longest);
        }
        let old_strides = strides(held);
        if is_covered {
            return Ok(old_strides);
        }
        let lengths = lengths.get(..self.dims).unwrap_or(&lengths);
        let len = count(lengths);
        if len > i32::MAX as usize {
            return Err(KernelError::query("array cardinality overflow"));
        }
        if len > self.max {
            return Err(KernelError::query(format!(
                "array element count exceeds max [max={}, cardinality={len}]",
                self.max
            )));
        }
        let new_strides = strides(lengths);
        let stays = |dim: usize| int(&held[dim]) == 1 || old_strides[dim] == new_strides[dim];
        if len <= self.room(grid.block) && (0..self.dims).all(stays) {
            // SAFETY: the block has the room, and whatever is there is a number.
            let parts = unsafe { self.parts(grid.block, len) };
            clear(parts.map(|part| part.get_mut(grid.len..).unwrap_or_default()));
            self.set_shape(grid.block, lengths);
            grid.len = len;
            return Ok(new_strides);
        }
        let block = self.block(lengths, len, heap)?;
        // SAFETY: these are two blocks.
        let (from, mut to) = unsafe { (self.parts(grid.block, grid.len), self.parts(block, len)) };
        clear(to.each_mut().map(|part| &mut **part));
        let run = held.last().map_or(0, int);
        walk(held, [&old_strides, &new_strides], |[old, new]| {
            for (from, to) in from.iter().zip(&mut to) {
                if let (Some(from), Some(to)) =
                    (from.get(old..old + run), to.get_mut(new..new + run))
                {
                    to.copy_from_slice(from);
                }
            }
            KernelResult::Ok(())
        })?;
        grid.block.free(heap);
        *grid = Grid { len, block, ..*grid };
        Ok(new_strides)
    }

    /// Adds the array of a row to its group.
    #[inline(always)]
    fn add(&self, grid: &mut Grid, value: V, token: i64, heap: &mut Heap) -> KernelResult<()> {
        if value.is_null() {
            return Ok(());
        }
        // SAFETY: the arrays of the batch are readable for the call.
        let Some(array) = (unsafe { Array::read(value.view()?, self.ty) })? else {
            return Ok(());
        };
        check_dims(array.ty(), self.ty)?;
        if array.is_empty() {
            return Ok(());
        }
        if grid.len == 0 {
            *grid = self.start(array, token, heap)?;
            return Ok(());
        }
        if token < grid.first {
            // most rows of a table read backward come here
            grid.first = token;
            return self.add_array::<true>(grid, array, heap);
        }
        self.add_array::<false>(grid, array, heap)
    }

    /// Adds `array`, which is not empty, to the group, which has a row. `IS_FIRST` tells that the
    /// row is the first of them by its token.
    #[inline(always)]
    fn add_array<const IS_FIRST: bool>(
        &self,
        grid: &mut Grid,
        array: Array,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let (shape, held) = (array.shape(), self.shape(grid.block));
        let is_covered = matches!((shape, held), ([first, inner @ ..], [held_first, held_inner @ ..])
            if int(first) <= int(held_first) && inner == held_inner);
        let elements = if is_covered { array.contiguous() } else { None };
        if let Some(elements) = elements {
            // the positions of most arrays are the first ones of the group
            // SAFETY: the group has as many positions.
            let mut parts = unsafe { self.parts(grid.block, grid.len) };
            if IS_FIRST {
                forget_first(&mut parts, elements.len());
            }
            add_run::<O, P, IS_FIRST>(part_of(&mut parts, 0, elements.len()), elements);
            return Ok(());
        }
        let strides = self.cover(grid, shape, heap)?;
        // SAFETY: as above.
        let mut parts = unsafe { self.parts(grid.block, grid.len) };
        if IS_FIRST {
            forget_first(&mut parts, 0);
        }
        let mut add = #[inline(always)]
        |from: usize, elements: &[Element]| {
            let run = part_of(&mut parts, from, elements.len());
            add_run::<O, P, IS_FIRST>(run, elements);
        };
        let array_strides = array.broadcast_strides(self.dims);
        let inner = self.dims - 1;
        let (stride, len) = (array_strides[inner], array.length(inner));
        walk(
            array.shape(),
            [&array_strides, &strides],
            #[inline(always)]
            |[from, to]| {
                let run = array.run(from, stride, len)?;
                if run.stride == 1 {
                    add(to, run.elements);
                    return Ok(());
                }
                // side by side they add up in the lanes
                let mut gathered = [Element::default(); GATHERED];
                let (mut to, mut count) = (to, 0);
                run.for_each(
                    #[inline(always)]
                    |value| {
                        gathered[count % GATHERED] = value.to_le_bytes();
                        count += 1;
                        if count == GATHERED {
                            add(to, &gathered);
                            (to, count) = (to + GATHERED, 0);
                        }
                    },
                );
                add(to, gathered.get(..count).unwrap_or_default());
                Ok(())
            },
        )
    }

    /// Adds the rows of `other`, which has some, to `grid`.
    #[inline(always)]
    fn merge_into(&self, grid: &mut Grid, other: Grid, heap: &mut Heap) -> KernelResult<()> {
        let other_shape = self.shape(other.block);
        let strides = self.cover(grid, other_shape, heap)?;
        // SAFETY: these are the blocks of two groups with as many positions each.
        let (mut parts, others) = unsafe {
            (
                self.parts(grid.block, grid.len),
                self.parts(other.block, other.len),
            )
        };
        let is_before = other.first < grid.first;
        if is_before {
            forget_first(&mut parts, 0);
            grid.first = other.first;
        }
        let run = other_shape.last().map_or(0, int);
        let other_strides = self::strides(other_shape);
        walk(
            other_shape,
            [&other_strides, &strides],
            #[inline(always)]
            |[from, to]| {
                let others = others.each_ref();
                change(
                    part_of(&mut parts, to, run),
                    others.map(
                        #[inline(always)]
                        |part| part.get(from..from + run).unwrap_or_default(),
                    ),
                    #[inline(always)]
                    |held, other| {
                        let (has_value, other_has) = (held[0].is_finite(), other[0].is_finite());
                        let mut merged = O::merge(held, has_value, other, other_has);
                        if is_before && !has_value && !other_has {
                            merged[0] = other[0];
                        }
                        merged
                    },
                );
                KernelResult::Ok(())
            },
        )?;
        other.block.free(heap);
        Ok(())
    }
}

/// Makes the positions of `parts` ones without a value.
fn clear<const P: usize>(parts: [&mut [f64]; P]) {
    for (part, numbers) in parts.into_iter().enumerate() {
        numbers.fill(if part == 0 { f64::NAN } else { 0.0 });
    }
}

/// Takes what the first array of a group left at the positions without a value, from `from` on,
/// as another array is the first one now.
#[inline(always)]
fn forget_first<const P: usize>(parts: &mut [&mut [f64]; P], from: usize) {
    let values = parts.first_mut().and_then(|values| values.get_mut(from..));
    for value in values.unwrap_or_default() {
        *value = if value.is_finite() { *value } else { f64::NAN };
    }
}

/// The distances between neighbours along each dimension of an array of the lengths
/// `shape` without gaps.
fn strides(shape: &[Int]) -> Dims {
    let mut strides = [0; MAX_DIMS];
    let mut stride = 1usize;
    for (out, length) in strides.iter_mut().zip(shape).rev() {
        *out = stride;
        stride = stride.saturating_mul(int(length));
    }
    strides
}

/// Replaces the numbers of each position by what `f` makes of them and of those at its place in
/// `others`. All lists have as many entries.
#[inline(always)]
fn change<T: Copy, const P: usize, const Q: usize>(
    mut parts: [&mut [f64]; P],
    others: [&[T]; Q],
    f: impl Fn([f64; P], [T; Q]) -> [f64; P],
) {
    let len = parts.first().map_or(0, |part| part.len());
    let is_even =
        parts.iter().all(|part| part.len() == len) && others.iter().all(|part| part.len() == len);
    debug_assert!(is_even);
    if !is_even {
        return;
    }
    for index in 0..len {
        // SAFETY: each list has `len` entries, here and below.
        let held = std::array::from_fn(|part| unsafe { *parts[part].get_unchecked(index) });
        let other = std::array::from_fn(|part| unsafe { *others[part].get_unchecked(index) });
        for (part, number) in parts.iter_mut().zip(f(held, other)) {
            unsafe { *part.get_unchecked_mut(index) = number };
        }
    }
}

/// The parts of `len` positions from `from` on.
#[inline(always)]
fn part_of<'a, const P: usize>(
    parts: &'a mut [&mut [f64]; P],
    from: usize,
    len: usize,
) -> [&'a mut [f64]; P] {
    parts
        .each_mut()
        .map(|part| part.get_mut(from..from + len).unwrap_or_default())
}

/// Adds each of `elements` to the position at its place. Those of the first array of a group,
/// `IS_FIRST`, stay at the positions without a value.
#[inline(always)]
fn add_run<O: Position<P>, const P: usize, const IS_FIRST: bool>(
    parts: [&mut [f64]; P],
    elements: &[Element],
) {
    change(
        parts,
        [elements],
        #[inline(always)]
        |held, [element]| {
            let (value, has_value) = (double(&element), held[0].is_finite());
            let added = O::add(held, has_value, value);
            std::array::from_fn(|part| match value.is_finite() {
                true => added[part],
                false if IS_FIRST && part == 0 && !has_value => value,
                false => held[part],
            })
        },
    );
}

/// The rows of a batch, compiled for the CPU's SIMD tier.
struct AddRows<'a, O, const P: usize, V> {
    kernel: &'a Elementwise<O, P, V>,
    arrays: Column<'a, V>,
    tokens: Column<'a, i64>,
    sel: Sel<'a>,
    target: Result<States<'a>, State>,
    heap: &'a mut Heap,
}

impl<O: Position<P>, const P: usize, V: Source> SimdTask for AddRows<'_, O, P, V> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<()> {
        let (kernel, arrays, tokens) = (self.kernel, self.arrays, self.tokens);
        match self.target {
            Ok(states) => each_element(
                states,
                self.sel,
                self.heap,
                #[inline(always)]
                |row| Ok(Some((arrays.at(row), tokens.at(row)))),
                |state, _| prefetch_read(state.read::<Grid>().block.values()),
                #[inline(always)]
                |state, &(value, token), heap| {
                    let mut grid = state.read();
                    kernel.add(&mut grid, value, token, heap)?;
                    state.write(grid);
                    Ok(())
                },
            ),
            Err(state) => {
                let mut grid = state.read();
                let heap = self.heap;
                self.sel.try_for_each(
                    #[inline(always)]
                    |row| kernel.add(&mut grid, arrays.at(row), tokens.at(row), heap),
                )?;
                state.write(grid);
                Ok(())
            }
        }
    }
}

impl<O: Position<P>, const P: usize, V: Source> Elementwise<O, P, V> {
    fn add_rows(
        &self,
        args: &[Vector],
        sel: Sel,
        target: Result<States, State>,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let arrays = Column::of(argument(args, 0)?, sel)?;
        let tokens = Column::of(argument(args, 1)?, sel)?;
        let task = AddRows { kernel: self, arrays, tokens, sel, target, heap };
        dispatch(self.tier, task)
    }
}

impl<O: Position<P>, const P: usize, V: Source> Aggregate for Elementwise<O, P, V> {
    fn state_size(&self) -> usize {
        size_of::<Grid>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn can_fail_update(&self) -> bool {
        true
    }

    fn init(&self, states: States) {
        states.iter().for_each(|state| state.write(Grid::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add_rows(args, sel, Ok(states), heap)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add_rows(args, sel, Err(state), heap)
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        let task = Loop(
            #[inline(always)]
            || {
                each_pair(
                    into,
                    from,
                    #[inline(always)]
                    |into, from| {
                        let (mut grid, other): (Grid, Grid) = (into.read(), from.read());
                        match (grid.len, other.len) {
                            (_, 0) => return Ok(()),
                            (0, _) if heap.reown_on_merge => {
                                let cap = other.block.capacity();
                                let block = Block::<u64>::allocate(cap, heap)?;
                                // SAFETY: `other.block` and `block` both have `cap` u64 words.
                                unsafe {
                                    std::ptr::copy_nonoverlapping(
                                        other.block.values(),
                                        block.values(),
                                        cap,
                                    );
                                }
                                other.block.free(heap);
                                grid = Grid { block, ..other };
                            }
                            (0, _) => grid = other,
                            _ => self.merge_into(&mut grid, other, heap)?,
                        }
                        into.write(grid);
                        Ok(())
                    },
                )
            },
        );
        dispatch(self.tier, task)
    }
}

impl<O: Position<P>, const P: usize, V: Source> Finish for Elementwise<O, P, V> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let (views, arena) = out.views(states.len())?;
        let task = Loop(
            #[inline(always)]
            || {
                for (state, view) in states.iter().zip(views.iter_mut()) {
                    let grid: Grid = state.read();
                    if grid.len == 0 {
                        *view = View::NULL;
                        continue;
                    }
                    if O::HOLDS_RESULT {
                        let size = array::entry_size(self.dims, grid.len);
                        // SAFETY: the block starts with an entry of this size, and stays until the
                        // caller has read the result.
                        let entry = unsafe {
                            std::slice::from_raw_parts(grid.block.values() as *const u8, size)
                        };
                        *view = View::array(entry, self.ty.code())?;
                        continue;
                    }
                    // SAFETY: the group has as many positions.
                    let parts = unsafe { self.parts(grid.block, grid.len) };
                    *view = array::write(
                        arena,
                        self.ty,
                        self.shape(grid.block),
                        #[inline(always)]
                        |out| {
                            let parts = parts.map(
                                #[inline(always)]
                                |part| &*part,
                            );
                            change(
                                [out],
                                parts,
                                #[inline(always)]
                                |_, held| [O::finish(held)],
                            );
                            Ok(())
                        },
                    )?;
                }
                Ok(())
            },
        );
        dispatch(self.tier, task)
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn array_elem_sum_and_mean_reset_excess_after_overflow() {
        // After an overflow, `has_value` becomes `false` (`sum` is non-finite) while `excess` may
        // hold a stale `+/-Inf` or `NaN`. Restarting on the next finite value must reset `excess`
        // to `0.0` so subsequent additions stay finite and exact.
        let after_ov = Sum::add([f64::INFINITY, f64::INFINITY], false, 10.0);
        assert_eq!(after_ov, [10.0, 0.0]);
        let next = Sum::add(after_ov, true, 5.0);
        assert_eq!(Sum::finish(next), 15.0);

        let after_nan = Sum::add([f64::NAN, f64::NAN], false, 7.5);
        assert_eq!(after_nan, [7.5, 0.0]);
        let next2 = Sum::add(after_nan, true, 2.5);
        assert_eq!(Sum::finish(next2), 10.0);

        // Fresh `Mean` position (`rows = 0.0`) with stale `+Inf` excess must reset `excess = 0.0`.
        let mean_fresh = Mean::add([f64::NAN, f64::INFINITY, 0.0], false, 12.0);
        assert_eq!(mean_fresh, [12.0, 0.0, 1.0]);
        let mean_fresh_next = Mean::add(mean_fresh, true, 18.0);
        assert_eq!(Mean::finish(mean_fresh_next), 15.0);

        // Overflowed `Mean` position (`rows = 2.0`) preserves `rows + 1.0` while resetting
        // `excess = 0.0` so subsequent additions remain finite instead of poisoning into NaN.
        let mean_restart = Mean::add([f64::INFINITY, f64::INFINITY, 2.0], false, 12.0);
        assert_eq!(mean_restart, [12.0, 0.0, 3.0]);
        let mean_next = Mean::add(mean_restart, true, 18.0);
        assert_eq!(Mean::finish(mean_next), 7.5);
    }
}
