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

//! Aggregates that keep one value of varying size per group, a text or an array:
//! `min` and `max` of a text, and `first`, `last`, `first_not_null`,
//! `last_not_null`, `arg_min` and `arg_max` of either.
//!
//! A group owns a block of the heap that holds its value and that the next value it
//! keeps overwrites. A batch first moves every state on to the row it keeps, whose
//! value it borrows, and then copies the borrowed values: a group copies one value a
//! batch, however many of its rows were the best one for a while. Meanwhile
//! [`Borrowers`] has the block, which leaves a state of 16 bytes for a value.

use crate::kernel::agg::fold::{argument, each_pair, each_row_from, Column, RUN};
use crate::kernel::agg::heap::{Heap, ALIGNMENT};
use crate::kernel::agg::place::{
    is_nearer, list_taken, Best, Choice, Choices, Chosen, NotNull, NO_TOKEN,
};
use crate::kernel::agg::sets::{Block, ADDRESS_BITS};
use crate::kernel::agg::types::{Nullable, Source};
use crate::kernel::agg::{Aggregate, Finish, SharedStates, State, States, Takes};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::array;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{copy_bytes, Encoding, Utf16, Utf8, View, NULL_HEAD};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::cmp::Ordering;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;

/// The value a group keeps: the head of its view, and its place in the group's block or,
/// during an update, in the batch.
#[derive(Copy, Clone)]
#[repr(C, packed)]
struct Slot {
    head: u64,
    /// The word of the block and the offset of the value in it, or the address of the value in
    /// the batch and [`BORROWED`].
    place: u64,
}

const _: () = assert!(size_of::<Slot>() == 16);

/// The high byte of the place of a borrowed value, which no block has: its size would be
/// past any address.
const BORROWED: u64 = 0xFF << ADDRESS_BITS;
/// The offset of a value in its block, which starts at a multiple of 8.
const OFFSET: u64 = ALIGNMENT as u64 - 1;

impl Slot {
    const EMPTY: Self = Self { head: NULL_HEAD, place: 0 };

    /// What a state that holds this value holds after it takes `view`, a value of the batch.
    #[inline(always)]
    fn take(self, view: View) -> Self {
        if view.is_null() {
            return Self { head: NULL_HEAD, place: self.place };
        }
        debug_assert!(view.address() < 1 << ADDRESS_BITS);
        Self {
            head: view.head(),
            place: view.address() | BORROWED,
        }
    }

    #[inline(always)]
    fn is_borrowed(self) -> bool {
        self.place >= BORROWED
    }

    #[inline(always)]
    fn view(self) -> View {
        View::of_head(self.head, self.place & ((1 << ADDRESS_BITS) - 1))
    }

    /// The block of a state that borrows no value.
    #[inline(always)]
    fn block(self) -> Block<u8> {
        debug_assert!(!self.is_borrowed());
        Block::of_word(self.place & !OFFSET)
    }

    /// The slot with a copy of its borrowed value of type `ty` in `block`, that of its state.
    #[inline(always)]
    fn own(self, block: Block<u8>, ty: SqlType, heap: &mut Heap) -> KernelResult<Self> {
        let view = self.view();
        // a NULL may have come after the value
        if view.is_null() {
            return Ok(Self { head: NULL_HEAD, place: block.word() });
        }
        if ty.tag() == tag::ARRAY {
            return own_array(view, block, ty, heap);
        }
        // SAFETY: the value is one of the batch (`Borrowers`).
        let bytes = unsafe { view.bytes(ty) };
        // an empty text has a block as well, so that its view has an address
        let block = block.with_room(bytes.len().max(1), heap)?;
        // SAFETY: the block has room for the bytes and is not of the batch.
        copy_bytes(bytes, unsafe {
            std::slice::from_raw_parts_mut(block.values(), bytes.len())
        });
        Ok(Self { head: view.head(), place: block.word() })
    }
}

#[inline(never)]
fn own_array(view: View, block: Block<u8>, ty: SqlType, heap: &mut Heap) -> KernelResult<Slot> {
    let own = match view.array_type() {
        0 => ty,
        code => SqlType::of(code),
    };
    check_dims(own, ty)?;
    // SAFETY: the value is one of the batch (`Borrowers`).
    let (from, to) = unsafe { array::place(0, view, ty) }?;
    let block = block.with_room(to, heap)?;
    // SAFETY: the block has room for the entry and is not of the batch.
    let entry = unsafe {
        let entry = std::slice::from_raw_parts_mut(block.values().add(from), to - from);
        array::write_entry(view, ty, entry)?;
        entry
    };
    debug_assert!(from as u64 <= OFFSET);
    let head = View::array(entry, own.code())?.head();
    Ok(Slot { head, place: block.word() | from as u64 })
}

/// Fails unless an array of type `ty` has the dimensions of the type `declared`.
#[inline(always)]
pub fn check_dims(ty: SqlType, declared: SqlType) -> KernelResult<()> {
    if ty.array_dims() == declared.array_dims() {
        return Ok(());
    }
    Err(KernelError::query(format!(
        "array dimensionality mismatch [expected={}, actual={}]",
        array_name(declared),
        array_name(ty)
    )))
}

/// The name of the type of a DOUBLE array.
fn array_name(ty: SqlType) -> String {
    format!("DOUBLE{}", "[]".repeat(ty.array_dims()))
}

/// Which row a group keeps the value of: one whose key is better than that of the row it
/// has, and whose value is.
pub trait Pick: Send + Sync + 'static {
    /// What the state holds of its row besides the value.
    type Key: Copy + 'static;
    /// Whether the value of a row decides, too.
    const READS_VALUE: bool;
    /// Whether the best rows of a batch are most likely its last ones.
    const IS_LAST: bool = false;
    /// The key of a group that keeps no row.
    const NO_ROW: Self::Key;

    /// Reads the keys of a batch.
    ///
    /// # Safety
    /// For `IS_DENSE` the arguments that have the keys have a value for every row the
    /// function gets, none of them a shared one.
    unsafe fn keys<'a, const IS_DENSE: bool>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> Self::Key + 'a>;

    fn is_better(key: Self::Key, kept: Self::Key) -> bool;

    /// See [`Aggregate::is_settled`].
    fn is_settled(_token: i64, _kept: Self::Key) -> bool {
        false
    }

    /// Whether `value` may replace `kept`, given that its row has the better key.
    ///
    /// # Safety
    /// The values are readable.
    unsafe fn is_value_better(value: View, kept: View) -> bool;

    /// The value that replaces the one of `kept` when all rows of `sel` come, if any does,
    /// with its key.
    fn best<V: Source>(
        args: &[Vector],
        values: &Column<V>,
        sel: Sel,
        kept: (View, Self::Key),
        tier: Tier,
    ) -> KernelResult<Option<(View, Self::Key)>>;
}

/// The view of the value of the row that `best` names.
fn view_of<V: Source, K>(
    values: &Column<V>,
    best: Option<(usize, K)>,
) -> KernelResult<Option<(View, K)>> {
    let Some((row, key)) = best else {
        return Ok(None);
    };
    // SAFETY: the value is one of the batch.
    Ok(Some((unsafe { values.at(row).view() }?, key)))
}

/// The row that the [`Choice`] `C` picks.
pub struct ByChoice<C>(PhantomData<C>);

impl<C: Choice> Pick for ByChoice<C> {
    type Key = Chosen<C>;
    const READS_VALUE: bool = false;
    const IS_LAST: bool = C::IS_LAST;
    const NO_ROW: Chosen<C> = (C::Key::NULL, NO_TOKEN);

    #[inline(always)]
    unsafe fn keys<'a, const IS_DENSE: bool>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> Chosen<C> + 'a> {
        let choices = Choices::<C>::of(args, sel)?;
        Ok(
            #[inline(always)]
            move |row| match IS_DENSE {
                // SAFETY: forwarded to the caller.
                true => unsafe { choices.get(row) },
                false => choices.at(row),
            },
        )
    }

    #[inline(always)]
    fn is_better(key: Chosen<C>, kept: Chosen<C>) -> bool {
        C::wins(key.0, key.1, kept.0, kept.1)
    }

    fn is_settled(token: i64, kept: Chosen<C>) -> bool {
        C::is_settled(token, kept)
    }

    #[inline(always)]
    unsafe fn is_value_better(_value: View, _kept: View) -> bool {
        true
    }

    fn best<V: Source>(
        args: &[Vector],
        values: &Column<V>,
        sel: Sel,
        (_, kept): (View, Chosen<C>),
        tier: Tier,
    ) -> KernelResult<Option<(View, Chosen<C>)>> {
        let choices = Choices::<C>::of(args, sel)?;
        let task = Best {
            choices,
            sel,
            kept,
            is_null: crate::kernel::agg::place::unused_is_null,
        };
        view_of(values, dispatch(tier, task))
    }
}

/// The first row whose value is not NULL, or the last one for `IS_LAST`.
pub struct HasValue<const IS_LAST: bool>;

impl<const IS_LAST: bool> Pick for HasValue<IS_LAST> {
    type Key = i64;
    const READS_VALUE: bool = true;
    const IS_LAST: bool = IS_LAST;
    const NO_ROW: i64 = NO_TOKEN;

    #[inline(always)]
    unsafe fn keys<'a, const IS_DENSE: bool>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> i64 + 'a> {
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        Ok(
            #[inline(always)]
            move |row| match IS_DENSE {
                // SAFETY: forwarded to the caller.
                true => unsafe { tokens.get(row) },
                false => tokens.at(row),
            },
        )
    }

    #[inline(always)]
    fn is_better(token: i64, kept: i64) -> bool {
        is_nearer::<IS_LAST>(token, kept)
    }

    fn is_settled(token: i64, kept: i64) -> bool {
        // the row of a state has a value, or it has none
        !is_nearer::<IS_LAST>(token, kept)
    }

    #[inline(always)]
    unsafe fn is_value_better(value: View, _kept: View) -> bool {
        !value.is_null()
    }

    fn best<V: Source>(
        args: &[Vector],
        values: &Column<V>,
        sel: Sel,
        (_, kept): (View, i64),
        tier: Tier,
    ) -> KernelResult<Option<(View, i64)>> {
        let choices = Choices::<NotNull<IS_LAST>>::of(args, sel)?;
        // no row, which is not one of a NULL
        let kept = (NotNull::<IS_LAST>::key_of(false), kept);
        let is_null = |row| values.at(row).is_null();
        let best = dispatch(tier, Best { choices, sel, kept, is_null });
        view_of(values, best.map(|(row, (_, token))| (row, token)))
    }
}

/// The least text, or the greatest for `IS_MAX`, by the units of the encoding.
pub struct Extreme<E, const IS_MAX: bool>(PhantomData<E>);

impl<E: Units, const IS_MAX: bool> Pick for Extreme<E, IS_MAX> {
    type Key = ();
    const READS_VALUE: bool = true;
    const NO_ROW: () = ();

    #[inline(always)]
    unsafe fn keys<'a, const IS_DENSE: bool>(
        _args: &'a [Vector],
        _sel: Sel,
    ) -> KernelResult<impl Fn(usize) + 'a> {
        Ok(|_| ())
    }

    #[inline(always)]
    fn is_better(_key: (), _kept: ()) -> bool {
        true
    }

    #[inline(always)]
    unsafe fn is_value_better(value: View, kept: View) -> bool {
        if value.is_null() | kept.is_null() {
            return !value.is_null();
        }
        let (rank, kept_rank) = (E::rank(value.prefix()), E::rank(kept.prefix()));
        if rank != kept_rank {
            return (rank > kept_rank) == IS_MAX;
        }
        // SAFETY: forwarded to the caller.
        let order = unsafe { compare::<E>(value.units::<E>(), kept.units::<E>()) };
        order
            == if IS_MAX {
                Ordering::Greater
            } else {
                Ordering::Less
            }
    }

    fn best<V: Source>(
        _args: &[Vector],
        values: &Column<V>,
        sel: Sel,
        (kept, ()): (View, ()),
        tier: Tier,
    ) -> KernelResult<Option<(View, ())>> {
        let mut best = kept;
        let mut views = [const { MaybeUninit::uninit() }; RUN];
        for from in (0..sel.len()).step_by(RUN) {
            let count = (sel.len() - from).min(RUN);
            let views = &mut views[..count];
            for (index, view) in views.iter_mut().enumerate() {
                // SAFETY: the value is one of the batch.
                view.write(unsafe { values.at(sel.row(from + index)).view() }?);
            }
            // SAFETY: the loop wrote all of them.
            let views = unsafe { views.assume_init_ref() };
            best = dispatch(tier, BestText::<Self> { views, best, types: PhantomData });
        }
        Ok((best != kept).then_some((best, ())))
    }
}

impl<E: Units, const IS_MAX: bool> Extreme<E, IS_MAX> {
    /// A number that is no greater for a text than for a better one, and 0 for NULL.
    #[inline(always)]
    fn rank(view: View) -> u32 {
        let rank = E::rank(view.prefix());
        let rank = if IS_MAX { rank } else { !rank };
        if view.is_null() {
            0
        } else {
            rank
        }
    }
}

/// The best one of up to [`RUN`] texts and the one so far. The prefixes leave few texts to
/// compare, in vectors.
struct BestText<'a, P> {
    views: &'a [View],
    best: View,
    types: PhantomData<P>,
}

impl<E: Units, const IS_MAX: bool> SimdTask for BestText<'_, Extreme<E, IS_MAX>> {
    type Output = View;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> View {
        const LANES: usize = 16;
        let mut best = self.best;
        let mut ranks = [0; RUN];
        for (rank, &view) in ranks.iter_mut().zip(self.views) {
            *rank = Extreme::<E, IS_MAX>::rank(view);
        }
        let mut greatest = Extreme::<E, IS_MAX>::rank(best);
        for &rank in &ranks {
            greatest = greatest.max(rank);
        }
        let greatest = Simd::splat(greatest);
        let views = self.views.chunks(LANES);
        for (views, ranks) in views.zip(ranks.as_chunks::<LANES>().0) {
            let mut candidates = greatest.simd_eq(Simd::from_array(*ranks)).to_bitmask();
            while let Some(&view) = views.get(candidates.trailing_zeros() as usize) {
                // SAFETY: the views are those of a state and of the batch.
                if unsafe { Extreme::<E, IS_MAX>::is_value_better(view, best) } {
                    best = view;
                }
                candidates &= candidates - 1;
            }
        }
        best
    }
}

/// An encoding whose texts order by their units.
pub trait Units: Encoding + Send + Sync {
    /// The prefix of a view as a number that orders as the texts of different
    /// prefixes do.
    fn rank(prefix: u32) -> u32;

    /// The order of the units of two words.
    fn order(a: [u8; WORD], b: [u8; WORD]) -> Ordering;
}

const WORD: usize = 8;

impl Units for Utf8 {
    #[inline(always)]
    fn rank(prefix: u32) -> u32 {
        prefix.swap_bytes()
    }

    #[inline(always)]
    fn order(a: [u8; WORD], b: [u8; WORD]) -> Ordering {
        u64::from_be_bytes(a).cmp(&u64::from_be_bytes(b))
    }
}

/// `Chars.compare`, which knows no surrogates.
impl Units for Utf16 {
    #[inline(always)]
    fn rank(prefix: u32) -> u32 {
        prefix.rotate_left(16)
    }

    #[inline(always)]
    fn order(a: [u8; WORD], b: [u8; WORD]) -> Ordering {
        let (a, b) = (u64::from_le_bytes(a), u64::from_le_bytes(b));
        let first = (a ^ b).trailing_zeros() & (WORD as u32 * 8 - 1) & !15;
        ((a >> first) as u16).cmp(&((b >> first) as u16))
    }
}

/// The order of two texts whose prefixes are the same. Most texts differ in their first
/// words, which a loop finds sooner than a call of `memcmp`.
#[inline(always)]
fn compare<E: Units>(a: &[E::Unit], b: &[E::Unit]) -> Ordering {
    let (a, b) = (E::bytes(a), E::bytes(b));
    for (a, b) in a.as_chunks().0.iter().zip(b.as_chunks().0) {
        if a != b {
            return E::order(*a, *b);
        }
    }
    let shared = a.len().min(b.len());
    // the last word that both have, which overlaps the one before or the prefix
    let last = |text: &[u8]| {
        let text = text.get(..shared).unwrap_or_default();
        let half = |half: &[u8; WORD / 2]| (u32::from_le_bytes(*half) as u64).to_le_bytes();
        let word = text.last_chunk::<WORD>().copied();
        word.or_else(|| text.last_chunk().map(half))
            .unwrap_or_default()
    };
    match (last(a), last(b)) {
        (a, b) if a != b => E::order(a, b),
        _ => a.len().cmp(&b.len()),
    }
}

/// The states that borrow a value of the batch, [`RUN`] of them at most, and their blocks.
struct Borrowers {
    states: [MaybeUninit<(State, Block<u8>)>; RUN],
    count: usize,
    ty: SqlType,
}

impl Borrowers {
    fn new(ty: SqlType) -> Self {
        Self {
            states: [const { MaybeUninit::uninit() }; RUN],
            count: 0,
            ty,
        }
    }

    /// Lets the state, which holds `held`, hold `next`.
    #[inline(always)]
    fn write<K: Copy>(
        &mut self,
        state: State,
        held: Held<K>,
        next: Held<K>,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        state.write(next);
        let (held, next) = (held.slot, next.slot);
        if held.is_borrowed() || !next.is_borrowed() {
            return Ok(());
        }
        self.states[self.count % RUN].write((state, held.block()));
        self.count += 1;
        match self.count {
            RUN => self.settle::<K>(heap),
            _ => Ok(()),
        }
    }

    /// Copies the borrowed values into the blocks of their groups.
    #[inline(never)]
    fn settle<K: Copy>(&mut self, heap: &mut Heap) -> KernelResult<()> {
        let count = std::mem::take(&mut self.count);
        let mut failure = None;
        for borrower in self.states.iter().take(count) {
            // SAFETY: `write` wrote the first `count`.
            let (state, block) = unsafe { borrower.assume_init() };
            let held: Held<K> = state.read();
            if failure.is_some() {
                state.write(Held {
                    slot: Slot { head: NULL_HEAD, place: block.word() },
                    ..held
                });
                continue;
            }
            match { held.slot }.own(block, self.ty, heap) {
                Ok(slot) => state.write(Held { slot, ..held }),
                Err(error) => {
                    state.write(Held {
                        slot: Slot { head: NULL_HEAD, place: block.word() },
                        ..held
                    });
                    failure = Some(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

/// The aggregate that keeps the value of the row that `P` picks, over the values of `V`.
pub struct Texts<P, V = View> {
    ty: SqlType,
    tier: Tier,
    types: PhantomData<(P, V)>,
}

#[derive(Copy, Clone)]
#[repr(C, packed)]
struct Held<K: Copy> {
    slot: Slot,
    key: K,
}

impl<P: Pick, V: Source> Texts<P, V> {
    /// Over values of the type `ty`.
    pub fn new(ty: SqlType, tier: Tier) -> Self {
        Self { ty, tier, types: PhantomData }
    }

    /// What a state that holds `held` holds after the row of `key` and `value`, if that is
    /// better.
    ///
    /// # Safety
    /// The values are readable.
    #[inline(always)]
    unsafe fn next(
        held: Held<P::Key>,
        key: P::Key,
        value: impl Fn() -> V,
    ) -> KernelResult<Option<Held<P::Key>>> {
        if !P::is_better(key, held.key) {
            return Ok(None);
        }
        let slot = held.slot;
        // SAFETY: forwarded to the caller.
        let (view, is_better) = unsafe {
            let view = value().view()?;
            (view, P::is_value_better(view, slot.view()))
        };
        Ok(is_better.then(|| Held { slot: slot.take(view), key }))
    }

    /// Moves the states on to the rows that they keep.
    ///
    /// # Safety
    /// As for [`Pick::keys`], for the rows of `sel`.
    #[inline(always)]
    unsafe fn visit<const IS_DENSE: bool>(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        borrowers: &mut Borrowers,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V>::of(argument(args, 0)?, sel)?;
        // SAFETY: forwarded to the caller.
        let keys = unsafe { P::keys::<IS_DENSE>(args, sel) }?;
        let mut result = Ok(());
        // a row that a better one follows costs a write
        each_row_from(
            P::IS_LAST,
            states,
            states.is_far(),
            sel,
            #[inline(always)]
            |row| (row, keys(row)),
            #[inline(always)]
            |state, (row, key)| {
                if result.is_err() {
                    return;
                }
                let held: Held<P::Key> = state.read();
                // SAFETY: the values of the batch, and those of the states, are readable.
                match unsafe { Self::next(held, key, || values.at(row)) } {
                    Ok(None) => {}
                    Ok(Some(next)) => {
                        if let Err(error) = borrowers.write(state, held, next, heap) {
                            result = Err(error);
                        }
                    }
                    Err(error) => result = Err(error),
                }
            },
        )?;
        result
    }
}

impl<P: Pick, V: Source> Aggregate for Texts<P, V> {
    fn state_size(&self) -> usize {
        size_of::<Held<P::Key>>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn can_fail_update(&self) -> bool {
        self.ty.tag() == tag::ARRAY
    }

    fn init(&self, states: States) {
        let empty = Held { slot: Slot::EMPTY, key: P::NO_ROW };
        states.iter().for_each(|state| state.write(empty));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let mut borrowers = Borrowers::new(self.ty);
        let is_dense = matches!(sel, Sel::All(_)) && !args.iter().any(Vector::is_scalar);
        // SAFETY: an argument that is not shared has a value for each row of the batch.
        let result = unsafe {
            match is_dense {
                true => self.visit::<true>(args, sel, states, &mut borrowers, heap),
                false => self.visit::<false>(args, sel, states, &mut borrowers, heap),
            }
        };
        // the views of a batch that fails do not outlive it either
        let settled = borrowers.settle::<P::Key>(heap);
        result.and(settled)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V>::of(argument(args, 0)?, sel)?;
        let Held { slot, key } = state.read::<Held<P::Key>>();
        let best = P::best(args, &values, sel, (slot.view(), key), self.tier)?;
        if let Some((view, key)) = best {
            let slot = slot.take(view).own(slot.block(), self.ty, heap)?;
            state.write(Held { slot, key });
        }
        Ok(())
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let (held, other): (Held<P::Key>, Held<P::Key>) = (into.read(), from.read());
            let is_better = P::is_better(other.key, held.key)
                // SAFETY: the states own their values.
                && unsafe { P::is_value_better({ other.slot }.view(), { held.slot }.view()) };
            if is_better {
                if heap.reown_on_merge {
                    let slot = held.slot.take({ other.slot }.view()).own(
                        held.slot.block(),
                        self.ty,
                        heap,
                    )?;
                    into.write(Held { slot, key: other.key });
                } else {
                    into.write(other);
                }
            }
            if heap.reown_on_merge && !other.slot.is_borrowed() {
                other.slot.block().free(heap);
            }
            Ok(())
        })
    }

    fn reads(&self, args: &[Vector], row: usize, state: Option<State>) -> KernelResult<bool> {
        if P::READS_VALUE {
            return Ok(true);
        }
        // SAFETY: the function checks its rows.
        let key = unsafe { P::keys::<false>(args, Sel::Rows(&[])) }?(row);
        let kept = state.map_or(P::NO_ROW, |state| state.read::<Held<P::Key>>().key);
        Ok(P::is_better(key, kept))
    }

    fn is_settled(&self, state: State, token: i64) -> bool {
        P::is_settled(token, state.read::<Held<P::Key>>().key)
    }

    fn takes(&self) -> Option<&dyn Takes> {
        match P::READS_VALUE {
            true => None,
            false => Some(self),
        }
    }
}

impl<P: Pick, V: Source> Finish for Texts<P, V> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let out = out.dense::<View>(states.len())?;
        for (state, out) in states.iter().zip(out) {
            let view = { state.read::<Held<P::Key>>().slot }.view();
            *out = if view.is_null() { View::NULL } else { view };
        }
        Ok(())
    }
}

impl<P: Pick, V: Source> Takes for Texts<P, V> {
    fn decide(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        taken: &mut [u32],
        is_back: bool,
    ) -> KernelResult<usize> {
        // SAFETY: the function checks its rows.
        let keys = unsafe { P::keys::<false>(args, sel) }?;
        let is_far = states.is_far();
        list_taken(is_back, states, is_far, sel, keys, taken, |state, key| {
            let held: Held<P::Key> = state.read();
            let is_taken = P::is_better(key, held.key);
            if is_taken {
                state.write(Held { key, ..held });
            }
            is_taken
        })
    }

    fn apply(
        &self,
        values: &Vector,
        taken: &[u32],
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V>::of(values, Sel::All(taken.len()))?;
        let mut borrowers = Borrowers::new(self.ty);
        let state_of = |&row: &u32| states.get(row as usize);
        let mut result = Ok(());
        for (index, state) in taken.iter().filter_map(state_of).enumerate() {
            let held: Held<P::Key> = state.read();
            // SAFETY: the value is one of the batch.
            let view = match unsafe { values.at(index).view() } {
                Ok(view) => view,
                Err(error) => {
                    result = Err(error);
                    break;
                }
            };
            let slot = { held.slot }.take(view);
            if let Err(error) = borrowers.write(state, held, Held { slot, ..held }, heap) {
                result = Err(error);
                break;
            }
        }
        let settled = borrowers.settle::<P::Key>(heap);
        result.and(settled)
    }
}
