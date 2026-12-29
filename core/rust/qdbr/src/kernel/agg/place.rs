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

//! Aggregates that keep the value of one row, which the row's place or another
//! argument chooses: `first`, `last`, `first_not_null`, `last_not_null`, `arg_min`
//! and `arg_max`, over values of a fixed size.
//!
//! The last argument is the order token of each row, which no other row has and
//! which is never the smallest LONG: that is the token of a group with no rows.

use crate::kernel::agg::extreme::Extremal;
use crate::kernel::agg::fold::{argument, each_pair, each_row, each_row_from, Column, RUN};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::runs::any;
use crate::kernel::agg::types::{Bool, Nullable, Uuid, LONG_NULL};
use crate::kernel::agg::{Aggregate, Finish, SharedState, SharedStates, State, States, Takes};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::simd::cmp::SimdPartialOrd;
use std::simd::Simd;

/// The token of no row.
pub const NO_TOKEN: i64 = LONG_NULL;

/// How a state chooses between its row and another. The state has the key of the
/// row it keeps and its token.
pub trait Choice: Copy + Default + Send + Sync + 'static {
    /// What the family compares of a row, besides its token.
    type Key: Nullable;
    /// Whether the key is an argument, between the value and the token.
    const KEYED: bool;
    /// Whether the key is that of the value, see [`Choice::key_of`].
    const READS_VALUE: bool = false;
    /// Whether later rows win.
    const IS_LAST: bool = false;
    /// Whether loading far states ahead pays. For `arg_max(DOUBLE, TIMESTAMP)` of 5 million
    /// groups it does, 7.4 ns per row instead of 11.7.
    const LOADS_AHEAD: bool = true;

    /// The key of a row by its value.
    #[inline(always)]
    fn key_of(_is_null: bool) -> Self::Key {
        Self::Key::NULL
    }

    /// Whether the row of `key` and `token` replaces the one a state keeps.
    fn wins(key: Self::Key, token: i64, kept_key: Self::Key, kept_token: i64) -> bool;

    /// Whether neither the row of `token` nor one further away from the family's end of the
    /// input replaces the row a state keeps, see [`Aggregate::is_settled`].
    #[inline(always)]
    fn is_settled(_token: i64, _kept: (Self::Key, i64)) -> bool {
        false
    }

    /// The one of many rows that replaces the one a state keeps in the end, if any does.
    /// A family whose key is no argument gets no `keys`; `is_null` tells whether the value
    /// of a row is NULL.
    fn best<S: IsaSimd>(
        simd: S,
        keys: &[Self::Key],
        tokens: &[i64],
        kept: (Self::Key, i64),
        is_null: impl Fn(usize) -> bool,
    ) -> Option<usize>;

    /// Dispatches [`Best`] without monomorphizing on value type `T` for choices that ignore
    /// `is_null` ([`ByToken`] and [`ByKey`]).
    fn dispatch_best<T: Nullable>(
        tier: Tier,
        choices: Choices<'_, Self>,
        sel: Sel<'_>,
        kept: Chosen<Self>,
        _values: &Column<'_, T>,
    ) -> Option<(usize, Chosen<Self>)> {
        dispatch(tier, Best { choices, sel, kept, is_null: unused_is_null })
    }
}

/// Shared zero-sized null predicate for choices whose [`Choice::best`] never inspects values.
#[inline(always)]
pub(super) fn unused_is_null(_: usize) -> bool {
    false
}

/// `first`, or `last` for `IS_LAST`.
#[derive(Copy, Clone, Default)]
pub struct ByToken<const IS_LAST: bool>;

/// Whether a row of `token` comes before the kept one, or after it for `IS_LAST`.
#[inline(always)]
pub fn is_nearer<const IS_LAST: bool>(token: i64, kept: i64) -> bool {
    if IS_LAST {
        token > kept
    } else {
        // the token of no row wraps to the largest
        (token.wrapping_sub(1)) < kept.wrapping_sub(1)
    }
}

/// Whether one of `tokens` is nearer than `kept`.
/// Runs out of line in the active SIMD tier so every `Best<C, N>` shares one compiled scan per
/// direction (`IS_LAST`).
#[inline(always)]
fn has_nearer<const IS_LAST: bool, S: IsaSimd>(simd: S, tokens: &[i64], kept: i64) -> bool {
    if tokens.is_empty() {
        return false;
    }
    if !IS_LAST && kept == NO_TOKEN {
        return true;
    }
    simd.call(HasNearer::<IS_LAST> { tokens, kept })
}

struct HasNearer<'a, const IS_LAST: bool> {
    tokens: &'a [i64],
    kept: i64,
}

impl<const IS_LAST: bool> SimdTask for HasNearer<'_, IS_LAST> {
    type Output = bool;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> bool {
        const LANES: usize = 8;
        let Self { tokens, kept } = self;
        if IS_LAST {
            any(
                simd,
                tokens,
                NO_TOKEN,
                #[inline(always)]
                |tokens: Simd<i64, LANES>| tokens.simd_gt(Simd::splat(kept)),
            )
        } else {
            let is_nearer = #[inline(always)]
            |tokens: Simd<i64, LANES>| tokens.simd_lt(Simd::splat(kept));
            any(simd, tokens, i64::MAX, is_nearer)
        }
    }
}

impl<const IS_LAST: bool> Choice for ByToken<IS_LAST> {
    type Key = Bool;
    const KEYED: bool = false;
    const IS_LAST: bool = IS_LAST;
    /// `last(LONG)` of 100,000 groups takes 1.1 ns per row with it and 0.8 without, and of 5
    /// million 3.5 and 3.0.
    const LOADS_AHEAD: bool = false;

    #[inline(always)]
    fn wins(_key: Self::Key, token: i64, _kept_key: Self::Key, kept_token: i64) -> bool {
        is_nearer::<IS_LAST>(token, kept_token)
    }

    #[inline(always)]
    fn is_settled(token: i64, (_, kept): (Self::Key, i64)) -> bool {
        !is_nearer::<IS_LAST>(token, kept)
    }

    #[inline(always)]
    fn best<S: IsaSimd>(
        simd: S,
        _keys: &[Self::Key],
        tokens: &[i64],
        (_, kept): (Self::Key, i64),
        _is_null: impl Fn(usize) -> bool,
    ) -> Option<usize> {
        nearest::<IS_LAST, S>(
            simd,
            tokens,
            kept,
            #[inline(always)]
            |_| true,
        )
    }
}

/// The first row of the nearest token, among those for which `is_candidate` holds, if it
/// is nearer than `kept`.
///
/// The rows of a batch mostly come in the order of their tokens, or in the reverse one: it
/// takes the row at the end where the nearest is then, and makes sure that no other wins.
#[inline(always)]
fn nearest<const IS_LAST: bool, S: IsaSimd>(
    simd: S,
    tokens: &[i64],
    kept: i64,
    is_candidate: impl Fn(usize) -> bool,
) -> Option<usize> {
    if !has_nearer::<IS_LAST, S>(simd, tokens, kept) {
        return None;
    }
    let is_at_end = (tokens.first() <= tokens.last()) == IS_LAST;
    let (near, has_better) = if is_at_end {
        let mut found = None;
        for row in (0..tokens.len()).rev() {
            if is_candidate(row) {
                found = Some(row);
                break;
            }
        }
        let near = found?;
        // a row before it wins with the same token, too
        let past = if IS_LAST { -1 } else { 1 };
        let bound = tokens.get(near)?.wrapping_add(past);
        (
            near,
            has_nearer::<IS_LAST, S>(simd, tokens.get(..near)?, bound),
        )
    } else {
        let mut found = None;
        for row in 0..tokens.len() {
            if is_candidate(row) {
                found = Some(row);
                break;
            }
        }
        let near = found?;
        let others = tokens.get(near + 1..)?;
        (
            near,
            has_nearer::<IS_LAST, S>(simd, others, *tokens.get(near)?),
        )
    };
    let mut best = (near, *tokens.get(near)?);
    if has_better {
        let mut chosen: Option<(usize, i64)> = None;
        for (row, &token) in tokens.iter().enumerate() {
            if !is_candidate(row) {
                continue;
            }
            match chosen {
                None => chosen = Some((row, token)),
                Some((_, best_token)) if is_nearer::<IS_LAST>(token, best_token) => {
                    chosen = Some((row, token));
                }
                Some(_) => {}
            }
        }
        best = chosen?;
    }
    is_nearer::<IS_LAST>(best.1, kept).then_some(best.0)
}

/// `first_not_null`, or `last_not_null` for `IS_LAST`: the first or last row with a value,
/// and the first row of a group without values. The key tells whether a row has none.
#[derive(Copy, Clone, Default)]
pub struct NotNull<const IS_LAST: bool>;

impl<const IS_LAST: bool> Choice for NotNull<IS_LAST> {
    type Key = Bool;
    const KEYED: bool = false;
    const READS_VALUE: bool = true;

    #[inline(always)]
    fn key_of(is_null: bool) -> Bool {
        Bool(is_null as u8)
    }

    #[inline(always)]
    fn wins(Bool(is_null): Bool, token: i64, Bool(is_kept_null): Bool, kept_token: i64) -> bool {
        // most rows lose to a value of the state, whatever theirs is
        if is_kept_null == 0 && !is_nearer::<IS_LAST>(token, kept_token) {
            return false;
        }
        if is_null != 0 {
            (is_kept_null != 0) & is_nearer::<false>(token, kept_token)
        } else {
            (is_kept_null != 0) | is_nearer::<IS_LAST>(token, kept_token)
        }
    }

    #[inline(always)]
    fn is_settled(token: i64, (Bool(is_kept_null), kept): (Bool, i64)) -> bool {
        is_kept_null == 0 && !is_nearer::<IS_LAST>(token, kept)
    }

    #[inline(always)]
    fn best<S: IsaSimd>(
        simd: S,
        _keys: &[Bool],
        tokens: &[i64],
        (Bool(is_kept_null), kept): (Bool, i64),
        is_null: impl Fn(usize) -> bool,
    ) -> Option<usize> {
        let bound = if is_kept_null == 0 { kept } else { NO_TOKEN };
        if let Some(row) = nearest::<IS_LAST, S>(
            simd,
            tokens,
            bound,
            #[inline(always)]
            |row| !is_null(row),
        ) {
            return Some(row);
        }
        if is_kept_null == 0 {
            return None;
        }
        nearest::<false, S>(
            simd,
            tokens,
            kept,
            #[inline(always)]
            |_| true,
        )
    }

    fn dispatch_best<T: Nullable>(
        tier: Tier,
        choices: Choices<'_, Self>,
        sel: Sel<'_>,
        kept: Chosen<Self>,
        values: &Column<'_, T>,
    ) -> Option<(usize, Chosen<Self>)> {
        let is_null = #[inline(always)]
        |row| values.at(row).is_null();
        dispatch(tier, Best { choices, sel, kept, is_null })
    }
}

/// A key of `arg_min` and `arg_max`.
pub trait Ranked: Nullable + PartialOrd + Send + Sync {
    /// The smallest of `keys` that are not NULL, or the greatest for `IS_MAX`, else NULL.
    fn extreme<const IS_MAX: bool, S: IsaSimd>(simd: S, keys: &[Self]) -> Self;
}

macro_rules! ranked {
    ($($ty:ty),*) => {$(
        impl Ranked for $ty {
            #[inline(always)]
            fn extreme<const IS_MAX: bool, S: IsaSimd>(simd: S, keys: &[Self]) -> Self {
                Self::out::<IS_MAX>(Self::best::<IS_MAX, S>(simd, keys))
            }
        }
    )*};
}

ranked!(f64, i32, i64);

impl Ranked for Uuid {
    #[inline(always)]
    fn extreme<const IS_MAX: bool, S: IsaSimd>(_simd: S, keys: &[Self]) -> Self {
        keys.iter().fold(Self::NULL, |best, &key| {
            let is_better = best.is_null() || if IS_MAX { key > best } else { key < best };
            if is_better && !key.is_null() {
                key
            } else {
                best
            }
        })
    }
}

/// `arg_min`, or `arg_max` for `IS_MAX`: the row of the best key, and of several the
/// first one. A NULL key never wins.
#[derive(Copy, Clone, Default)]
pub struct ByKey<K, const IS_MAX: bool>(PhantomData<K>);

impl<K: Ranked, const IS_MAX: bool> Choice for ByKey<K, IS_MAX> {
    type Key = K;
    const KEYED: bool = true;

    #[inline(always)]
    fn wins(key: K, token: i64, kept_key: K, kept_token: i64) -> bool {
        let is_better = if IS_MAX {
            key > kept_key
        } else {
            key < kept_key
        };
        !key.is_null()
            & (kept_key.is_null() | is_better | ((key == kept_key) & (token < kept_token)))
    }

    /// The best key comes first, and then the first of its rows, which only a batch with a
    /// better key or an earlier token has to find.
    #[inline(always)]
    fn best<S: IsaSimd>(
        simd: S,
        keys: &[K],
        tokens: &[i64],
        (kept_key, kept_token): (K, i64),
        _is_null: impl Fn(usize) -> bool,
    ) -> Option<usize> {
        let key = K::extreme::<IS_MAX, S>(simd, keys);
        if !Self::wins(key, NO_TOKEN, kept_key, kept_token) {
            return None;
        }
        let kept_token = if key == kept_key {
            kept_token
        } else {
            NO_TOKEN
        };
        nearest::<false, S>(
            simd,
            tokens,
            kept_token,
            #[inline(always)]
            |row| keys.get(row) == Some(&key),
        )
    }
}

/// The state of [`Place`] by token.
#[derive(Copy, Clone)]
#[repr(C, packed)]
struct Kept<T: Copy> {
    token: i64,
    value: T,
}

/// The state of [`Place`] by key.
#[derive(Copy, Clone)]
#[repr(C, packed)]
struct KeptByKey<T: Copy, K: Copy> {
    value: T,
    key: K,
    token: i64,
}

/// The aggregate of a [`Choice`] over values of type `T`.
pub struct Place<T, C> {
    tier: Tier,
    types: PhantomData<(T, C)>,
}

/// The key and token of a row or a state.
pub type Chosen<C> = (<C as Choice>::Key, i64);

/// The keys and tokens of a batch, whose arguments follow the value.
pub struct Choices<'a, C: Choice> {
    keys: Option<Column<'a, C::Key>>,
    tokens: Column<'a, i64>,
}

impl<C: Choice> Copy for Choices<'_, C> {}

impl<C: Choice> Clone for Choices<'_, C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, C: Choice> Choices<'a, C> {
    pub fn of(args: &'a [Vector], sel: Sel) -> KernelResult<Self> {
        let keys = match C::KEYED {
            true => Some(Column::of(argument(args, 1)?, sel)?),
            false => None,
        };
        let tokens = Column::of(argument(args, 1 + C::KEYED as usize)?, sel)?;
        Ok(Self { keys, tokens })
    }

    #[inline(always)]
    pub fn at(&self, row: usize) -> Chosen<C> {
        let key = match &self.keys {
            Some(keys) => keys.at(row),
            None => C::Key::NULL,
        };
        (key, self.tokens.at(row))
    }

    fn is_dense(&self) -> bool {
        self.tokens.is_dense() && self.keys.as_ref().is_none_or(Column::is_dense)
    }

    /// The key and the token of `row`.
    ///
    /// # Safety
    /// The columns are dense and have a value for the row.
    #[inline(always)]
    pub unsafe fn get(&self, row: usize) -> Chosen<C> {
        // SAFETY: forwarded to the caller.
        unsafe {
            let key = match &self.keys {
                Some(keys) => keys.get(row),
                None => C::Key::NULL,
            };
            (key, self.tokens.get(row))
        }
    }

    /// The row of `sel` that replaces the one of `kept` when all of them come, if any
    /// does, with what a state keeps of it. `is_null` tells whether the value of a row is
    /// NULL. Compiled for the CPU's SIMD tier.
    #[inline(always)]
    fn best<S: IsaSimd>(
        &self,
        simd: S,
        sel: Sel,
        kept: Chosen<C>,
        is_null: impl Fn(usize) -> bool,
    ) -> Option<(usize, Chosen<C>)> {
        let chosen = |row| match C::READS_VALUE {
            true => (C::key_of(is_null(row)), self.tokens.at(row)),
            false => self.at(row),
        };
        let keys = match &self.keys {
            Some(keys) => keys.dense(),
            None => Some(&[][..]),
        };
        if let (Sel::All(_), Some(keys), Some(tokens)) = (sel, keys, self.tokens.dense()) {
            let row = C::best(simd, keys, tokens, kept, &is_null)?;
            return Some((row, chosen(row)));
        }
        let mut best = None;
        let mut kept = kept;
        let mut keys = [const { MaybeUninit::uninit() }; RUN];
        let mut tokens = [const { MaybeUninit::uninit() }; RUN];
        let len = sel.len();
        for from in (0..len).step_by(RUN) {
            let count = (len - from).min(RUN);
            let (keys, tokens) = (keys.get_mut(..count)?, tokens.get_mut(..count)?);
            for (index, (key, token)) in keys.iter_mut().zip(tokens.iter_mut()).enumerate() {
                let row = self.at(sel.row(from + index));
                key.write(row.0);
                token.write(row.1);
            }
            // SAFETY: the loop wrote all of them.
            let (keys, tokens) = unsafe { (keys.assume_init_ref(), tokens.assume_init_ref()) };
            let is_null = |index| is_null(sel.row(from + index));
            if let Some(index) = C::best(simd, keys, tokens, kept, is_null) {
                let row = sel.row(from + index);
                kept = chosen(row);
                best = Some((row, kept));
            }
        }
        best
    }
}

/// [`Choices::best`] for `tier`.
pub struct Best<'a, C: Choice, N> {
    pub choices: Choices<'a, C>,
    pub sel: Sel<'a>,
    pub kept: Chosen<C>,
    pub is_null: N,
}

impl<C: Choice, N: Fn(usize) -> bool> SimdTask for Best<'_, C, N> {
    type Output = Option<(usize, Chosen<C>)>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> Self::Output {
        self.choices.best(simd, self.sel, self.kept, self.is_null)
    }
}

impl<T: Nullable, C: Choice> Place<T, C> {
    pub fn new(tier: Tier) -> Self {
        Self { tier, types: PhantomData }
    }

    #[inline(always)]
    fn read(state: impl Into<SharedState>) -> (T, Chosen<C>) {
        let state = state.into();
        if C::KEYED {
            let kept = state.read::<KeptByKey<T, C::Key>>();
            (kept.value, (kept.key, kept.token))
        } else {
            let Kept { token, value } = state.read::<Kept<T>>();
            (value, (Self::key_of(value), token))
        }
    }

    /// The key of a row whose key is no argument.
    #[inline(always)]
    fn key_of(value: T) -> C::Key {
        C::key_of(C::READS_VALUE && value.is_null())
    }

    #[inline(always)]
    fn write(state: State, value: T, (key, token): Chosen<C>) {
        if C::KEYED {
            state.write(KeptByKey { value, key, token });
        } else {
            state.write(Kept { token, value });
        }
    }

    #[inline(always)]
    fn wins(row: Chosen<C>, kept: Chosen<C>) -> bool {
        C::wins(row.0, row.1, kept.0, kept.1)
    }

    /// Lets the state keep a row if the row wins.
    #[inline(always)]
    fn take(state: State, value: T, (key, token): Chosen<C>) {
        let key = if C::READS_VALUE {
            Self::key_of(value)
        } else {
            key
        };
        if Self::wins((key, token), Self::read(state).1) {
            Self::write(state, value, (key, token));
        }
    }
}

impl<T: Nullable + Send + Sync, C: Choice> Aggregate for Place<T, C> {
    fn state_size(&self) -> usize {
        if C::KEYED {
            size_of::<KeptByKey<T, C::Key>>()
        } else {
            size_of::<Kept<T>>()
        }
    }

    fn init(&self, states: States) {
        for state in states.iter() {
            Self::write(state, T::NULL, (C::Key::NULL, NO_TOKEN));
        }
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<T>::of(argument(args, 0)?, sel)?;
        let choices = Choices::<C>::of(args, sel)?;
        if matches!(sel, Sel::All(_)) && values.is_dense() && choices.is_dense() {
            return each_row(
                states,
                C::LOADS_AHEAD && states.is_far(),
                sel,
                // SAFETY: the columns are dense and of the rows of the batch.
                #[inline(always)]
                |row| unsafe { (values.get(row), choices.get(row)) },
                #[inline(always)]
                |state, (value, row)| Self::take(state, value, row),
            );
        }
        each_row(
            states,
            C::LOADS_AHEAD && states.is_far(),
            sel,
            #[inline(always)]
            |row| (values.at(row), choices.at(row)),
            #[inline(always)]
            |state, (value, row)| Self::take(state, value, row),
        )
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<T>::of(argument(args, 0)?, sel)?;
        let choices = Choices::<C>::of(args, sel)?;
        let kept = Self::read(state).1;
        if let Some((row, chosen)) = C::dispatch_best(self.tier, choices, sel, kept, &values) {
            Self::write(state, values.at(row), chosen);
        }
        Ok(())
    }

    fn reads(&self, args: &[Vector], row: usize, state: Option<State>) -> KernelResult<bool> {
        if C::READS_VALUE {
            return Ok(true);
        }
        let row = Choices::<C>::of(args, Sel::Rows(&[]))?.at(row);
        let kept = state.map_or((C::Key::NULL, NO_TOKEN), |state| Self::read(state).1);
        Ok(Self::wins(row, kept))
    }

    fn is_settled(&self, state: State, token: i64) -> bool {
        C::is_settled(token, Self::read(state).1)
    }

    fn takes(&self) -> Option<&dyn Takes> {
        match C::READS_VALUE {
            true => None,
            false => Some(self),
        }
    }

    fn merge(&self, into: States, from: SharedStates, _heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let (value, row) = Self::read(from);
            if Self::wins(row, Self::read(into).1) {
                Self::write(into, value, row);
            }
            Ok(())
        })
    }
}

impl<T: Nullable + Send + Sync, C: Choice> Finish for Place<T, C> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let out = out.dense::<T>(states.len())?;
        for (state, out) in states.iter().zip(out) {
            *out = Self::read(state).0;
        }
        Ok(())
    }
}

/// Lists the places in the selection of the rows that `takes` says their state takes, for
/// [`Takes::decide`]. `at` loads what it needs of a row.
#[inline(always)]
pub fn list_taken<R>(
    is_back: bool,
    states: States,
    is_far: bool,
    sel: Sel,
    at: impl Fn(usize) -> R,
    taken: &mut [u32],
    mut takes: impl FnMut(State, R) -> bool,
) -> KernelResult<usize> {
    if taken.len() < sel.len() {
        return Err(KernelError::invalid(
            "no room for the rows that states take",
        ));
    }
    let mut count = 0;
    let (mut place, step) = match is_back {
        true => (sel.len() as u32, -1),
        false => (u32::MAX, 1),
    };
    each_row_from(
        is_back,
        states,
        is_far,
        sel,
        at,
        #[inline(always)]
        |state, row| {
            place = place.wrapping_add_signed(step);
            // most rows of few groups lose and most of many win: no branch tells which
            if let Some(taken) = taken.get_mut(count) {
                *taken = place;
            }
            count += takes(state, row) as usize;
        },
    )?;
    Ok(count)
}

impl<T: Nullable + Send + Sync, C: Choice> Takes for Place<T, C> {
    fn decide(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        taken: &mut [u32],
        is_back: bool,
    ) -> KernelResult<usize> {
        let choices = Choices::<C>::of(args, sel)?;
        let is_far = C::LOADS_AHEAD && states.is_far();
        let row_of = |row| choices.at(row);
        list_taken(is_back, states, is_far, sel, row_of, taken, |state, row| {
            let (value, kept) = Self::read(state);
            let is_taken = Self::wins(row, kept);
            if is_taken {
                Self::write(state, value, row);
            }
            is_taken
        })
    }

    fn apply(
        &self,
        values: &Vector,
        taken: &[u32],
        states: States,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<T>::of(values, Sel::All(taken.len()))?;
        for (index, &row) in taken.iter().enumerate() {
            if let Some(state) = states.get(row as usize) {
                Self::write(state, values.at(index), Self::read(state).1);
            }
        }
        Ok(())
    }
}
