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

//! Prices from the levels of an order book, except those the
//! levels of which are arrays.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::blocks::{map, Lanes64, Operand, Source};
use crate::kernel::expr::ops::kernels::{sparse, splat, LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Staging};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdFloat;
use std::simd::{Mask, Select};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// Basis points per unit.
const BASIS_POINTS: f64 = 10_000.0;

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let count = raw.args.len();
    let run: KernelFn = match (raw.name, count) {
        ("MID_PRICE", 2) => mid_price,
        ("SPREAD", 2) => spread,
        ("SPREAD_BPS", 2) => spread_bps,
        ("WEIGHTED_MID_PRICE", 4) => weighted_mid_price,
        // a target, and a size and a price for each level
        ("L2PRICE", 1..) if !count.is_multiple_of(2) => l2price,
        _ => return Ok(None),
    };
    for index in 0..count {
        if cx.arg_type(raw, index)?.tag() == tag::ARRAY {
            return Ok(None);
        }
        convert_arg(raw, cx, index, SqlType::DOUBLE, Mode::Implicit, conversions)?;
    }
    let kernel = Kernel::new("PRICE", run, false);
    Ok(Some(if raw.name == "L2PRICE" {
        Op::Staged {
            kernel,
            staging: Staging { operand: level_operand, keep: keep_unfilled },
        }
    } else {
        Op::Kernel(kernel)
    }))
}

/// `f` of two prices, or NULL when one is NULL or infinite.
#[inline(always)]
fn of_prices(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(V<f64>, V<f64>) -> V<f64> + Copy,
) -> KernelResult<()> {
    map::<f64, f64, 2>(
        cx,
        [args.get(0)?, args.get(1)?],
        out,
        #[inline(always)]
        |[a, b]| known(a.is_finite() & b.is_finite(), f(a, b)),
    )
}

/// `price` in the lanes that are known, NULL in the others.
#[inline(always)]
fn known(is_known: Lanes64, price: V<f64>) -> V<f64> {
    is_known.select(price, splat(f64::NAN))
}

/// `FinanceUtils.mid`.
#[inline(always)]
fn mid(bid: V<f64>, ask: V<f64>) -> V<f64> {
    (ask + bid) / splat(2.0)
}

fn mid_price(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    of_prices(cx, args, out, mid)
}

/// `FinanceUtils.spread`.
fn spread(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    of_prices(
        cx,
        args,
        out,
        #[inline(always)]
        |bid, ask| ask - bid,
    )
}

/// `FinanceUtils.spreadBps`.
fn spread_bps(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    of_prices(
        cx,
        args,
        out,
        #[inline(always)]
        |bid, ask| (ask - bid) / mid(bid, ask) * splat(BASIS_POINTS),
    )
}

/// `FinanceUtils.weightedMid`: the prices weighted by the sizes on the other
/// side.
fn weighted_mid_price(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map::<f64, f64, 4>(
        cx,
        [args.get(0)?, args.get(1)?, args.get(2)?, args.get(3)?],
        out,
        #[inline(always)]
        |[bid_size, bid, ask, ask_size]| {
            let is_known =
                bid_size.is_finite() & bid.is_finite() & ask.is_finite() & ask_size.is_finite();
            let imbalance = bid_size / (bid_size + ask_size);
            known(is_known, ask * imbalance + bid * (splat(1.0) - imbalance))
        },
    )
}

/// The target and the first level, then a level at a time.
fn level_operand(stage: usize, at: usize) -> Option<usize> {
    match stage {
        0 => (at < 3).then_some(at),
        _ => (at < 2).then_some(2 * stage + 1 + at),
    }
}

/// The rows whose target the levels of the stages do not fill, from the first
/// one on.
fn keep_unfilled(
    _: Tier,
    args: &Args,
    levels: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let target = args.get(0)?.per_row::<f64>(rows)?;
    sel.try_for_each(|row| {
        let mut size = 0.0;
        for level in 0..levels.end {
            size += args.get(2 * level + 1)?.per_row::<f64>(rows)?.at(row);
            if size >= target.at(row) {
                return Ok(());
            }
        }
        Ok(kept.push(row as u32)?)
    })
}

/// The blocks of rows [`l2price`] computes level by level.
const BLOCKS: usize = 32;

/// The average price of the target amount over
/// the levels that fill it, NULL when they do not.
fn l2price(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let mut is_scalar = true;
    for index in 0..args.len() {
        is_scalar &= args.get(index)?.is_scalar();
    }
    let (rows, sel) = if is_scalar {
        (1, Sel::All(1))
    } else {
        match sparse(cx.sel, cx.rows) {
            Some(selected) => (cx.rows, Sel::Rows(selected)),
            None => (cx.rows, Sel::All(cx.rows)),
        }
    };
    let values = out.dense::<f64>(rows)?;
    dispatch(cx.tier, Prices { args, rows, sel, values })?;
    if is_scalar {
        out.share_first()?;
    }
    Ok(())
}

struct Prices<'a, 'b> {
    args: &'a Args<'b>,
    rows: usize,
    sel: Sel<'a>,
    values: &'a mut [f64],
}

/// What the levels so far filled of the targets of a block of rows.
#[derive(Copy, Clone)]
struct Fill {
    target: V<f64>,
    /// The size of the levels, and what is left to fill.
    size: V<f64>,
    remaining: V<f64>,
    /// The cost of the levels.
    cost: V<f64>,
    is_filled: Lanes64,
    price: V<f64>,
}

impl Fill {
    #[inline(always)]
    fn new(target: V<f64>, cost: f64) -> Self {
        Self {
            target,
            size: splat(0.0),
            remaining: target,
            cost: splat(cost),
            is_filled: Mask::splat(false),
            price: splat(f64::NAN),
        }
    }

    #[inline(always)]
    fn add(&mut self, size: V<f64>, price: V<f64>, is_first: bool) {
        self.size += size;
        let fills = self.size.simd_ge(self.target) & !self.is_filled;
        // the first level alone sets the price it has, not one it computes
        let average = if is_first {
            price
        } else {
            (self.cost + self.remaining * price) / self.target
        };
        self.price = fills.select(average, self.price);
        self.is_filled |= fills;
        self.cost += size * price;
        self.remaining -= size;
    }
}

/// The values of the rows of `sel` from the one at `block * LANES`.
#[inline(always)]
fn load(sel: Sel, operand: &Operand<f64>, block: usize) -> V<f64> {
    match sel {
        Sel::All(_) => operand.block(block),
        Sel::Rows(selected) => {
            let from = block * LANES;
            operand.pick(&selected[from..selected.len().min(from + LANES)])
        }
    }
}

impl SimdTask for Prices<'_, '_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { args, rows, sel, values } = self;
        let levels = args.len() / 2;
        // Java's functions of up to 5 levels start with the first product,
        // whose sign a zero keeps
        let cost = if levels <= 5 { -0.0 } else { 0.0 };
        let target = Operand::<f64>::of(args.get(0)?, rows)?;
        let count = sel.len().div_ceil(LANES);
        for first in (0..count).step_by(BLOCKS) {
            let blocks = first..count.min(first + BLOCKS);
            let mut fills = [Fill::new(splat(0.0), cost); BLOCKS];
            for (fill, block) in fills.iter_mut().zip(blocks.clone()) {
                *fill = Fill::new(load(sel, &target, block), cost);
            }
            for level in 0..levels {
                let sizes = Operand::<f64>::of(args.get(2 * level + 1)?, rows)?;
                let prices = Operand::<f64>::of(args.get(2 * level + 2)?, rows)?;
                for (fill, block) in fills.iter_mut().zip(blocks.clone()) {
                    let (size, price) = (load(sel, &sizes, block), load(sel, &prices, block));
                    fill.add(size, price, level == 0);
                }
            }
            for (fill, block) in fills.iter().zip(blocks) {
                let from = block * LANES;
                for (index, price) in (from..sel.len()).zip(fill.price.to_array()) {
                    if let Some(value) = values.get_mut(sel.row(index)) {
                        *value = price;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_evaluate_one_at_a_time() {
        let stage =
            |stage| -> Vec<usize> { (0..).map_while(|at| level_operand(stage, at)).collect() };
        assert_eq!(stage(0), [0, 1, 2]);
        assert_eq!(stage(1), [3, 4]);
        assert_eq!(stage(7), [15, 16]);
    }
}
