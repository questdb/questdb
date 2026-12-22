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

//! The elementary functions of fdlibm 5.3 in vector code: `sin`, `cos`,
//! `tan`, `asin`, `acos`, `atan`, `atan2`, `exp`, `log`, `log10` and `pow`
//! over [`LANES`] doubles at once.
//!
//! # Results
//!
//! Every lane returns the bits that fdlibm, and so Java's `StrictMath`,
//! returns for its argument; only the payload of a NaN may differ. A lane
//! performs the floating-point operations of the scalar algorithm in the
//! scalar order, and the algorithms use no fused multiply-add and no library
//! call beyond the exact `sqrt`, so every tier and every platform returns the
//! same bits.
//!
//! # Structure
//!
//! fdlibm branches on the argument; vector code cannot. Each function here
//! keeps fdlibm's arithmetic and changes only how a lane reaches its branch:
//!
//! - **One main path for the common arguments.** Every lane runs it. Where
//!   fdlibm picks between short alternatives (the forms of a kernel, the
//!   interval of an argument reduction), every lane computes each and a
//!   mask selects its own; where alternatives differ only in constants, the
//!   mask selects the constants and the lane computes once. Alternatives
//!   that fdlibm writes apart but that give the same bits, such as `exp`
//!   with `k = 0` and with `k != 0`, share one formula; the comments say why
//!   the bits agree.
//! - **Rare arguments on a cold path.** Zeros, infinities and NaNs, huge
//!   trigonometric arguments, results that overflow, underflow or turn
//!   subnormal, and the special cases of `pow` and `atan2` take a test of a
//!   mask, which predicts well, and then a path that fixes only their lanes:
//!   in vector code where it is short, or through the scalar fdlibm
//!   functions per lane where it is long.
//!
//! The main path computes garbage in lanes that the cold path replaces; no
//! operation here can trap or panic on any input: the float operations are
//! IEEE, the integer ones wrap, and vector shifts mask their amount.
//!
//! The algorithms and constants come from fdlibm, which carries this notice:
//!
//! > Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//! >
//! > Developed at SunSoft, a Sun Microsystems, Inc. business.
//! > Permission to use, copy, modify, and distribute this
//! > software is freely granted, provided that this notice
//! > is preserved.

// fdlibm makes a NaN with `x - x`, which propagates the payload of a NaN
// argument.
#![allow(clippy::eq_op)]

use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd, StdFloat};

use crate::kernel::expr::ops::fdlibm::{
    self as scalar, AT, ATANHI, ATANLO, BP, C1, C2, C3, C4, C5, C6, CP, CP_H, CP_L, DP_H, DP_L,
    HUGE, INVLN2, INVPIO2, IVLN10, L1, L2, L3, L4, L5, L6, LG1, LG2, LG2_FULL, LG2_H, LG2_L, LG3,
    LG4, LG5, LG6, LG7, LN2HI, LN2LO, LN2_HI, LN2_LO, LOG10_2HI, LOG10_2LO, ONE_THIRD, O_THRESHOLD,
    P1, P2, P3, P4, P5, PI, PIO2_1, PIO2_1T, PIO2_2, PIO2_2T, PIO2_3, PIO2_3T, PIO2_HI, PIO2_LO,
    PIO4, PIO4LO, PIO4_HI, PI_LO, PI_O_2, PS0, PS1, PS2, PS3, PS4, PS5, QS1, QS2, QS3, QS4, S1, S2,
    S3, S4, S5, S6, T, TWO53, TWO54, TWOM1000, U_THRESHOLD,
};
use crate::kernel::expr::ops::kernels::LANES;

type F = Simd<f64, LANES>;
type I = Simd<i64, LANES>;
type M = Mask<i64, LANES>;

#[inline(always)]
fn f(value: f64) -> F {
    F::splat(value)
}

#[inline(always)]
fn n(value: i64) -> I {
    I::splat(value)
}

/// The high words, sign-extended: fdlibm's `__HI(x)` as `int`.
#[inline(always)]
fn hi(x: F) -> I {
    x.to_bits().cast::<i64>() >> 32
}

/// The low words, zero-extended: fdlibm's `__LO(x)` as `unsigned`.
#[inline(always)]
fn lo(x: F) -> I {
    (x.to_bits() & Simd::splat(0xffff_ffff)).cast::<i64>()
}

/// `x` with its high words replaced by the low 32 bits of `high`.
#[inline(always)]
fn with_hi(x: F, high: I) -> F {
    F::from_bits((x.to_bits() & Simd::splat(0xffff_ffff)) | (high.cast::<u64>() << 32))
}

/// The doubles whose high words are the low 32 bits of `high` and whose low
/// words are zero.
#[inline(always)]
fn from_hi(high: I) -> F {
    F::from_bits(high.cast::<u64>() << 32)
}

/// `x` with its low words zero: fdlibm's `__LO(x) = 0`.
#[inline(always)]
fn clear_lo(x: F) -> F {
    F::from_bits(x.to_bits() & Simd::splat(0xffff_ffff_0000_0000))
}

/// The lanes of `lanes` where `x` is a number. A NaN is a NULL, which columns
/// have many of: no function takes its lane apart.
#[inline(always)]
fn numbers(lanes: M, x: F) -> M {
    lanes & !x.is_nan()
}

/// Replaces the lanes of `out` that `lanes` sets with `scalar(x)`.
#[cold]
#[inline(never)]
fn per_lane1(x: F, out: F, lanes: M, scalar: fn(f64) -> f64) -> F {
    let xs = x.to_array();
    let mut values = out.to_array();
    let mut bits = lanes.to_bitmask();
    while bits != 0 {
        let lane = bits.trailing_zeros() as usize;
        values[lane] = scalar(xs[lane]);
        bits &= bits - 1;
    }
    F::from_array(values)
}

/// [`per_lane1`] for a function of two arguments.
#[cold]
#[inline(never)]
fn per_lane2(x: F, y: F, out: F, lanes: M, scalar: fn(f64, f64) -> f64) -> F {
    let (xs, ys) = (x.to_array(), y.to_array());
    let mut values = out.to_array();
    let mut bits = lanes.to_bitmask();
    while bits != 0 {
        let lane = bits.trailing_zeros() as usize;
        values[lane] = scalar(xs[lane], ys[lane]);
        bits &= bits - 1;
    }
    F::from_array(values)
}

// ---------------------------------------------------------------------------
// sin, cos, tan
// ---------------------------------------------------------------------------

/// `__kernel_sin(x, y, iy)` where `iy0` sets the lanes with `iy == 0`.
#[inline(always)]
fn kernel_sin(x: F, y: F, iy0: M) -> F {
    let ix = hi(x) & n(0x7fff_ffff);
    let z = x * x;
    let v = z * x;
    let r = f(S2) + z * (f(S3) + z * (f(S4) + z * (f(S5) + z * f(S6))));
    let exact_tail = x + v * (f(S1) + z * r);
    let with_tail = x - ((z * (f(0.5) * y - v * r) - y) - v * f(S1));
    // |x| < 2^-27 returns x; `(int) x == 0` holds there
    ix.simd_lt(n(0x3e40_0000))
        .select(x, iy0.select(exact_tail, with_tail))
}

/// `__kernel_cos(x, y)`.
#[inline(always)]
fn kernel_cos(x: F, y: F) -> F {
    let ix = hi(x) & n(0x7fff_ffff);
    let z = x * x;
    let r = z * (f(C1) + z * (f(C2) + z * (f(C3) + z * (f(C4) + z * (f(C5) + z * f(C6))))));
    let zr_xy = z * r - x * y;
    // |x| < 0.3
    let small = f(1.0) - (f(0.5) * z - zr_xy);
    // x/4, or 0.28125 for |x| > 0.78125
    let qx = ix
        .simd_gt(n(0x3fe9_0000))
        .select(f(0.28125), from_hi(ix - n(0x0020_0000)));
    let hz = f(0.5) * z - qx;
    let large = (f(1.0) - qx) - (hz - zr_xy);
    // |x| < 2^-27 returns 1
    ix.simd_lt(n(0x3e40_0000))
        .select(f(1.0), ix.simd_lt(n(0x3fd3_3333)).select(small, large))
}

/// `__kernel_tan(x, y, iy)` for `iy` 1 or -1.
#[inline(always)]
fn kernel_tan(x: F, y: F, iy: I) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    // |x| >= 0.6744: tan(x) from tan(pi/4 - x), on |x|
    let big = ix.simd_ge(n(0x3fe5_9428));
    let flip = big & hx.simd_lt(n(0));
    let (xa, ya) = (flip.select(-x, x), flip.select(-y, y));
    let x1 = big.select((f(PIO4) - xa) + (f(PIO4LO) - ya), x);
    let y1 = big.select(f(0.0), y);
    let z = x1 * x1;
    let w = z * z;
    let r = f(T[1]) + w * (f(T[3]) + w * (f(T[5]) + w * (f(T[7]) + w * (f(T[9]) + w * f(T[11])))));
    let v = z
        * (f(T[2]) + w * (f(T[4]) + w * (f(T[6]) + w * (f(T[8]) + w * (f(T[10]) + w * f(T[12]))))));
    let s = z * x1;
    let r = y1 + z * (s * (r + v) + y1);
    let r = r + f(T[0]) * s;
    let w = x1 + r;
    let iy_f = iy.cast::<f64>();
    // the one division of each form: w*w/(w+v) for big, -1/w for iy == -1
    let quotient = big.select(w * w, f(-1.0)) / big.select(w + iy_f, w);
    let sign = (n(1) - ((hx >> 30) & n(2))).cast::<f64>();
    let big_value = sign * (iy_f - f(2.0) * (x1 - (quotient - r)));
    // -1/(x+r), accurately
    let z_hi = clear_lo(w);
    let v = r - (z_hi - x1);
    let t = clear_lo(quotient);
    let inverse = t + quotient * ((f(1.0) + t * z_hi) + t * v);
    let out = big.select(big_value, iy.simd_eq(n(1)).select(w, inverse));
    // |x| < 2^-28
    let tiny = ix.simd_lt(n(0x3e30_0000));
    if tiny.any() {
        tiny.select(kernel_tan_tiny(x, y, iy, ix), out)
    } else {
        out
    }
}

/// `__kernel_tan` for `|x| < 2^-28`.
#[cold]
#[inline(never)]
fn kernel_tan_tiny(x: F, y: F, iy: I, ix: I) -> F {
    // -1/(x+y), accurately
    let w = x + y;
    let z = clear_lo(w);
    let v = y - (z - x);
    let a = f(-1.0) / w;
    let t = clear_lo(a);
    let inverse = t + a * ((f(1.0) + t * z) + t * v);
    let zero_cot = ((ix | lo(x)) | (iy + n(1))).simd_eq(n(0));
    zero_cot.select(f(1.0) / x.abs(), iy.simd_eq(n(1)).select(x, inverse))
}

/// `__ieee754_rem_pio2(x)` for the lanes with `pi/4 < |x| < Inf`: `(n, y0,
/// y1)` with `y0 + y1 = x - n*pi/2`. Other lanes hold garbage.
#[inline(always)]
fn rem_pio2(x: F, hx: I, ix: I) -> (I, F, F) {
    let t = x.abs();
    // |x| < 3pi/4: n = 1, with 33+53 bits of pi/2, or 33+33+53 near pi/2
    let z = t - f(PIO2_1);
    let at_pio2 = ix.simd_eq(n(0x3ff9_21fb));
    let near_z = at_pio2.select(z - f(PIO2_2), z);
    let near_tail = at_pio2.select(f(PIO2_2T), f(PIO2_1T));
    let near_y0 = near_z - near_tail;
    let near_y1 = (near_z - near_y0) - near_tail;
    // |x| <= 2^19 * pi/2
    let quadrants = (t * f(INVPIO2) + f(0.5)).cast::<i64>();
    let fq = quadrants.cast::<f64>();
    let w1 = fq * f(PIO2_1);
    let mut r = t - w1;
    let mut w = fq * f(PIO2_1T);
    let mut y0 = r - w;
    let medium = ix.simd_ge(n(0x4002_d97c)) & ix.simd_le(n(0x4139_21fb));
    // fdlibm skips the cancellation check when x is not near n*pi/2, which
    // it tests with a table of the high words of n*pi/2 for n < 32: those
    // are the high words of n*PIO2_1, the product `w1` already holds
    let near_multiple = quadrants.simd_ge(n(32)) | hi(w1).simd_eq(ix);
    let j = ix >> 20;
    let second = medium & near_multiple & (j - ((hi(y0) >> 20) & n(0x7ff))).simd_gt(n(16));
    if second.any() {
        (r, w, y0) = rem_pio2_cancelling(fq, j, (r, w, y0), second);
    }
    let y1 = (r - y0) - w;
    let beyond = ix.simd_ge(n(0x4002_d97c));
    let quadrants = beyond.select(quadrants, n(1));
    let y0 = beyond.select(y0, near_y0);
    let y1 = beyond.select(y1, near_y1);
    let negative = hx.simd_lt(n(0));
    let mut out = (
        negative.select(-quadrants, quadrants),
        negative.select(-y0, y0),
        negative.select(-y1, y1),
    );
    // |x| > 2^19 * pi/2: Payne-Hanek, per lane
    let large = ix.simd_gt(n(0x4139_21fb)) & ix.simd_lt(n(0x7ff0_0000));
    if large.any() {
        out = rem_pio2_large(x, out, large);
    }
    out
}

/// The second and third iterations of the medium reduction, for the lanes
/// of `lanes` whose first iteration cancelled too many bits.
#[cold]
#[inline(never)]
fn rem_pio2_cancelling(fq: F, j: I, first: (F, F, F), lanes: M) -> (F, F, F) {
    let (r1, w1, y1) = first;
    // 2nd iteration, good to 118 bits
    let w = fq * f(PIO2_2);
    let r2 = r1 - w;
    let w2 = fq * f(PIO2_2T) - ((r1 - r2) - w);
    let y2 = r2 - w2;
    // 3rd iteration, 151 bits
    let third = lanes & (j - ((hi(y2) >> 20) & n(0x7ff))).simd_gt(n(49));
    let w = fq * f(PIO2_3);
    let r3 = r2 - w;
    let w3 = fq * f(PIO2_3T) - ((r2 - r3) - w);
    let y3 = r3 - w3;
    (
        third.select(r3, lanes.select(r2, r1)),
        third.select(w3, lanes.select(w2, w1)),
        third.select(y3, lanes.select(y2, y1)),
    )
}

#[cold]
#[inline(never)]
fn rem_pio2_large(x: F, reduced: (I, F, F), lanes: M) -> (I, F, F) {
    let xs = x.to_array();
    let (mut q, mut y0, mut y1) = (
        reduced.0.to_array(),
        reduced.1.to_array(),
        reduced.2.to_array(),
    );
    let mut bits = lanes.to_bitmask();
    while bits != 0 {
        let lane = bits.trailing_zeros() as usize;
        let (n, a, b) = scalar::rem_pio2(xs[lane]);
        (q[lane], y0[lane], y1[lane]) = (n as i64, a, b);
        bits &= bits - 1;
    }
    (I::from_array(q), F::from_array(y0), F::from_array(y1))
}

/// The reduction that `sin`, `cos` and `tan` share: `(n, y0, y1, small)`,
/// where `small` sets the lanes with `|x| <= pi/4`, which take `n = 0`,
/// `y0 = x` and `y1 = 0`.
#[inline(always)]
fn reduce(x: F, hx: I, ix: I) -> (I, F, F, M) {
    let small = ix.simd_le(n(0x3fe9_21fb));
    let (q, y0, y1) = rem_pio2(x, hx, ix);
    (
        small.select(n(0), q),
        small.select(x, y0),
        small.select(f(0.0), y1),
        small,
    )
}

/// The value of quadrant `q & 3` of the four.
#[inline(always)]
fn quadrant(q: I, q0: F, q1: F, q2: F, q3: F) -> F {
    let odd = (q & n(1)).simd_ne(n(0));
    let half = (q & n(2)).simd_ne(n(0));
    half.select(odd.select(q3, q2), odd.select(q1, q0))
}

/// The sine of `x`, as `StrictMath.sin`.
#[inline(always)]
pub fn sin(x: F) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    let (q, y0, y1, small) = reduce(x, hx, ix);
    // |x| <= pi/4 runs __kernel_sin(x, 0, 0), the others iy = 1
    let s = kernel_sin(y0, y1, small);
    let c = kernel_cos(y0, y1);
    let out = quadrant(q, s, c, -s, -c);
    // sin(Inf or NaN) is NaN
    ix.simd_ge(n(0x7ff0_0000)).select(x - x, out)
}

/// The cosine of `x`, as `StrictMath.cos`.
#[inline(always)]
pub fn cos(x: F) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    let (q, y0, y1, _) = reduce(x, hx, ix);
    let s = kernel_sin(y0, y1, M::splat(false));
    let c = kernel_cos(y0, y1);
    let out = quadrant(q, c, -s, -c, s);
    ix.simd_ge(n(0x7ff0_0000)).select(x - x, out)
}

/// The tangent of `x`, as `StrictMath.tan`.
#[inline(always)]
pub fn tan(x: F) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    let (q, y0, y1, _) = reduce(x, hx, ix);
    // iy = 1 for even n, -1 for odd; n = 0 for |x| <= pi/4
    let out = kernel_tan(y0, y1, n(1) - ((q & n(1)) << 1));
    ix.simd_ge(n(0x7ff0_0000)).select(x - x, out)
}

// ---------------------------------------------------------------------------
// asin, acos
// ---------------------------------------------------------------------------

/// The rational function `p/q` of `asin` and `acos`, at `t`.
#[inline(always)]
fn asin_ratio(t: F) -> F {
    let p = t * (f(PS0) + t * (f(PS1) + t * (f(PS2) + t * (f(PS3) + t * (f(PS4) + t * f(PS5))))));
    let q = f(1.0) + t * (f(QS1) + t * (f(QS2) + t * (f(QS3) + t * f(QS4))));
    p / q
}

/// The arcsine of `x`, as `StrictMath.asin`.
#[inline(always)]
pub fn asin(x: F) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    // |x| < 0.5 evaluates at x*x, 0.5 <= |x| < 1 at (1-|x|)/2
    let small = ix.simd_lt(n(0x3fe0_0000));
    // |x| < 2^-27 returns x
    let tiny = ix.simd_lt(n(0x3e40_0000));
    if small.all() {
        return tiny.select(x, x + x * asin_ratio(x * x));
    }
    let t = small.select(x * x, (f(1.0) - x.abs()) * f(0.5));
    let w = asin_ratio(t);
    let small_value = x + x * w;
    let s = t.sqrt();
    // |x| > 0.975
    let near_one = f(PIO2_HI) - (f(2.0) * (s + s * w) - f(PIO2_LO));
    let s_hi = clear_lo(s);
    let c = (t - s_hi * s_hi) / (s + s_hi);
    let p = f(2.0) * s * w - (f(PIO2_LO) - f(2.0) * c);
    let q = f(PIO4_HI) - f(2.0) * s_hi;
    let middle = f(PIO4_HI) - (p - q);
    let large = ix.simd_ge(n(0x3fef_3333)).select(near_one, middle);
    let large = hx.simd_gt(n(0)).select(large, -large);
    let out = tiny.select(x, small.select(small_value, large));
    // |x| >= 1
    let rare = numbers(ix.simd_ge(n(0x3ff0_0000)), x);
    if rare.any() {
        per_lane1(x, out, rare, scalar::asin)
    } else {
        out
    }
}

/// The arccosine of `x`, as `StrictMath.acos`.
#[inline(always)]
pub fn acos(x: F) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    let small = ix.simd_lt(n(0x3fe0_0000));
    // |x| <= 2^-57 returns pi/2
    let tiny = ix.simd_le(n(0x3c60_0000));
    let near_zero = |r: F| {
        tiny.select(
            f(PIO2_HI) + f(PIO2_LO),
            f(PIO2_HI) - (x - (f(PIO2_LO) - x * r)),
        )
    };
    if small.all() {
        return near_zero(asin_ratio(x * x));
    }
    let negative = hx.simd_lt(n(0));
    let z = small.select(
        x * x,
        negative.select((f(1.0) + x) * f(0.5), (f(1.0) - x) * f(0.5)),
    );
    let r = asin_ratio(z);
    let s = z.sqrt();
    // x < -0.5
    let negative_value = f(PI) - f(2.0) * (s + (r * s - f(PIO2_LO)));
    // x > 0.5
    let s_hi = clear_lo(s);
    let c = (z - s_hi * s_hi) / (s + s_hi);
    let positive_value = f(2.0) * (s_hi + (r * s + c));
    let large = negative.select(negative_value, positive_value);
    let out = small.select(near_zero(r), large);
    // |x| >= 1
    let rare = numbers(ix.simd_ge(n(0x3ff0_0000)), x);
    if rare.any() {
        per_lane1(x, out, rare, scalar::acos)
    } else {
        out
    }
}

// ---------------------------------------------------------------------------
// atan, atan2
// ---------------------------------------------------------------------------

/// `atan(x)` for the lanes with `|x| < 2^66`.
#[inline(always)]
fn atan_finite(x: F, hx: I, ix: I) -> F {
    let ax = x.abs();
    // the interval of |x| that the reduction picks: below 7/16 none, then
    // around 0.5, 1, 1.5 and infinity
    let below_7_16 = ix.simd_lt(n(0x3fdc_0000));
    let below_39_16 = ix.simd_lt(n(0x4003_8000));
    // the numerator and the denominator of what |x| reduces to, and the
    // arctangent of the interval's centre
    let (numerator, denominator, atan_hi, atan_lo) = if !below_39_16.any() {
        (f(-1.0), ax, f(ATANHI[3]), f(ATANLO[3]))
    } else if below_7_16.all() {
        let (even, odd) = atan_terms(x);
        return atan_tiny(x, ix, x - x * (even + odd));
    } else {
        let below_11_16 = ix.simd_lt(n(0x3fe6_0000));
        let below_19_16 = ix.simd_lt(n(0x3ff3_0000));
        let pick = |a: F, b: F, c: F, d: F| {
            below_19_16.select(below_11_16.select(a, b), below_39_16.select(c, d))
        };
        (
            pick(f(2.0) * ax - f(1.0), ax - f(1.0), ax - f(1.5), f(-1.0)),
            pick(f(2.0) + ax, ax + f(1.0), f(1.0) + f(1.5) * ax, ax),
            pick(f(ATANHI[0]), f(ATANHI[1]), f(ATANHI[2]), f(ATANHI[3])),
            pick(f(ATANLO[0]), f(ATANLO[1]), f(ATANLO[2]), f(ATANLO[3])),
        )
    };
    let xr = below_7_16.select(x, numerator / denominator);
    let (even, odd) = atan_terms(xr);
    let tail = xr * (even + odd);
    let reduced = atan_hi - ((tail - atan_lo) - xr);
    let reduced = hx.simd_lt(n(0)).select(-reduced, reduced);
    atan_tiny(x, ix, below_7_16.select(xr - tail, reduced))
}

/// The two halves of the polynomial of `atan` at `x`.
#[inline(always)]
fn atan_terms(x: F) -> (F, F) {
    let z = x * x;
    let w = z * z;
    let even = z
        * (f(AT[0])
            + w * (f(AT[2]) + w * (f(AT[4]) + w * (f(AT[6]) + w * (f(AT[8]) + w * f(AT[10]))))));
    let odd = w * (f(AT[1]) + w * (f(AT[3]) + w * (f(AT[5]) + w * (f(AT[7]) + w * f(AT[9])))));
    (even, odd)
}

/// `value`, and `x` where `|x| < 2^-29`.
#[inline(always)]
fn atan_tiny(x: F, ix: I, value: F) -> F {
    ix.simd_lt(n(0x3e20_0000)).select(x, value)
}

/// The arctangent of `x`, as `StrictMath.atan`.
#[inline(always)]
pub fn atan(x: F) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    let out = atan_finite(x, hx, ix);
    // |x| >= 2^66
    let rare = numbers(ix.simd_ge(n(0x4410_0000)), x);
    if rare.any() {
        per_lane1(x, out, rare, scalar::atan)
    } else {
        out
    }
}

/// The angle of the point `(x, y)`, as `StrictMath.atan2(y, x)`.
#[inline(always)]
pub fn atan2(y: F, x: F) -> F {
    let hx = hi(x);
    let ix = hx & n(0x7fff_ffff);
    let hy = hi(y);
    let iy = hy & n(0x7fff_ffff);
    // 2*sign(x) + sign(y)
    let m = ((hy >> 31) & n(1)) | ((hx >> 30) & n(2));
    let k = (iy - ix) >> 20;
    let q = (y / x).abs();
    let hq = hi(q);
    let z = atan_finite(q, hq, hq & n(0x7fff_ffff));
    // |y/x| > 2^60 gives pi/2; |y|/x < -2^60 gives 0
    let z = k.simd_gt(n(60)).select(
        f(PI_O_2) + f(0.5) * f(PI_LO),
        (hx.simd_lt(n(0)) & k.simd_lt(n(-60))).select(f(0.0), z),
    );
    let out = quadrant(m, z, -z, f(PI) - (z - f(PI_LO)), (z - f(PI_LO)) - f(PI));
    let nan = x.is_nan() | y.is_nan();
    let out = nan.select(x + y, out);
    // an infinity, a zero, or a subnormal as small as its high word shows
    let is_usual = |high: I| {
        (high - n(1))
            .cast::<u64>()
            .simd_lt(Simd::splat(0x7ff0_0000 - 1))
    };
    let rare = !(nan | is_usual(ix) & is_usual(iy));
    if rare.any() {
        per_lane2(y, x, out, rare, scalar::atan2)
    } else {
        out
    }
}

// ---------------------------------------------------------------------------
// exp
// ---------------------------------------------------------------------------

/// `e` raised to `x`, as `StrictMath.exp`.
#[inline(always)]
pub fn exp(x: F) -> F {
    let hx = hi(x);
    let negative = hx.simd_lt(n(0));
    let ix = hx & n(0x7fff_ffff);
    // |x| > 0.5*ln2 reduces to hi - lo = x - k*ln2; below, k = 0. Between
    // 0.5*ln2 and 1.5*ln2 fdlibm takes k = +-1 without the multiplication,
    // and k*LN2HI and k*LN2LO are then exact, so one formula serves both.
    let reduce = ix.simd_gt(n(0x3fd6_2e42));
    let near = ix.simd_lt(n(0x3ff0_a2b2));
    let half = negative.select(f(-0.5), f(0.5));
    let far = (f(INVLN2) * x + half).cast::<i64>();
    let k = reduce.select(near.select(negative.select(n(-1), n(1)), far), n(0));
    let t = k.cast::<f64>();
    // with k = 0, hi = x - 0 = x and lo = 0, which fdlibm's k = 0 form uses
    let hi_part = x - t * f(LN2HI[0]);
    let lo_part = t * f(LN2LO[0]);
    let r = hi_part - lo_part;
    let tt = r * r;
    let c = r - tt * (f(P1) + tt * (f(P2) + tt * (f(P3) + tt * (f(P4) + tt * f(P5)))));
    // fdlibm's k = 0 form is 1 - ((r*c)/(c-2) - r); this one, with lo = 0
    // and hi = r, negates the same quotient exactly
    let y = f(1.0) - ((lo_part - (r * c) / (f(2.0) - c)) - hi_part);
    // y * 2^k: k added to the exponent, exact for k >= -1021
    let scaled = F::from_bits((y.to_bits().cast::<i64>() + (k << 52)).cast::<u64>());
    // |x| < 2^-28 returns 1 + x
    let out = ix.simd_lt(n(0x3e30_0000)).select(f(1.0) + x, scaled);
    let rare = numbers(ix.simd_ge(n(0x4086_2e42)) | k.simd_lt(n(-1021)), x);
    if rare.any() {
        exp_rare(x, negative, k, y, out, rare)
    } else {
        out
    }
}

/// `exp` for `|x| >= 709.78` and for subnormal results.
#[cold]
#[inline(never)]
fn exp_rare(x: F, negative: M, k: I, y: F, out: F, rare: M) -> F {
    // y * 2^(k+1000) * 2^-1000 rounds once, into a subnormal
    let subnormal = F::from_bits((y.to_bits().cast::<i64>() + ((k + n(1000)) << 52)).cast::<u64>())
        * f(TWOM1000);
    let out = k.simd_lt(n(-1021)).select(subnormal, out);
    let over = x.simd_gt(f(O_THRESHOLD));
    let under = x.simd_lt(f(U_THRESHOLD));
    let special = rare & (over | under);
    let value = x.is_infinite().select(
        negative.select(f(0.0), x),
        over.select(f(HUGE) * f(HUGE), f(TWOM1000) * f(TWOM1000)),
    );
    special.select(value, out)
}

// ---------------------------------------------------------------------------
// log, log10
// ---------------------------------------------------------------------------

/// The natural logarithm of `x * 2^k0` for positive normal `x`.
#[inline(always)]
fn log_normal(x: F, k0: I) -> F {
    let hx = hi(x);
    let k = k0 + ((hx >> 20) - n(1023));
    let hx = hx & n(0x000f_ffff);
    // normalize x or x/2 into [sqrt(2)/2, sqrt(2))
    let i = (hx + n(0x9_5f64)) & n(0x10_0000);
    let x = with_hi(x, hx | (i ^ n(0x3ff0_0000)));
    let k = k + (i >> 20);
    let fr = x - f(1.0);
    let dk = k.cast::<f64>();
    let s = fr / (f(2.0) + fr);
    let z = s * s;
    let w = z * z;
    let t1 = w * (f(LG2) + w * (f(LG4) + w * f(LG6)));
    let t2 = z * (f(LG1) + w * (f(LG3) + w * (f(LG5) + w * f(LG7))));
    let r = t2 + t1;
    let hfsq = f(0.5) * fr * fr;
    // fdlibm writes each form apart for k == 0; with dk = 0 these negate
    // its k == 0 forms exactly, as dk*LN2_HI and dk*LN2_LO are then zero
    let with_hfsq = dk * f(LN2_HI) - ((hfsq - (s * (hfsq + r) + dk * f(LN2_LO))) - fr);
    let without = dk * f(LN2_HI) - ((s * (fr - r) - dk * f(LN2_LO)) - fr);
    let i = (hx - n(0x6_147a)) | (n(0x6_b851) - hx);
    let general = i.simd_gt(n(0)).select(with_hfsq, without);
    // |f| < 2^-20; f == 0 needs no form of its own, as this one returns
    // dk*LN2_HI + dk*LN2_LO, and 0 for k == 0, there
    let rr = fr * fr * (f(0.5) - f(ONE_THIRD) * fr);
    let near_one = dk * f(LN2_HI) - ((rr - dk * f(LN2_LO)) - fr);
    ((n(2) + hx) & n(0x000f_ffff))
        .simd_lt(n(3))
        .select(near_one, general)
}

/// `x` scaled into the normal range and the power of two that scaling
/// took off, with the mask of the lanes `log` and `log10` take apart: zeros,
/// negatives and infinities.
#[inline(always)]
fn log_argument(x: F, hx: I) -> (F, I, M) {
    // x < 2^-1022: scale subnormals up by 2^54
    let below = hx.simd_lt(n(0x0010_0000));
    let scaled = below.select(x * f(TWO54), x);
    let k0 = below.select(n(-54), n(0));
    let rare = below & (hx.simd_lt(n(0)) | ((hx & n(0x7fff_ffff)) | lo(x)).simd_eq(n(0)))
        | hx.simd_ge(n(0x7ff0_0000));
    (scaled, k0, numbers(rare, x))
}

/// The value `log` and `log10` return for a zero, a negative or an infinity.
#[cold]
#[inline(never)]
fn log_rare(x: F, hx: I, out: F, rare: M) -> F {
    let zero = ((hx & n(0x7fff_ffff)) | lo(x)).simd_eq(n(0));
    rare.select(
        zero.select(
            f(f64::NEG_INFINITY),
            hx.simd_lt(n(0)).select(f(f64::NAN), x),
        ),
        out,
    )
}

/// The natural logarithm of `x`, as `StrictMath.log`.
#[inline(always)]
pub fn log(x: F) -> F {
    let hx = hi(x);
    let (scaled, k0, rare) = log_argument(x, hx);
    let out = x.is_nan().select(x, log_normal(scaled, k0));
    if rare.any() {
        log_rare(x, hx, out, rare)
    } else {
        out
    }
}

/// The base 10 logarithm of `x`, as `StrictMath.log10`.
#[inline(always)]
pub fn log10(x: F) -> F {
    let hx = hi(x);
    let (scaled, k0, rare) = log_argument(x, hx);
    let hs = hi(scaled);
    let k = k0 + ((hs >> 20) - n(1023));
    // n = ilogb(x), plus one when negative, and x / 2^n
    let i = k.simd_lt(n(0)).select(n(1), n(0));
    let reduced = with_hi(scaled, (hs & n(0x000f_ffff)) | ((n(0x3ff) - i) << 20));
    let y = (k + i).cast::<f64>();
    let z = y * f(LOG10_2LO) + f(IVLN10) * log_normal(reduced, n(0));
    let out = x.is_nan().select(x, z + y * f(LOG10_2HI));
    if rare.any() {
        log_rare(x, hx, out, rare)
    } else {
        out
    }
}

// ---------------------------------------------------------------------------
// pow
// ---------------------------------------------------------------------------

/// `x` raised to the power `y`, as `StrictMath.pow`.
#[inline(always)]
pub fn pow(x: F, y: F) -> F {
    // A constant exponent makes every lane take the same special case.
    if y.simd_eq(f(2.0)).all() {
        return x * x;
    }
    if y.simd_eq(f(1.0)).all() {
        return x;
    }
    if y.simd_eq(f(-1.0)).all() {
        return f(1.0) / x;
    }
    let hx = hi(x);
    let lx = lo(x);
    let hy = hi(y);
    let ly = lo(y);
    let ix = hx & n(0x7fff_ffff);
    let iy = hy & n(0x7fff_ffff);
    if y.simd_eq(f(0.5)).all() {
        // fdlibm returns sqrt(x) for y == 0.5 and x >= +0, NaN included
        let rare = numbers(hx.simd_lt(n(0)), x);
        let out = x.sqrt();
        return if rare.any() {
            per_lane2(x, y, out, rare, scalar::pow)
        } else {
            out
        };
    }

    // y_is_int for x < 0: 0 when y is not an integer, 1 when odd, 2 when even
    let e = (iy >> 20) - n(0x3ff);
    let wide = e.simd_gt(n(20));
    let low_shift = n(52) - e;
    let low_int = ly >> low_shift;
    let high_shift = n(20) - e;
    let high_int = iy >> high_shift;
    let integral = wide.select(
        (low_int << low_shift).simd_eq(ly),
        ly.simd_eq(n(0)) & (high_int << high_shift).simd_eq(iy),
    );
    let parity = n(2) - (wide.select(low_int, high_int) & n(1));
    let y_is_int = iy.simd_ge(n(0x4340_0000)).select(
        n(2),
        (iy.simd_ge(n(0x3ff0_0000)) & integral).select(parity, n(0)),
    );
    let negative = hx.simd_lt(n(0));
    // (-x)**(odd int) is negative
    let sign = (negative & y_is_int.simd_eq(n(1))).select(f(-1.0), f(1.0));

    // log2(|x|) = t1 + t2 in extra precision, for |y| <= 2^31
    let below = ix.simd_lt(n(0x0010_0000));
    let ax = below.select(x.abs() * f(TWO53), x.abs());
    let ix_n = below.select(hi(ax), ix);
    let exponent = below.select(n(-53), n(0)) + ((ix_n >> 20) - n(0x3ff));
    let j = ix_n & n(0x000f_ffff);
    // |x| < sqrt(3/2): k = 0; |x| < sqrt(3): k = 1; else k = 0 on x/2
    let interval_one = j.simd_gt(n(0x3_988e)) & j.simd_lt(n(0xb_b67a));
    let halved = j.simd_ge(n(0xb_b67a));
    let exponent = halved.select(exponent + n(1), exponent);
    let ix_n = halved.select((j | n(0x3ff0_0000)) - n(0x0010_0000), j | n(0x3ff0_0000));
    let ax = with_hi(ax, ix_n);
    let k = interval_one.select(n(1), n(0));
    let bp = interval_one.select(f(BP[1]), f(BP[0]));
    let dp_h = interval_one.select(f(DP_H[1]), f(DP_H[0]));
    let dp_l = interval_one.select(f(DP_L[1]), f(DP_L[0]));
    // ss = s_h + s_l = (x-1)/(x+1) or (x-1.5)/(x+1.5)
    let u = ax - bp;
    let v = f(1.0) / (ax + bp);
    let ss = u * v;
    let s_h = clear_lo(ss);
    let t_h = from_hi(((ix_n >> 1) | n(0x2000_0000)) + n(0x0008_0000) + (k << 18));
    let t_l = ax - (t_h - bp);
    let s_l = v * ((u - s_h * t_h) - s_h * t_l);
    let s2 = ss * ss;
    let r =
        s2 * s2 * (f(L1) + s2 * (f(L2) + s2 * (f(L3) + s2 * (f(L4) + s2 * (f(L5) + s2 * f(L6))))));
    let r = r + s_l * (s_h + ss);
    let s2 = s_h * s_h;
    let t_h = clear_lo(f(3.0) + s2 + r);
    let t_l = r - ((t_h - f(3.0)) - s2);
    let u = s_h * t_h;
    let v = s_l * t_h + t_l * ss;
    let p_h = clear_lo(u + v);
    let p_l = v - (p_h - u);
    let z_h = f(CP_H) * p_h;
    let z_l = f(CP_L) * p_h + p_l * f(CP) + dp_l;
    let t = exponent.cast::<f64>();
    let t1 = clear_lo(((z_h + z_l) + dp_h) + t);
    let t2 = z_l - (((t1 - t) - dp_h) - z_h);

    // (y1 + y2) * (t1 + t2)
    let y1 = clear_lo(y);
    let p_l = (y - y1) * t1 + y * t2;
    let p_h = y1 * t1;
    let z = p_l + p_h;
    let j = hi(z);
    // 2^(p_h + p_l): with |z| > 0.5, n = [z + 0.5] goes to the exponent
    let i = j & n(0x7fff_ffff);
    let e = (i >> 20) - n(0x3ff);
    let rounded = j + (n(0x0010_0000) >> (e + n(1)));
    let e = ((rounded & n(0x7fff_ffff)) >> 20) - n(0x3ff);
    let integer_part = from_hi(rounded & !(n(0x000f_ffff) >> e));
    let whole = ((rounded & n(0x000f_ffff)) | n(0x0010_0000)) >> (n(20) - e);
    let whole = j.simd_lt(n(0)).select(-whole, whole);
    let above_half = i.simd_gt(n(0x3fe0_0000));
    let whole = above_half.select(whole, n(0));
    let p_h = above_half.select(p_h - integer_part, p_h);
    let t = clear_lo(p_l + p_h);
    let u = t * f(LG2_H);
    let v = (p_l - (t - p_h)) * f(LG2_FULL) + t * f(LG2_L);
    let z = u + v;
    let w = v - (z - u);
    let t = z * z;
    let t1 = z - t * (f(P1) + t * (f(P2) + t * (f(P3) + t * (f(P4) + t * f(P5)))));
    let r = (z * t1) / (t1 - f(2.0)) - (w + z * w);
    let z = f(1.0) - (r - z);
    let high = hi(z) + (whole << 20);
    let out = sign * with_hi(z, high);

    // a NaN to the power 0 is 1
    let zero = (iy | ly).simd_eq(n(0));
    let nan = (x.is_nan() | y.is_nan()) & !zero;
    let out = nan.select(x + y, out);
    // fdlibm's special cases and the paths it leaves the main one by
    let special = zero
        | (ly.simd_eq(n(0))
            & (iy.simd_eq(n(0x7ff0_0000))
                | iy.simd_eq(n(0x3ff0_0000))
                | hy.simd_eq(n(0x4000_0000))
                | (hy.simd_eq(n(0x3fe0_0000)) & hx.simd_ge(n(0)))))
        | (lx.simd_eq(n(0))
            & (ix.simd_eq(n(0x7ff0_0000)) | ix.simd_eq(n(0)) | ix.simd_eq(n(0x3ff0_0000))))
        | (negative & y_is_int.simd_eq(n(0)))
        // |y| > 2^31
        | iy.simd_gt(n(0x41e0_0000))
        // z >= 1024 or z <= -1075: overflow or underflow, or the limit
        | j.simd_ge(n(0x4090_0000))
        | i.simd_ge(n(0x4090_cc00))
        // a subnormal result
        | (high >> 20).simd_le(n(0));
    let rare = special & !nan;
    if rare.any() {
        per_lane2(x, y, out, rare, scalar::pow)
    } else {
        out
    }
}
