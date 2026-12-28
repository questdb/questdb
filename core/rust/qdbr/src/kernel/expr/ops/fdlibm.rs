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

//! The math functions of fdlibm 5.3 on one double, the scalar counterparts
//! of the vector functions in [`super::vmath`].
//!
//! The vector functions call `rem_pio2`, `asin`, `acos`, `atan`, `atan2`
//! and `pow` here for the lanes with rare arguments, and the moving averages
//! of windows call `exp`, one row after another. The other functions
//! serve the tests: they check each vector function against its scalar
//! counterpart, and every scalar function against the bits of Java's
//! `StrictMath`, which Java specifies as fdlibm's results.
//!
//! Every function performs fdlibm's floating-point operations in fdlibm's
//! order, so it returns fdlibm's bits for every input; only the payload of
//! a NaN result may differ, which no caller can observe as a SQL value. The
//! integer arithmetic on the halves of a double wraps like C's `int`, and no
//! input can make a function panic or read out of bounds.
//!
//! The only library operations the functions use, `abs`, `sqrt` and
//! `floor`, are exact in IEEE 754, so every platform returns the same bits.
//!
//! The algorithms and constants come from fdlibm, which carries this notice:
//!
//! > Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//! >
//! > Developed at SunSoft, a Sun Microsystems, Inc. business.
//! > Permission to use, copy, modify, and distribute this
//! > software is freely granted, provided that this notice
//! > is preserved.

// fdlibm makes a NaN with `x - x` and `(x - x) / (x - x)`, which propagate
// the payload of a NaN argument.
#![allow(clippy::eq_op)]

#[cfg(test)]
#[path = "fdlibm_test_data.rs"]
mod test_data;

/// The high-order 32 bits of a double's exponent and significand.
const EXP_BITS: i32 = 0x7ff0_0000;
const EXP_SIGNIF_BITS: i32 = 0x7fff_ffff;

/// 0x1.0p24
const TWO24: f64 = f64::from_bits(0x4170_0000_0000_0000);
/// 0x1.0p54
pub(super) const TWO54: f64 = f64::from_bits(0x4350_0000_0000_0000);
pub(super) const HUGE: f64 = 1.0e300;
const INFINITY: f64 = f64::INFINITY;
/// The double nearest pi.
pub(super) const PI: f64 = f64::from_bits(0x4009_21fb_5444_2d18);

/// The high-order 32 bits of `x`, as fdlibm's `__HI(x)`.
#[inline(always)]
fn hi(x: f64) -> i32 {
    (x.to_bits() >> 32) as i32
}

/// The low-order 32 bits of `x`, as fdlibm's `__LO(x)`.
#[inline(always)]
fn lo(x: f64) -> i32 {
    x.to_bits() as i32
}

/// `x` with its high-order 32 bits replaced by `high`, as `__HI(x) = high`.
#[inline(always)]
fn with_hi(x: f64, high: i32) -> f64 {
    f64::from_bits((x.to_bits() & 0x0000_0000_ffff_ffff) | ((high as u32 as u64) << 32))
}

/// `x` with its low-order 32 bits replaced by `low`, as `__LO(x) = low`.
#[inline(always)]
fn with_lo(x: f64, low: i32) -> f64 {
    f64::from_bits((x.to_bits() & 0xffff_ffff_0000_0000) | (low as u32 as u64))
}

/// The double of the high-order bits `high` and the low-order bits `low`.
#[cfg(test)]
#[inline(always)]
fn from_hi_lo(high: i32, low: i32) -> f64 {
    f64::from_bits(((high as u32 as u64) << 32) | (low as u32 as u64))
}

/// `2^n` for `n` in `[-1022, 1023]`.
#[inline(always)]
fn pow2(n: i32) -> f64 {
    f64::from_bits(((n.wrapping_add(1023) as i64 as u64) & 0x7ff) << 52)
}

/// `d * 2^n` rounded once, as C's `scalbn`.
fn scalb(d: f64, n: i32) -> f64 {
    const EXP_BIAS: i32 = 1023;
    const PRECISION: i32 = 53;
    // 0x1p1023 and 0x1p-1023 (subnormal).
    const F_UP: f64 = f64::from_bits(0x7fe0_0000_0000_0000);
    const F_DOWN: f64 = f64::from_bits(0x0008_0000_0000_0000);
    if n > -EXP_BIAS {
        if n <= EXP_BIAS {
            return d * pow2(n);
        }
        if n <= 2 * EXP_BIAS {
            return d * pow2(n - EXP_BIAS) * F_UP;
        }
        if n < 2 * EXP_BIAS + PRECISION - 1 {
            return d * pow2(n - 2 * EXP_BIAS) * F_UP * F_UP;
        }
        return d * F_UP * F_UP * F_UP;
    }
    if n > -2 * EXP_BIAS {
        return d * pow2(n + EXP_BIAS) * F_DOWN;
    }
    if n > -2 * EXP_BIAS - PRECISION {
        return d * pow2(n + 2 * EXP_BIAS) * F_DOWN * F_DOWN;
    }
    d * f64::from_bits(1) * f64::from_bits(1)
}

/// The element `i` of `a`, or the default when `i` lies outside it.
#[inline(always)]
fn at<T: Copy + Default>(a: &[T], i: i32) -> T {
    usize::try_from(i)
        .ok()
        .and_then(|i| a.get(i))
        .copied()
        .unwrap_or_default()
}

/// Stores `v` at `i` of `a`, or nothing when `i` lies outside it.
#[inline(always)]
fn put<T>(a: &mut [T], i: i32, v: T) {
    if let Some(slot) = usize::try_from(i).ok().and_then(|i| a.get_mut(i)) {
        *slot = v;
    }
}

// ---------------------------------------------------------------------------
// sin, cos, tan
// ---------------------------------------------------------------------------

/// The sine of `x`, as `StrictMath.sin`.
///
/// `x` reduces to `y0 + y1 = x - n*pi/2` in `[-pi/4, pi/4]`, and the kernel
/// that `n mod 4` selects evaluates the result. `sin(+-Inf)` and `sin(NaN)`
/// are NaN.
#[cfg(test)]
#[inline]
pub fn sin(x: f64) -> f64 {
    let ix = hi(x) & EXP_SIGNIF_BITS;
    if ix <= 0x3fe9_21fb {
        // |x| ~< pi/4
        kernel_sin(x, 0.0, 0)
    } else if ix >= EXP_BITS {
        // sin(Inf or NaN) is NaN
        x - x
    } else {
        let (n, y0, y1) = rem_pio2(x);
        match n & 3 {
            0 => kernel_sin(y0, y1, 1),
            1 => kernel_cos(y0, y1),
            2 => -kernel_sin(y0, y1, 1),
            _ => -kernel_cos(y0, y1),
        }
    }
}

/// The cosine of `x`, as `StrictMath.cos`.
#[cfg(test)]
#[inline]
pub fn cos(x: f64) -> f64 {
    let ix = hi(x) & EXP_SIGNIF_BITS;
    if ix <= 0x3fe9_21fb {
        // |x| ~< pi/4
        kernel_cos(x, 0.0)
    } else if ix >= EXP_BITS {
        // cos(Inf or NaN) is NaN
        x - x
    } else {
        let (n, y0, y1) = rem_pio2(x);
        match n & 3 {
            0 => kernel_cos(y0, y1),
            1 => -kernel_sin(y0, y1, 1),
            2 => -kernel_cos(y0, y1),
            _ => kernel_sin(y0, y1, 1),
        }
    }
}

/// The tangent of `x`, as `StrictMath.tan`.
#[cfg(test)]
#[inline]
pub fn tan(x: f64) -> f64 {
    let ix = hi(x) & EXP_SIGNIF_BITS;
    if ix <= 0x3fe9_21fb {
        // |x| ~< pi/4
        kernel_tan(x, 0.0, 1)
    } else if ix >= EXP_BITS {
        // tan(Inf or NaN) is NaN
        x - x
    } else {
        let (n, y0, y1) = rem_pio2(x);
        // 1: n even, -1: n odd
        kernel_tan(y0, y1, 1 - ((n & 1) << 1))
    }
}

// __kernel_sin coefficients
/// -0x1.5555555555549p-3
pub(super) const S1: f64 = f64::from_bits(0xbfc5_5555_5555_5549);
/// 0x1.111111110f8a6p-7
pub(super) const S2: f64 = f64::from_bits(0x3f81_1111_1110_f8a6);
/// -0x1.a01a019c161d5p-13
pub(super) const S3: f64 = f64::from_bits(0xbf2a_01a0_19c1_61d5);
/// 0x1.71de357b1fe7dp-19
pub(super) const S4: f64 = f64::from_bits(0x3ec7_1de3_57b1_fe7d);
/// -0x1.ae5e68a2b9cebp-26
pub(super) const S5: f64 = f64::from_bits(0xbe5a_e5e6_8a2b_9ceb);
/// 0x1.5d93a5acfd57cp-33
pub(super) const S6: f64 = f64::from_bits(0x3de5_d93a_5acf_d57c);

/// The sine of `x + y` for `|x| ~<= pi/4`, where `y` is the tail of `x` and
/// `iy == 0` says that `y` is zero, as `__kernel_sin`.
#[cfg(test)]
#[inline(always)]
fn kernel_sin(x: f64, y: f64, iy: i32) -> f64 {
    let ix = hi(x) & EXP_SIGNIF_BITS;
    if ix < 0x3e40_0000 && x as i32 == 0 {
        // |x| < 2**-27
        return x;
    }
    let z = x * x;
    let v = z * x;
    let r = S2 + z * (S3 + z * (S4 + z * (S5 + z * S6)));
    if iy == 0 {
        x + v * (S1 + z * r)
    } else {
        x - ((z * (0.5 * y - v * r) - y) - v * S1)
    }
}

// __kernel_cos coefficients
/// 0x1.555555555554cp-5
pub(super) const C1: f64 = f64::from_bits(0x3fa5_5555_5555_554c);
/// -0x1.6c16c16c15177p-10
pub(super) const C2: f64 = f64::from_bits(0xbf56_c16c_16c1_5177);
/// 0x1.a01a019cb159p-16
pub(super) const C3: f64 = f64::from_bits(0x3efa_01a0_19cb_1590);
/// -0x1.27e4f809c52adp-22
pub(super) const C4: f64 = f64::from_bits(0xbe92_7e4f_809c_52ad);
/// 0x1.1ee9ebdb4b1c4p-29
pub(super) const C5: f64 = f64::from_bits(0x3e21_ee9e_bdb4_b1c4);
/// -0x1.8fae9be8838d4p-37
pub(super) const C6: f64 = f64::from_bits(0xbda8_fae9_be88_38d4);

/// The cosine of `x + y` for `|x| ~<= pi/4`, where `y` is the tail of `x`,
/// as `__kernel_cos`.
#[cfg(test)]
#[inline(always)]
fn kernel_cos(x: f64, y: f64) -> f64 {
    let ix = hi(x) & EXP_SIGNIF_BITS;
    if ix < 0x3e40_0000 && x as i32 == 0 {
        // |x| < 2**-27
        return 1.0;
    }
    let z = x * x;
    let r = z * (C1 + z * (C2 + z * (C3 + z * (C4 + z * (C5 + z * C6)))));
    if ix < 0x3fd3_3333 {
        // |x| < 0.3
        1.0 - (0.5 * z - (z * r - x * y))
    } else {
        let qx = if ix > 0x3fe9_0000 {
            // |x| > 0.78125
            0.28125
        } else {
            from_hi_lo(ix - 0x0020_0000, 0)
        };
        let hz = 0.5 * z - qx;
        let a = 1.0 - qx;
        a - (hz - (z * r - x * y))
    }
}

/// 0x1.921fb54442d18p-1
pub(super) const PIO4: f64 = f64::from_bits(0x3fe9_21fb_5444_2d18);
/// 0x1.1a62633145c07p-55
pub(super) const PIO4LO: f64 = f64::from_bits(0x3c81_a626_3314_5c07);
/// The coefficients of `__kernel_tan`.
pub(super) const T: [f64; 13] = [
    f64::from_bits(0x3fd5_5555_5555_5563), // 0x1.5555555555563p-2
    f64::from_bits(0x3fc1_1111_1110_fe7a), // 0x1.111111110fe7ap-3
    f64::from_bits(0x3fab_a1ba_1bb3_41fe), // 0x1.ba1ba1bb341fep-5
    f64::from_bits(0x3f96_64f4_8406_d637), // 0x1.664f48406d637p-6
    f64::from_bits(0x3f82_26e3_e96e_8493), // 0x1.226e3e96e8493p-7
    f64::from_bits(0x3f6d_6d22_c956_0328), // 0x1.d6d22c9560328p-9
    f64::from_bits(0x3f57_dbc8_fee0_8315), // 0x1.7dbc8fee08315p-10
    f64::from_bits(0x3f43_44d8_f2f2_6501), // 0x1.344d8f2f26501p-11
    f64::from_bits(0x3f30_26f7_1a8d_1068), // 0x1.026f71a8d1068p-12
    f64::from_bits(0x3f14_7e88_a037_92a6), // 0x1.47e88a03792a6p-14
    f64::from_bits(0x3f12_b80f_32f0_a7e9), // 0x1.2b80f32f0a7e9p-14
    f64::from_bits(0xbef3_75cb_db60_5373), // -0x1.375cbdb605373p-16
    f64::from_bits(0x3efb_2a70_74bf_7ad4), // 0x1.b2a7074bf7ad4p-16
];

/// The tangent of `x + y` for `|x| ~<= pi/4` when `iy` is 1, or `-1` over
/// it when `iy` is -1, where `y` is the tail of `x`, as `__kernel_tan`.
#[cfg(test)]
#[inline(always)]
fn kernel_tan(x: f64, y: f64, iy: i32) -> f64 {
    let mut x = x;
    let mut y = y;
    let hx = hi(x);
    let ix = hx & EXP_SIGNIF_BITS;
    if ix < 0x3e30_0000 && x as i32 == 0 {
        // |x| < 2**-28
        if ((ix | lo(x)) | (iy + 1)) == 0 {
            return 1.0 / x.abs();
        }
        if iy == 1 {
            return x;
        }
        // compute -1 / (x + y) carefully
        let w = x + y;
        let z = with_lo(w, 0);
        let v = y - (z - x);
        let a = -1.0 / w;
        let t = with_lo(a, 0);
        let s = 1.0 + t * z;
        return t + a * (s + t * v);
    }
    if ix >= 0x3fe5_9428 {
        // |x| >= 0.6744
        if hx < 0 {
            x = -x;
            y = -y;
        }
        let z = PIO4 - x;
        let w = PIO4LO - y;
        x = z + w;
        y = 0.0;
    }
    let z = x * x;
    let w = z * z;
    // Break x^5*(T[1]+x^2*T[2]+...) into
    //   x^5(T[1]+x^4*T[3]+...+x^20*T[11]) +
    //   x^5(x^2*(T[2]+x^4*T[4]+...+x^22*[T12]))
    let mut r = T[1] + w * (T[3] + w * (T[5] + w * (T[7] + w * (T[9] + w * T[11]))));
    let v = z * (T[2] + w * (T[4] + w * (T[6] + w * (T[8] + w * (T[10] + w * T[12])))));
    let s = z * x;
    r = y + z * (s * (r + v) + y);
    r += T[0] * s;
    let w = x + r;
    if ix >= 0x3fe5_9428 {
        let v = iy as f64;
        return (1 - ((hx >> 30) & 2)) as f64 * (v - 2.0 * (x - (w * w / (w + v) - r)));
    }
    if iy == 1 {
        w
    } else {
        // compute -1.0 / (x + r) accurately
        let z = with_lo(w, 0);
        let v = r - (z - x); // z + v = r + x
        let a = -1.0 / w;
        let t = with_lo(a, 0);
        let s = 1.0 + t * z;
        t + a * (s + t * v)
    }
}

// ---------------------------------------------------------------------------
// Argument reduction
// ---------------------------------------------------------------------------

/// 396 hex digits (476 decimal) of 2/pi, 24 bits per element.
const TWO_OVER_PI: [i32; 66] = [
    0xA2F983, 0x6E4E44, 0x1529FC, 0x2757D1, 0xF534DD, 0xC0DB62, 0x95993C, 0x439041, 0xFE5163,
    0xABDEBB, 0xC561B7, 0x246E3A, 0x424DD2, 0xE00649, 0x2EEA09, 0xD1921C, 0xFE1DEB, 0x1CB129,
    0xA73EE8, 0x8235F5, 0x2EBB44, 0x84E99C, 0x7026B4, 0x5F7E41, 0x3991D6, 0x398353, 0x39F49C,
    0x845F8B, 0xBDF928, 0x3B1FF8, 0x97FFDE, 0x05980F, 0xEF2F11, 0x8B5A0A, 0x6D1F6D, 0x367ECF,
    0x27CB09, 0xB74F46, 0x3F669E, 0x5FEA2D, 0x7527BA, 0xC7EBE5, 0xF17B3D, 0x0739F7, 0x8A5292,
    0xEA6BFB, 0x5FB11F, 0x8D5D08, 0x560330, 0x46FC7B, 0x6BABF0, 0xCFBC20, 0x9AF436, 0x1DA9E3,
    0x91615E, 0xE61B08, 0x659985, 0x5F14A0, 0x68408D, 0xFFD880, 0x4D7327, 0x310606, 0x1556CA,
    0x73A8C9, 0x60E27B, 0xC08C6B,
];

/// The high words of `n*pi/2` for `n` in `1..=32`.
const NPIO2_HW: [i32; 32] = [
    0x3FF921FB, 0x400921FB, 0x4012D97C, 0x401921FB, 0x401F6A7A, 0x4022D97C, 0x4025FDBB, 0x402921FB,
    0x402C463A, 0x402F6A7A, 0x4031475C, 0x4032D97C, 0x40346B9C, 0x4035FDBB, 0x40378FDB, 0x403921FB,
    0x403AB41B, 0x403C463A, 0x403DD85A, 0x403F6A7A, 0x40407E4C, 0x4041475C, 0x4042106C, 0x4042D97C,
    0x4043A28C, 0x40446B9C, 0x404534AC, 0x4045FDBB, 0x4046C6CB, 0x40478FDB, 0x404858EB, 0x404921FB,
];

/// 53 bits of 2/pi: 0x1.45f306dc9c883p-1
pub(super) const INVPIO2: f64 = f64::from_bits(0x3fe4_5f30_6dc9_c883);
/// The first 33 bits of pi/2: 0x1.921fb544p0
pub(super) const PIO2_1: f64 = f64::from_bits(0x3ff9_21fb_5440_0000);
/// pi/2 - PIO2_1: 0x1.0b4611a626331p-34
pub(super) const PIO2_1T: f64 = f64::from_bits(0x3dd0_b461_1a62_6331);
/// The second 33 bits of pi/2: 0x1.0b4611a6p-34
pub(super) const PIO2_2: f64 = f64::from_bits(0x3dd0_b461_1a60_0000);
/// pi/2 - (PIO2_1 + PIO2_2): 0x1.3198a2e037073p-69
pub(super) const PIO2_2T: f64 = f64::from_bits(0x3ba3_198a_2e03_7073);
/// The third 33 bits of pi/2: 0x1.3198a2ep-69
pub(super) const PIO2_3: f64 = f64::from_bits(0x3ba3_198a_2e00_0000);
/// pi/2 - (PIO2_1 + PIO2_2 + PIO2_3): 0x1.b839a252049c1p-104
pub(super) const PIO2_3T: f64 = f64::from_bits(0x397b_839a_2520_49c1);

/// The remainder of finite `x` over pi/2: returns `(n, y0, y1)` where
/// `y0 + y1 = x - n*pi/2`, as `__ieee754_rem_pio2`.
pub(super) fn rem_pio2(x: f64) -> (i32, f64, f64) {
    let hx = hi(x);
    let ix = hx & EXP_SIGNIF_BITS;
    if ix <= 0x3fe9_21fb {
        // |x| ~<= pi/4, no need for reduction
        return (0, x, 0.0);
    }
    if ix < 0x4002_d97c {
        // |x| < 3pi/4, special case with n = +-1
        return if hx > 0 {
            let z = x - PIO2_1;
            if ix != 0x3ff9_21fb {
                // 33+53 bit pi is good enough
                let y0 = z - PIO2_1T;
                (1, y0, (z - y0) - PIO2_1T)
            } else {
                // near pi/2, use 33+33+53 bit pi
                let z = z - PIO2_2;
                let y0 = z - PIO2_2T;
                (1, y0, (z - y0) - PIO2_2T)
            }
        } else {
            // negative x
            let z = x + PIO2_1;
            if ix != 0x3ff9_21fb {
                // 33+53 bit pi is good enough
                let y0 = z + PIO2_1T;
                (-1, y0, (z - y0) + PIO2_1T)
            } else {
                // near pi/2, use 33+33+53 bit pi
                let z = z + PIO2_2;
                let y0 = z + PIO2_2T;
                (-1, y0, (z - y0) + PIO2_2T)
            }
        };
    }
    if ix <= 0x4139_21fb {
        // |x| ~<= 2^19*(pi/2), medium size
        let t = x.abs();
        let n = (t * INVPIO2 + 0.5) as i32;
        let fnn = n as f64;
        let mut r = t - fnn * PIO2_1;
        let mut w = fnn * PIO2_1T; // 1st round good to 85 bit
                                   // Here |x| >= 3pi/4, so n >= 2 and the table lookup stays inside;
                                   // an index outside it takes the careful path.
        let y0 = if n < 32 && NPIO2_HW.get((n - 1) as usize).is_some_and(|&hw| hw != ix) {
            r - w // quick check no cancellation
        } else {
            let j = ix >> 20;
            let mut y = r - w;
            let i = j - ((hi(y) >> 20) & 0x7ff);
            if i > 16 {
                // 2nd iteration needed, good to 118
                let t = r;
                w = fnn * PIO2_2;
                r = t - w;
                w = fnn * PIO2_2T - ((t - r) - w);
                y = r - w;
                let i = j - ((hi(y) >> 20) & 0x7ff);
                if i > 49 {
                    // 3rd iteration needed, 151 bits acc
                    let t = r; // will cover all possible cases
                    w = fnn * PIO2_3;
                    r = t - w;
                    w = fnn * PIO2_3T - ((t - r) - w);
                    y = r - w;
                }
            }
            y
        };
        let y1 = (r - y0) - w;
        return if hx < 0 { (-n, -y0, -y1) } else { (n, y0, y1) };
    }
    // all other (large) arguments
    if ix >= EXP_BITS {
        // x is inf or NaN
        let nan = x - x;
        return (0, nan, nan);
    }
    // set z = scalbn(|x|, ilogb(x) - 23)
    let z = with_lo(0.0, lo(x));
    let e0 = (ix >> 20) - 1046; // e0 = ilogb(z) - 23
    let mut z = with_hi(z, ix - (e0 << 20));
    let tx0 = (z as i32) as f64;
    z = (z - tx0) * TWO24;
    let tx1 = (z as i32) as f64;
    z = (z - tx1) * TWO24;
    let tx = [tx0, tx1, z];
    // skip zero terms; tx[0] >= 2^23, so nx stays at least 1
    let mut nx = 3;
    while nx > 1 && at(&tx, nx - 1) == 0.0 {
        nx -= 1;
    }
    let (n, y0, y1) = kernel_rem_pio2(&tx, e0, nx);
    if hx < 0 {
        (-n, -y0, -y1)
    } else {
        (n, y0, y1)
    }
}

/// pi/2 in 24-bit pieces.
const PIO2_PIECES: [f64; 8] = [
    f64::from_bits(0x3ff9_21fb_4000_0000), // 0x1.921fb4p0
    f64::from_bits(0x3e74_442d_0000_0000), // 0x1.4442dp-24
    f64::from_bits(0x3cf8_4698_8000_0000), // 0x1.846988p-48
    f64::from_bits(0x3b78_cc51_6000_0000), // 0x1.8cc516p-72
    f64::from_bits(0x39f0_1b83_8000_0000), // 0x1.01b838p-96
    f64::from_bits(0x387a_2520_4000_0000), // 0x1.a25204p-120
    f64::from_bits(0x36e3_8222_8000_0000), // 0x1.382228p-145
    f64::from_bits(0x3569_f31d_0000_0000), // 0x1.9f31dp-169
];
/// 0x1.0p-24
const TWON24: f64 = f64::from_bits(0x3e70_0000_0000_0000);

/// The remainder over pi/2 of the value whose 24-bit pieces `x[..nx]`
/// carry the exponent `e0`: returns `(n mod 8, y0, y1)`, as
/// `__kernel_rem_pio2` with the precision 2 that `__ieee754_rem_pio2`
/// passes.
///
/// The work arrays have fdlibm's 20 elements, which suffice for every
/// double. Out-of-range accesses, which no double reaches, read zero and
/// drop the write instead of panicking, and the loops that would run past
/// an array stop at its end, so the function terminates for any argument.
fn kernel_rem_pio2(x: &[f64; 3], e0: i32, nx: i32) -> (i32, f64, f64) {
    const JK: i32 = 4; // init_jk[2]
    const JP: i32 = JK;
    const LEN: i32 = 20;
    let mut iq = [0i32; 20];
    let mut f = [0.0f64; 20];
    let mut fq = [0.0f64; 20];
    let mut q = [0.0f64; 20];

    // determine jx, jv, q0, note that 3 > q0
    let jx = nx - 1;
    let mut jv = (e0 - 3) / 24;
    if jv < 0 {
        jv = 0;
    }
    let mut q0 = e0 - 24 * (jv + 1);

    // set up f[0] to f[jx+jk] where f[jx+jk] = ipio2[jv+jk]
    let m = jx + JK;
    for i in 0..=m {
        let j = jv - jx + i;
        let fi = if j < 0 {
            0.0
        } else {
            at(&TWO_OVER_PI, j) as f64
        };
        put(&mut f, i, fi);
    }

    // compute q[0],q[1],...q[jk]
    for i in 0..=JK {
        let mut fw = 0.0;
        for j in 0..=jx {
            fw += at(x, j) * at(&f, jx + i - j);
        }
        put(&mut q, i, fw);
    }

    let mut jz = JK;
    let mut z;
    let mut n;
    let mut ih;
    loop {
        // distill q[] into iq[] reversingly
        let mut i = 0;
        let mut j = jz;
        z = at(&q, jz);
        while j > 0 {
            let fw = ((TWON24 * z) as i32) as f64;
            put(&mut iq, i, (z - TWO24 * fw) as i32);
            z = at(&q, j - 1) + fw;
            i += 1;
            j -= 1;
        }

        // compute n
        z = scalb(z, q0); // actual value of z
        z -= 8.0 * (z * 0.125).floor(); // trim off integer >= 8
        n = z as i32;
        z -= n as f64;
        ih = 0;
        if q0 > 0 {
            // need iq[jz - 1] to determine n
            let i = at(&iq, jz - 1).wrapping_shr((24 - q0) as u32);
            n = n.wrapping_add(i);
            let rest = at(&iq, jz - 1).wrapping_sub(i.wrapping_shl((24 - q0) as u32));
            put(&mut iq, jz - 1, rest);
            ih = rest.wrapping_shr((23 - q0) as u32);
        } else if q0 == 0 {
            ih = at(&iq, jz - 1) >> 23;
        } else if z >= 0.5 {
            ih = 2;
        }

        if ih > 0 {
            // q > 0.5
            n = n.wrapping_add(1);
            let mut carry = 0;
            for i in 0..jz {
                // compute 1-q
                let j = at(&iq, i);
                if carry == 0 {
                    if j != 0 {
                        carry = 1;
                        put(&mut iq, i, 0x100_0000_i32.wrapping_sub(j));
                    }
                } else {
                    put(&mut iq, i, 0xff_ffff_i32.wrapping_sub(j));
                }
            }
            // rare case: chance is 1 in 12
            let last = at(&iq, jz - 1);
            match q0 {
                1 => put(&mut iq, jz - 1, last & 0x7f_ffff),
                2 => put(&mut iq, jz - 1, last & 0x3f_ffff),
                _ => {}
            }
            if ih == 2 {
                z = 1.0 - z;
                if carry != 0 {
                    z -= scalb(1.0, q0);
                }
            }
        }

        // check if recomputation is needed
        if z != 0.0 {
            break;
        }
        let mut j = 0;
        let mut i = jz - 1;
        while i >= JK {
            j |= at(&iq, i);
            i -= 1;
        }
        if j != 0 {
            break;
        }
        // need recomputation: k = no. of terms needed
        let mut k = 1;
        while k < JK && at(&iq, JK - k) == 0 {
            k += 1;
        }
        if jx + jz + k >= LEN - 1 {
            // the arrays would overflow; no double gets here
            break;
        }
        // add q[jz+1] to q[jz+k]
        for i in jz + 1..=jz + k {
            put(&mut f, jx + i, at(&TWO_OVER_PI, jv + i) as f64);
            let mut fw = 0.0;
            for j in 0..=jx {
                fw += at(x, j) * at(&f, jx + i - j);
            }
            put(&mut q, i, fw);
        }
        jz += k;
    }

    // chop off zero terms
    if z == 0.0 {
        jz -= 1;
        q0 -= 24;
        while jz > 0 && at(&iq, jz) == 0 {
            jz -= 1;
            q0 -= 24;
        }
    } else {
        // break z into 24-bit if necessary
        z = scalb(z, -q0);
        if z >= TWO24 {
            let fw = ((TWON24 * z) as i32) as f64;
            put(&mut iq, jz, (z - TWO24 * fw) as i32);
            jz += 1;
            q0 += 24;
            put(&mut iq, jz, fw as i32);
        } else {
            put(&mut iq, jz, z as i32);
        }
    }

    // convert integer "bit" chunk to floating-point value
    let mut fw = scalb(1.0, q0);
    let mut i = jz;
    while i >= 0 {
        put(&mut q, i, fw * at(&iq, i) as f64);
        fw *= TWON24;
        i -= 1;
    }

    // compute PIo2[0,...,jp]*q[jz,...,0]
    let mut i = jz;
    while i >= 0 {
        let mut fw = 0.0;
        let mut k = 0;
        while k <= JP && k <= jz - i {
            fw += at(&PIO2_PIECES, k) * at(&q, i + k);
            k += 1;
        }
        put(&mut fq, jz - i, fw);
        i -= 1;
    }

    // compress fq[] into y[]
    let mut fw = 0.0;
    let mut i = jz;
    while i >= 0 {
        fw += at(&fq, i);
        i -= 1;
    }
    let y0 = if ih == 0 { fw } else { -fw };
    fw = at(&fq, 0) - fw;
    for i in 1..=jz {
        fw += at(&fq, i);
    }
    let y1 = if ih == 0 { fw } else { -fw };
    (n & 7, y0, y1)
}

// ---------------------------------------------------------------------------
// asin, acos
// ---------------------------------------------------------------------------

/// 0x1.921fb54442d18p0
pub(super) const PIO2_HI: f64 = f64::from_bits(0x3ff9_21fb_5444_2d18);
/// 0x1.1a62633145c07p-54
pub(super) const PIO2_LO: f64 = f64::from_bits(0x3c91_a626_3314_5c07);
/// 0x1.921fb54442d18p-1
pub(super) const PIO4_HI: f64 = f64::from_bits(0x3fe9_21fb_5444_2d18);
// coefficients of R(x^2)
/// 0x1.5555555555555p-3
pub(super) const PS0: f64 = f64::from_bits(0x3fc5_5555_5555_5555);
/// -0x1.4d61203eb6f7dp-2
pub(super) const PS1: f64 = f64::from_bits(0xbfd4_d612_03eb_6f7d);
/// 0x1.9c1550e884455p-3
pub(super) const PS2: f64 = f64::from_bits(0x3fc9_c155_0e88_4455);
/// -0x1.48228b5688f3bp-5
pub(super) const PS3: f64 = f64::from_bits(0xbfa4_8228_b568_8f3b);
/// 0x1.9efe07501b288p-11
pub(super) const PS4: f64 = f64::from_bits(0x3f49_efe0_7501_b288);
/// 0x1.23de10dfdf709p-15
pub(super) const PS5: f64 = f64::from_bits(0x3f02_3de1_0dfd_f709);
/// -0x1.33a271c8a2d4bp1
pub(super) const QS1: f64 = f64::from_bits(0xc003_3a27_1c8a_2d4b);
/// 0x1.02ae59c598ac8p1
pub(super) const QS2: f64 = f64::from_bits(0x4000_2ae5_9c59_8ac8);
/// -0x1.6066c1b8d0159p-1
pub(super) const QS3: f64 = f64::from_bits(0xbfe6_066c_1b8d_0159);
/// 0x1.3b8c5b12e9282p-4
pub(super) const QS4: f64 = f64::from_bits(0x3fb3_b8c5_b12e_9282);

/// The arcsine of `x`, as `StrictMath.asin`. `asin(|x| > 1)` is NaN.
#[inline]
pub fn asin(x: f64) -> f64 {
    let hx = hi(x);
    let ix = hx & EXP_SIGNIF_BITS;
    let mut t = 0.0;
    if ix >= 0x3ff0_0000 {
        // |x| >= 1
        if ((ix - 0x3ff0_0000) | lo(x)) == 0 {
            // asin(1) = +-pi/2 with inexact
            return x * PIO2_HI + x * PIO2_LO;
        }
        // asin(|x| > 1) is NaN
        return (x - x) / (x - x);
    } else if ix < 0x3fe0_0000 {
        // |x| < 0.5
        if ix < 0x3e40_0000 {
            // |x| < 2**-27, return x with inexact if x != 0
            if HUGE + x > 1.0 {
                return x;
            }
        } else {
            t = x * x;
        }
        let p = t * (PS0 + t * (PS1 + t * (PS2 + t * (PS3 + t * (PS4 + t * PS5)))));
        let q = 1.0 + t * (QS1 + t * (QS2 + t * (QS3 + t * QS4)));
        let w = p / q;
        return x + x * w;
    }
    // 1 > |x| >= 0.5
    let w = 1.0 - x.abs();
    t = w * 0.5;
    let mut p = t * (PS0 + t * (PS1 + t * (PS2 + t * (PS3 + t * (PS4 + t * PS5)))));
    let mut q = 1.0 + t * (QS1 + t * (QS2 + t * (QS3 + t * QS4)));
    let s = t.sqrt();
    if ix >= 0x3fef_3333 {
        // |x| > 0.975
        let w = p / q;
        t = PIO2_HI - (2.0 * (s + s * w) - PIO2_LO);
    } else {
        let w = with_lo(s, 0);
        let c = (t - w * w) / (s + w);
        let r = p / q;
        p = 2.0 * s * r - (PIO2_LO - 2.0 * c);
        q = PIO4_HI - 2.0 * w;
        t = PIO4_HI - (p - q);
    }
    if hx > 0 {
        t
    } else {
        -t
    }
}

/// The arccosine of `x`, as `StrictMath.acos`. `acos(|x| > 1)` is NaN.
#[inline]
pub fn acos(x: f64) -> f64 {
    let hx = hi(x);
    let ix = hx & EXP_SIGNIF_BITS;
    if ix >= 0x3ff0_0000 {
        // |x| >= 1
        if ((ix - 0x3ff0_0000) | lo(x)) == 0 {
            // |x| == 1
            return if hx > 0 {
                // acos(1) = 0
                0.0
            } else {
                // acos(-1) = pi
                PI + 2.0 * PIO2_LO
            };
        }
        // acos(|x| > 1) is NaN
        return (x - x) / (x - x);
    }
    if ix < 0x3fe0_0000 {
        // |x| < 0.5
        if ix <= 0x3c60_0000 {
            // |x| < 2**-57
            return PIO2_HI + PIO2_LO;
        }
        let z = x * x;
        let p = z * (PS0 + z * (PS1 + z * (PS2 + z * (PS3 + z * (PS4 + z * PS5)))));
        let q = 1.0 + z * (QS1 + z * (QS2 + z * (QS3 + z * QS4)));
        let r = p / q;
        PIO2_HI - (x - (PIO2_LO - x * r))
    } else if hx < 0 {
        // x < -0.5
        let z = (1.0 + x) * 0.5;
        let p = z * (PS0 + z * (PS1 + z * (PS2 + z * (PS3 + z * (PS4 + z * PS5)))));
        let q = 1.0 + z * (QS1 + z * (QS2 + z * (QS3 + z * QS4)));
        let s = z.sqrt();
        let r = p / q;
        let w = r * s - PIO2_LO;
        PI - 2.0 * (s + w)
    } else {
        // x > 0.5
        let z = (1.0 - x) * 0.5;
        let s = z.sqrt();
        let df = with_lo(s, 0);
        let c = (z - df * df) / (s + df);
        let p = z * (PS0 + z * (PS1 + z * (PS2 + z * (PS3 + z * (PS4 + z * PS5)))));
        let q = 1.0 + z * (QS1 + z * (QS2 + z * (QS3 + z * QS4)));
        let r = p / q;
        let w = r * s + c;
        2.0 * (df + w)
    }
}

// ---------------------------------------------------------------------------
// atan, atan2
// ---------------------------------------------------------------------------

/// atan(0.5), atan(1.0), atan(1.5) and atan(inf), high parts.
pub(super) const ATANHI: [f64; 4] = [
    f64::from_bits(0x3fdd_ac67_0561_bb4f), // 0x1.dac670561bb4fp-2
    f64::from_bits(0x3fe9_21fb_5444_2d18), // 0x1.921fb54442d18p-1
    f64::from_bits(0x3fef_730b_d281_f69b), // 0x1.f730bd281f69bp-1
    f64::from_bits(0x3ff9_21fb_5444_2d18), // 0x1.921fb54442d18p0
];
/// atan(0.5), atan(1.0), atan(1.5) and atan(inf), low parts.
pub(super) const ATANLO: [f64; 4] = [
    f64::from_bits(0x3c7a_2b7f_222f_65e2), // 0x1.a2b7f222f65e2p-56
    f64::from_bits(0x3c81_a626_3314_5c07), // 0x1.1a62633145c07p-55
    f64::from_bits(0x3c70_0788_7af0_cbbd), // 0x1.007887af0cbbdp-56
    f64::from_bits(0x3c91_a626_3314_5c07), // 0x1.1a62633145c07p-54
];
/// The coefficients of the arctangent polynomial.
pub(super) const AT: [f64; 11] = [
    f64::from_bits(0x3fd5_5555_5555_550d), // 0x1.555555555550dp-2
    f64::from_bits(0xbfc9_9999_9998_ebc4), // -0x1.999999998ebc4p-3
    f64::from_bits(0x3fc2_4924_9200_83ff), // 0x1.24924920083ffp-3
    f64::from_bits(0xbfbc_71c6_fe23_1671), // -0x1.c71c6fe231671p-4
    f64::from_bits(0x3fb7_45cd_c54c_206e), // 0x1.745cdc54c206ep-4
    f64::from_bits(0xbfb3_b0f2_af74_9a6d), // -0x1.3b0f2af749a6dp-4
    f64::from_bits(0x3fb1_0d66_a0d0_3d51), // 0x1.10d66a0d03d51p-4
    f64::from_bits(0xbfad_de2d_52de_fd9a), // -0x1.dde2d52defd9ap-5
    f64::from_bits(0x3fa9_7b4b_2476_0deb), // 0x1.97b4b24760debp-5
    f64::from_bits(0xbfa2_b444_2c6a_6c2f), // -0x1.2b4442c6a6c2fp-5
    f64::from_bits(0x3f90_ad3a_e322_da11), // 0x1.0ad3ae322da11p-6
];

/// The arctangent of `x`, as `StrictMath.atan`.
///
/// `x` reduces to `t` in `[0, 7/16]` around 0, 0.5, 1, 1.5 or infinity,
/// whose arctangent a polynomial gives.
#[inline]
pub fn atan(x: f64) -> f64 {
    let hx = hi(x);
    let ix = hx & EXP_SIGNIF_BITS;
    if ix >= 0x4410_0000 {
        // |x| >= 2^66
        if ix > EXP_BITS || (ix == EXP_BITS && lo(x) != 0) {
            // NaN
            return x + x;
        }
        return if hx > 0 {
            ATANHI[3] + ATANLO[3]
        } else {
            -ATANHI[3] - ATANLO[3]
        };
    }
    // The reduced argument and, outside [0, 7/16], the arctangent of the
    // point it is relative to.
    let (x, base) = if ix < 0x3fdc_0000 {
        // |x| < 0.4375
        if ix < 0x3e20_0000 && HUGE + x > 1.0 {
            // |x| < 2^-29, raise inexact
            return x;
        }
        (x, None)
    } else {
        let x = x.abs();
        if ix < 0x3ff3_0000 {
            // |x| < 1.1875
            if ix < 0x3fe6_0000 {
                // 7/16 <= |x| < 11/16
                ((2.0 * x - 1.0) / (2.0 + x), Some((ATANHI[0], ATANLO[0])))
            } else {
                // 11/16 <= |x| < 19/16
                ((x - 1.0) / (x + 1.0), Some((ATANHI[1], ATANLO[1])))
            }
        } else if ix < 0x4003_8000 {
            // |x| < 2.4375
            ((x - 1.5) / (1.0 + 1.5 * x), Some((ATANHI[2], ATANLO[2])))
        } else {
            // 2.4375 <= |x| < 2^66
            (-1.0 / x, Some((ATANHI[3], ATANLO[3])))
        }
    };
    // end of argument reduction
    let z = x * x;
    let w = z * z;
    // break sum from i=0 to 10 aT[i]z**(i+1) into odd and even poly
    let s1 = z * (AT[0] + w * (AT[2] + w * (AT[4] + w * (AT[6] + w * (AT[8] + w * AT[10])))));
    let s2 = w * (AT[1] + w * (AT[3] + w * (AT[5] + w * (AT[7] + w * AT[9]))));
    match base {
        None => x - x * (s1 + s2),
        Some((atan_hi, atan_lo)) => {
            let z = atan_hi - ((x * (s1 + s2) - atan_lo) - x);
            if hx < 0 {
                -z
            } else {
                z
            }
        }
    }
}

const TINY: f64 = 1.0e-300;
/// 0x1.921fb54442d18p-1
const PI_O_4: f64 = f64::from_bits(0x3fe9_21fb_5444_2d18);
/// 0x1.921fb54442d18p0
pub(super) const PI_O_2: f64 = f64::from_bits(0x3ff9_21fb_5444_2d18);
/// 0x1.1a62633145c07p-53
pub(super) const PI_LO: f64 = f64::from_bits(0x3ca1_a626_3314_5c07);

/// The angle of the point `(x, y)` in polar coordinates, as
/// `StrictMath.atan2(y, x)`.
#[inline]
pub fn atan2(y: f64, x: f64) -> f64 {
    let hx = hi(x);
    let ix = hx & EXP_SIGNIF_BITS;
    let lx = lo(x);
    let hy = hi(y);
    let iy = hy & EXP_SIGNIF_BITS;
    let ly = lo(y);
    if x.is_nan() || y.is_nan() {
        return x + y;
    }
    if (hx.wrapping_sub(0x3ff0_0000) | lx) == 0 {
        // x = 1.0
        return atan(y);
    }
    let m = ((hy >> 31) & 1) | ((hx >> 30) & 2); // 2*sign(x) + sign(y)

    // when y = 0
    if (iy | ly) == 0 {
        return match m {
            // atan(+/-0, +anything) = +/-0
            0 | 1 => y,
            // atan(+0, -anything) = pi
            2 => PI + TINY,
            // atan(-0, -anything) = -pi
            _ => -PI - TINY,
        };
    }
    // when x = 0
    if (ix | lx) == 0 {
        return if hy < 0 {
            -PI_O_2 - TINY
        } else {
            PI_O_2 + TINY
        };
    }
    // when x is INF
    if ix == EXP_BITS {
        return if iy == EXP_BITS {
            match m {
                0 => PI_O_4 + TINY,        // atan(+INF, +INF)
                1 => -PI_O_4 - TINY,       // atan(-INF, +INF)
                2 => 3.0 * PI_O_4 + TINY,  // atan(+INF, -INF)
                _ => -3.0 * PI_O_4 - TINY, // atan(-INF, -INF)
            }
        } else {
            match m {
                0 => 0.0,        // atan(+..., +INF)
                1 => -0.0,       // atan(-..., +INF)
                2 => PI + TINY,  // atan(+..., -INF)
                _ => -PI - TINY, // atan(-..., -INF)
            }
        };
    }
    // when y is INF
    if iy == EXP_BITS {
        return if hy < 0 {
            -PI_O_2 - TINY
        } else {
            PI_O_2 + TINY
        };
    }

    // compute y/x
    let k = (iy - ix) >> 20;
    let z = if k > 60 {
        // |y/x| > 2**60
        PI_O_2 + 0.5 * PI_LO
    } else if hx < 0 && k < -60 {
        // |y|/x < -2**60
        0.0
    } else {
        // safe to do y/x
        atan((y / x).abs())
    };
    match m {
        0 => z,                // atan(+, +)
        1 => -z,               // atan(-, +)
        2 => PI - (z - PI_LO), // atan(+, -)
        _ => (z - PI_LO) - PI, // atan(-, -)
    }
}

// ---------------------------------------------------------------------------
// exp
// ---------------------------------------------------------------------------

const HALF: [f64; 2] = [0.5, -0.5];
/// 2^-1000: 0x1.0p-1000
pub(super) const TWOM1000: f64 = f64::from_bits(0x0170_0000_0000_0000);
/// 0x1.62e42fefa39efp9
pub(super) const O_THRESHOLD: f64 = f64::from_bits(0x4086_2e42_fefa_39ef);
/// -0x1.74910d52d3051p9
pub(super) const U_THRESHOLD: f64 = f64::from_bits(0xc087_4910_d52d_3051);
/// +-0x1.62e42feep-1
pub(super) const LN2HI: [f64; 2] = [
    f64::from_bits(0x3fe6_2e42_fee0_0000),
    f64::from_bits(0xbfe6_2e42_fee0_0000),
];
/// +-0x1.a39ef35793c76p-33
pub(super) const LN2LO: [f64; 2] = [
    f64::from_bits(0x3dea_39ef_3579_3c76),
    f64::from_bits(0xbdea_39ef_3579_3c76),
];
/// 0x1.71547652b82fep0
pub(super) const INVLN2: f64 = f64::from_bits(0x3ff7_1547_652b_82fe);
/// 0x1.555555555553ep-3
pub(super) const P1: f64 = f64::from_bits(0x3fc5_5555_5555_553e);
/// -0x1.6c16c16bebd93p-9
pub(super) const P2: f64 = f64::from_bits(0xbf66_c16c_16be_bd93);
/// 0x1.1566aaf25de2cp-14
pub(super) const P3: f64 = f64::from_bits(0x3f11_566a_af25_de2c);
/// -0x1.bbd41c5d26bf1p-20
pub(super) const P4: f64 = f64::from_bits(0xbebb_bd41_c5d2_6bf1);
/// 0x1.6376972bea4d0p-25
pub(super) const P5: f64 = f64::from_bits(0x3e66_3769_72be_a4d0);

/// The exponential of `x`, as `StrictMath.exp`.
///
/// `x` reduces to `k*ln2 + r` with `|r| <= 0.5*ln2`, a rational function
/// gives `exp(r)`, and `k` scales it back. `exp(+Inf)` is `+Inf`,
/// `exp(-Inf)` is 0.
#[inline]
pub fn exp(x: f64) -> f64 {
    let mut x = x;
    let mut hi_part = 0.0;
    let mut lo_part = 0.0;
    let mut k = 0;
    let mut hx = hi(x);
    let xsb = ((hx >> 31) & 1) as usize; // sign bit of x
    hx &= EXP_SIGNIF_BITS; // high word of |x|

    // filter out non-finite argument
    if hx >= 0x4086_2e42 {
        // |x| >= 709.78...
        if hx >= EXP_BITS {
            if ((hx & 0xf_ffff) | lo(x)) != 0 {
                // NaN
                return x + x;
            }
            // exp(+-inf) = {inf, 0}
            return if xsb == 0 { x } else { 0.0 };
        }
        if x > O_THRESHOLD {
            // overflow
            return HUGE * HUGE;
        }
        if x < U_THRESHOLD {
            // underflow
            return TWOM1000 * TWOM1000;
        }
    }

    // argument reduction
    if hx > 0x3fd6_2e42 {
        // |x| > 0.5 ln2
        if hx < 0x3ff0_a2b2 {
            // and |x| < 1.5 ln2
            hi_part = x - LN2HI[xsb];
            lo_part = LN2LO[xsb];
            k = 1 - (xsb as i32) - (xsb as i32);
        } else {
            k = (INVLN2 * x + HALF[xsb]) as i32;
            let t = k as f64;
            hi_part = x - t * LN2HI[0]; // t*ln2HI is exact here
            lo_part = t * LN2LO[0];
        }
        x = hi_part - lo_part;
    } else if hx < 0x3e30_0000 {
        // when |x| < 2**-28
        if HUGE + x > 1.0 {
            // trigger inexact
            return 1.0 + x;
        }
    }

    // x is now in primary range
    let t = x * x;
    let c = x - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
    if k == 0 {
        return 1.0 - ((x * c) / (c - 2.0) - x);
    }
    let y = 1.0 - ((lo_part - (x * c) / (2.0 - c)) - hi_part);
    if k >= -1021 {
        // add k to y's exponent
        with_hi(y, hi(y).wrapping_add(k << 20))
    } else {
        // add k to y's exponent
        with_hi(y, hi(y).wrapping_add((k + 1000) << 20)) * TWOM1000
    }
}

// ---------------------------------------------------------------------------
// log, log10
// ---------------------------------------------------------------------------

/// 0x1.62e42feep-1
pub(super) const LN2_HI: f64 = f64::from_bits(0x3fe6_2e42_fee0_0000);
/// 0x1.a39ef35793c76p-33
pub(super) const LN2_LO: f64 = f64::from_bits(0x3dea_39ef_3579_3c76);
/// 0x1.5555555555593p-1
pub(super) const LG1: f64 = f64::from_bits(0x3fe5_5555_5555_5593);
/// 0x1.999999997fa04p-2
pub(super) const LG2: f64 = f64::from_bits(0x3fd9_9999_9997_fa04);
/// 0x1.2492494229359p-2
pub(super) const LG3: f64 = f64::from_bits(0x3fd2_4924_9422_9359);
/// 0x1.c71c51d8e78afp-3
pub(super) const LG4: f64 = f64::from_bits(0x3fcc_71c5_1d8e_78af);
/// 0x1.7466496cb03dep-3
pub(super) const LG5: f64 = f64::from_bits(0x3fc7_4664_96cb_03de);
/// 0x1.39a09d078c69fp-3
pub(super) const LG6: f64 = f64::from_bits(0x3fc3_9a09_d078_c69f);
/// 0x1.2f112df3e5244p-3
pub(super) const LG7: f64 = f64::from_bits(0x3fc2_f112_df3e_5244);
/// The double nearest 1/3, which fdlibm spells 0.33333333333333333.
pub(super) const ONE_THIRD: f64 = f64::from_bits(0x3fd5_5555_5555_5555);

/// The natural logarithm of `x`, as `StrictMath.log`.
///
/// `x` reduces to `2^k * (1+f)` with `sqrt(2)/2 < 1+f < sqrt(2)`, and a
/// polynomial in `s = f/(2+f)` gives `log(1+f)`. `log(+-0)` is `-Inf`,
/// `log(x < 0)` is NaN.
#[cfg(test)]
#[inline]
pub fn log(x: f64) -> f64 {
    let mut x = x;
    let mut hx = hi(x);
    let lx = lo(x);
    let mut k = 0;
    if hx < 0x0010_0000 {
        // x < 2**-1022
        if ((hx & EXP_SIGNIF_BITS) | lx) == 0 {
            // log(+-0) = -inf
            return -TWO54 / 0.0;
        }
        if hx < 0 {
            // log(-#) = NaN
            return (x - x) / 0.0;
        }
        k -= 54;
        x *= TWO54; // subnormal number, scale up x
        hx = hi(x);
    }
    if hx >= EXP_BITS {
        return x + x;
    }
    k += (hx >> 20) - 1023;
    hx &= 0x000f_ffff;
    let i = (hx + 0x9_5f64) & 0x10_0000;
    x = with_hi(x, hx | (i ^ 0x3ff0_0000)); // normalize x or x/2
    k += i >> 20;
    let f = x - 1.0;
    if (0x000f_ffff & (2 + hx)) < 3 {
        // |f| < 2**-20
        if f == 0.0 {
            if k == 0 {
                return 0.0;
            }
            let dk = k as f64;
            return dk * LN2_HI + dk * LN2_LO;
        }
        let r = f * f * (0.5 - ONE_THIRD * f);
        if k == 0 {
            return f - r;
        }
        let dk = k as f64;
        return dk * LN2_HI - ((r - dk * LN2_LO) - f);
    }
    let s = f / (2.0 + f);
    let dk = k as f64;
    let z = s * s;
    let mut i = hx - 0x6_147a;
    let w = z * z;
    let j = 0x6_b851 - hx;
    let t1 = w * (LG2 + w * (LG4 + w * LG6));
    let t2 = z * (LG1 + w * (LG3 + w * (LG5 + w * LG7)));
    i |= j;
    let r = t2 + t1;
    if i > 0 {
        let hfsq = 0.5 * f * f;
        if k == 0 {
            f - (hfsq - s * (hfsq + r))
        } else {
            dk * LN2_HI - ((hfsq - (s * (hfsq + r) + dk * LN2_LO)) - f)
        }
    } else if k == 0 {
        f - s * (f - r)
    } else {
        dk * LN2_HI - ((s * (f - r) - dk * LN2_LO) - f)
    }
}

/// 0x1.bcb7b1526e50ep-2
pub(super) const IVLN10: f64 = f64::from_bits(0x3fdb_cb7b_1526_e50e);
/// 0x1.34413509f6p-2
pub(super) const LOG10_2HI: f64 = f64::from_bits(0x3fd3_4413_509f_6000);
/// 0x1.9fef311f12b36p-42
pub(super) const LOG10_2LO: f64 = f64::from_bits(0x3d59_fef3_11f1_2b36);

/// The base 10 logarithm of `x`, as `StrictMath.log10`.
///
/// With `n = ilogb(x)`, plus one when negative,
/// `log10(x) = n*log10(2) + log10(e)*log(x / 2^n)`.
#[cfg(test)]
#[inline]
pub fn log10(x: f64) -> f64 {
    let mut x = x;
    let mut hx = hi(x);
    let lx = lo(x);
    let mut k = 0;
    if hx < 0x0010_0000 {
        // x < 2**-1022
        if ((hx & EXP_SIGNIF_BITS) | lx) == 0 {
            // log(+-0) = -inf
            return -TWO54 / 0.0;
        }
        if hx < 0 {
            // log(-#) = NaN
            return (x - x) / 0.0;
        }
        k -= 54;
        x *= TWO54; // subnormal number, scale up x
        hx = hi(x);
    }
    if hx >= EXP_BITS {
        return x + x;
    }
    k += (hx >> 20) - 1023;
    let i = ((k as u32) >> 31) as i32; // (k & SIGN_BIT) >>> 31
    hx = (hx & 0x000f_ffff) | ((0x3ff - i) << 20);
    let y = (k + i) as f64;
    x = with_hi(x, hx); // replace high word of x with hx
    let z = y * LOG10_2LO + IVLN10 * log(x);
    z + y * LOG10_2HI
}

// ---------------------------------------------------------------------------
// pow
// ---------------------------------------------------------------------------

/// 2^53: 0x1.0p53
pub(super) const TWO53: f64 = f64::from_bits(0x4340_0000_0000_0000);
/// 1/ln2: 0x1.7154_7652_b82fep0
const INV_LN2: f64 = f64::from_bits(0x3ff7_1547_652b_82fe);
/// 24 bits of 1/ln2: 0x1.715476p0
const INV_LN2_H: f64 = f64::from_bits(0x3ff7_1547_6000_0000);
/// 1/ln2 tail: 0x1.4ae0_bf85_ddf44p-26
const INV_LN2_L: f64 = f64::from_bits(0x3e54_ae0b_f85d_df44);
/// 2/(3ln2): 0x1.ec70_9dc3_a03fdp-1
pub(super) const CP: f64 = f64::from_bits(0x3fee_c709_dc3a_03fd);
/// (float)CP: 0x1.ec709ep-1
pub(super) const CP_H: f64 = f64::from_bits(0x3fee_c709_e000_0000);
/// The tail of CP_H: -0x1.e2fe_0145_b01f5p-28
pub(super) const CP_L: f64 = f64::from_bits(0xbe3e_2fe0_145b_01f5);
pub(super) const BP: [f64; 2] = [1.0, 1.5];
/// 0 and 0x1.2b80_34p-1
pub(super) const DP_H: [f64; 2] = [0.0, f64::from_bits(0x3fe2_b803_4000_0000)];
/// 0 and 0x1.cfde_b43c_fd006p-27
pub(super) const DP_L: [f64; 2] = [0.0, f64::from_bits(0x3e4c_fdeb_43cf_d006)];
// poly coefs for (3/2)*(log(x)-2s-2/3*s**3
/// 0x1.3333_3333_33303p-1
pub(super) const L1: f64 = f64::from_bits(0x3fe3_3333_3333_3303);
/// 0x1.b6db_6db6_fabffp-2
pub(super) const L2: f64 = f64::from_bits(0x3fdb_6db6_db6f_abff);
/// 0x1.5555_5518_f264dp-2
pub(super) const L3: f64 = f64::from_bits(0x3fd5_5555_518f_264d);
/// 0x1.1746_0a91_d4101p-2
pub(super) const L4: f64 = f64::from_bits(0x3fd1_7460_a91d_4101);
/// 0x1.d864_a93c_9db65p-3
pub(super) const L5: f64 = f64::from_bits(0x3fcd_864a_93c9_db65);
/// 0x1.a7e2_84a4_54eefp-3
pub(super) const L6: f64 = f64::from_bits(0x3fca_7e28_4a45_4eef);
/// -(1024-log2(ovfl+.5ulp)), which fdlibm spells 8.0085662595372944372e-0017.
const OVT: f64 = f64::from_bits(0x3c97_1547_652b_82fe);
/// 0x1.62e4_2fef_a39efp-1
pub(super) const LG2_FULL: f64 = f64::from_bits(0x3fe6_2e42_fefa_39ef);
/// 0x1.62e43p-1
pub(super) const LG2_H: f64 = f64::from_bits(0x3fe6_2e43_0000_0000);
/// -0x1.05c6_10ca_86c39p-29
pub(super) const LG2_L: f64 = f64::from_bits(0xbe20_5c61_0ca8_6c39);

/// `x` raised to the power `y`, as `StrictMath.pow`.
///
/// With `x = 2^n * (1+f)`, the function computes `log2(x)` in two pieces,
/// `y*log2(x) = n + y'` in simulated multi-precision with `|y'| <= 0.5`,
/// and returns `2^n * exp(y'*ln2)`. The special cases come first, in
/// fdlibm's order.
pub fn pow(x: f64, y: f64) -> f64 {
    let hx = hi(x);
    let lx = lo(x) as u32;
    let hy = hi(y);
    let ly = lo(y) as u32;
    let mut ix = hx & EXP_SIGNIF_BITS;
    let iy = hy & EXP_SIGNIF_BITS;

    // y == zero: x**0 = 1
    if (iy as u32 | ly) == 0 {
        return 1.0;
    }
    // +-NaN return x + y
    if ix > EXP_BITS || (ix == EXP_BITS && lx != 0) || iy > EXP_BITS || (iy == EXP_BITS && ly != 0)
    {
        return x + y;
    }

    // When x < 0, determine if y is an odd integer:
    // y_is_int = 0 ... y is not an integer
    // y_is_int = 1 ... y is an odd int
    // y_is_int = 2 ... y is an even int
    let mut y_is_int = 0;
    if hx < 0 {
        if iy >= 0x4340_0000 {
            // |y| >= 2^53, an even integer
            y_is_int = 2;
        } else if iy >= 0x3ff0_0000 {
            let k = (iy >> 20) - 0x3ff; // exponent
            if k > 20 {
                let j = ly >> (52 - k);
                if (j << (52 - k)) == ly {
                    y_is_int = 2 - (j & 1) as i32;
                }
            } else if ly == 0 {
                let j = iy >> (20 - k);
                if (j << (20 - k)) == iy {
                    y_is_int = 2 - (j & 1);
                }
            }
        }
    }

    // special value of y
    if ly == 0 {
        if iy == EXP_BITS {
            // y is +-inf
            return if (ix.wrapping_sub(0x3ff0_0000) as u32 | lx) == 0 {
                // (+-1)**+-inf is NaN
                y - y
            } else if ix >= 0x3ff0_0000 {
                // (|x| > 1)**+-inf = inf, 0
                if hy >= 0 {
                    y
                } else {
                    0.0
                }
            } else if hy < 0 {
                // (|x| < 1)**-inf = inf
                -y
            } else {
                // (|x| < 1)**+inf = 0
                0.0
            };
        }
        if iy == 0x3ff0_0000 {
            // y is +-1
            return if hy < 0 { 1.0 / x } else { x };
        }
        if hy == 0x4000_0000 {
            // y is 2
            return x * x;
        }
        if hy == 0x3fe0_0000 && hx >= 0 {
            // y is 0.5 and x >= +0
            return x.sqrt();
        }
    }

    let mut x_abs = x.abs();
    // special value of x
    if lx == 0 && (ix == EXP_BITS || ix == 0 || ix == 0x3ff0_0000) {
        let mut z = x_abs; // x is +-0, +-inf, +-1
        if hy < 0 {
            z = 1.0 / z; // z = (1/|x|)
        }
        if hx < 0 {
            if ((ix - 0x3ff0_0000) | y_is_int) == 0 {
                // (-1)**non-int is NaN
                z = (z - z) / (z - z);
            } else if y_is_int == 1 {
                // (x < 0)**odd = -(|x|**odd)
                z = -z;
            }
        }
        return z;
    }

    let mut n = (hx >> 31) + 1;

    // (x < 0)**(non-int) is NaN
    if (n | y_is_int) == 0 {
        return (x - x) / (x - x);
    }

    let mut s = 1.0; // s (sign of result -ve**odd) = -1 else = 1
    if (n | (y_is_int - 1)) == 0 {
        s = -1.0; // (-ve)**(odd int)
    }

    let (t1, t2) = if iy > 0x41e0_0000 {
        // |y| > 2^31
        if iy > 0x43f0_0000 {
            // |y| > 2^64, must overflow or underflow
            if ix <= 0x3fef_ffff {
                return if hy < 0 { HUGE * HUGE } else { TINY * TINY };
            }
            if ix >= 0x3ff0_0000 {
                return if hy > 0 { HUGE * HUGE } else { TINY * TINY };
            }
        }
        // over/underflow if x is not close to one
        if ix < 0x3fef_ffff {
            return if hy < 0 {
                s * HUGE * HUGE
            } else {
                s * TINY * TINY
            };
        }
        if ix > 0x3ff0_0000 {
            return if hy > 0 {
                s * HUGE * HUGE
            } else {
                s * TINY * TINY
            };
        }
        // now |1-x| is tiny <= 2**-20, sufficient to compute
        // log(x) by x - x^2/2 + x^3/3 - x^4/4
        let t = x_abs - 1.0; // t has 20 trailing zeros
        let w = (t * t) * (0.5 - t * (ONE_THIRD - t * 0.25));
        let u = INV_LN2_H * t; // INV_LN2_H has 21 sig. bits
        let v = t * INV_LN2_L - w * INV_LN2;
        let t1 = with_lo(u + v, 0);
        (t1, v - (t1 - u))
    } else {
        n = 0;
        // Take care of subnormal numbers
        if ix < 0x0010_0000 {
            x_abs *= TWO53;
            n -= 53;
            ix = hi(x_abs);
        }
        n += (ix >> 20) - 0x3ff;
        let j = ix & 0x000f_ffff;
        // Determine interval
        ix = j | 0x3ff0_0000; // Normalize ix
        let k: usize = if j <= 0x3_988e {
            0 // |x| < sqrt(3/2)
        } else if j < 0xb_b67a {
            1 // |x| < sqrt(3)
        } else {
            n += 1;
            ix -= 0x0010_0000;
            0
        };
        x_abs = with_hi(x_abs, ix);

        // Compute ss = s_h + s_l = (x-1)/(x+1) or (x-1.5)/(x+1.5)
        let u = x_abs - BP[k];
        let v = 1.0 / (x_abs + BP[k]);
        let ss = u * v;
        let s_h = with_lo(ss, 0);
        // t_h = x_abs + BP[k] High
        let t_h = with_hi(
            0.0,
            ((ix >> 1) | 0x2000_0000) + 0x0008_0000 + ((k as i32) << 18),
        );
        let t_l = x_abs - (t_h - BP[k]);
        let s_l = v * ((u - s_h * t_h) - s_h * t_l);
        // Compute log(x_abs)
        let s2 = ss * ss;
        let mut r = s2 * s2 * (L1 + s2 * (L2 + s2 * (L3 + s2 * (L4 + s2 * (L5 + s2 * L6)))));
        r += s_l * (s_h + ss);
        let s2 = s_h * s_h;
        let t_h = with_lo(3.0 + s2 + r, 0);
        let t_l = r - ((t_h - 3.0) - s2);
        // u+v = ss*(1+...)
        let u = s_h * t_h;
        let v = s_l * t_h + t_l * ss;
        // 2/(3log2)*(ss + ...)
        let p_h = with_lo(u + v, 0);
        let p_l = v - (p_h - u);
        let z_h = CP_H * p_h; // CP_H + CP_L = 2/(3*log2)
        let z_l = CP_L * p_h + p_l * CP + DP_L[k];
        // log2(x_abs) = (ss + ..)*2/(3*log2) = n + DP_H + z_h + z_l
        let t = n as f64;
        let t1 = with_lo(((z_h + z_l) + DP_H[k]) + t, 0);
        (t1, z_l - (((t1 - t) - DP_H[k]) - z_h))
    };

    // Split up y into (y1 + y2) and compute (y1 + y2) * (t1 + t2)
    let y1 = with_lo(y, 0);
    let p_l = (y - y1) * t1 + y * t2;
    let mut p_h = y1 * t1;
    let z = p_l + p_h;
    let j = hi(z);
    let i = lo(z);
    if j >= 0x4090_0000 {
        // z >= 1024
        if (j.wrapping_sub(0x4090_0000) | i) != 0 {
            // if z > 1024, overflow
            return s * INFINITY;
        }
        if p_l + OVT > z - p_h {
            // overflow
            return s * INFINITY;
        }
    } else if (j & EXP_SIGNIF_BITS) >= 0x4090_cc00 {
        // z <= -1075
        if (j.wrapping_sub(0xc090_cc00_u32 as i32) | i) != 0 {
            // z < -1075, underflow
            return s * 0.0;
        }
        if p_l <= z - p_h {
            // underflow
            return s * 0.0;
        }
    }

    // Compute 2**(p_h+p_l)
    let i = j & EXP_SIGNIF_BITS;
    let mut k = (i >> 20) - 0x3ff;
    let mut n = 0;
    if i > 0x3fe0_0000 {
        // if |z| > 0.5, set n = [z + 0.5]
        n = j.wrapping_add(0x0010_0000_i32.wrapping_shr((k + 1) as u32));
        k = ((n & EXP_SIGNIF_BITS) >> 20) - 0x3ff; // new k for n
        let t = with_hi(0.0, n & !0x000f_ffff_i32.wrapping_shr(k as u32));
        n = ((n & 0x000f_ffff) | 0x0010_0000).wrapping_shr((20 - k) as u32);
        if j < 0 {
            n = n.wrapping_neg();
        }
        p_h -= t;
    }
    let t = with_lo(p_l + p_h, 0);
    let u = t * LG2_H;
    let v = (p_l - (t - p_h)) * LG2_FULL + t * LG2_L;
    let mut z = u + v;
    let w = v - (z - u);
    let t = z * z;
    let t1 = z - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
    let r = (z * t1) / (t1 - 2.0) - (w + z * w);
    z = 1.0 - (r - z);
    let j = hi(z).wrapping_add(n.wrapping_shl(20));
    if (j >> 20) <= 0 {
        z = scalb(z, n); // subnormal output
    } else {
        z = with_hi(z, hi(z).wrapping_add(n.wrapping_shl(20)));
    }
    s * z
}

/// Every expectation comes from Java's `StrictMath` (JDK 25), through a Java
/// program that writes `fdlibm_test_data.rs`:
///
/// - `UNARY`, `ATAN2` and `POW` hold the bits that `StrictMath` returns for
///   special values and for the arguments on either side of each branch
///   threshold of fdlibm: subnormals, the extremes, multiples of pi/2 near
///   and far, the overflow and underflow limits of `exp` and `pow`, and
///   `pow`'s special cases for zero, one, infinity, negative bases and huge
///   exponents.
/// - `SWEEP` holds, for each function, the hash of the results of each chunk
///   of `SWEEP_CHUNK` pseudo-random arguments. The program draws them with
///   the generators below (`Rng` seeded with `0x5eed0000 + id`, then
///   `unary_arg`, `atan2_arg`, `pow_base` and `pow_exponent` with the
///   parameters of `sweep`) and folds the canonical result bits with `fold`.
///   To find the vector of a chunk that fails, print the chunk's arguments
///   and results on both sides.
#[cfg(test)]
mod tests {
    use super::test_data::{ATAN2, POW, SWEEP, SWEEP_CHUNK, UNARY};
    use super::*;

    const CANONICAL_NAN: u64 = 0x7ff8_0000_0000_0000;

    /// The bits of `v`, with every NaN as the canonical one.
    fn canonical(v: f64) -> u64 {
        if v.is_nan() {
            CANONICAL_NAN
        } else {
            v.to_bits()
        }
    }

    type UnaryFn = fn(f64) -> f64;

    const UNARY_FNS: [(&str, UnaryFn); 9] = [
        ("sin", sin),
        ("cos", cos),
        ("tan", tan),
        ("asin", asin),
        ("acos", acos),
        ("atan", atan),
        ("exp", exp),
        ("log", log),
        ("log10", log10),
    ];

    #[test]
    fn fdlibm_unary_vectors_match_strict_math() {
        let mut failures = 0;
        for row in UNARY {
            let x = f64::from_bits(row[0]);
            for (index, (name, f)) in UNARY_FNS.iter().enumerate() {
                let expected = row[index + 1];
                let actual = canonical(f(x));
                if actual != expected {
                    failures += 1;
                    eprintln!(
                        "{name}({x:e} = {:#018x}): expected {:#018x} ({:e}), got {actual:#018x} ({:e})",
                        row[0],
                        expected,
                        f64::from_bits(expected),
                        f64::from_bits(actual)
                    );
                }
            }
        }
        assert_eq!(failures, 0, "unary vectors that differ from StrictMath");
    }

    fn check_binary(name: &str, rows: &[[u64; 3]], f: fn(f64, f64) -> f64) {
        let mut failures = 0;
        for row in rows {
            let a = f64::from_bits(row[0]);
            let b = f64::from_bits(row[1]);
            let actual = canonical(f(a, b));
            if actual != row[2] {
                failures += 1;
                eprintln!(
                    "{name}({a:e}, {b:e} = {:#018x}, {:#018x}): expected {:#018x} ({:e}), got {actual:#018x} ({:e})",
                    row[0],
                    row[1],
                    row[2],
                    f64::from_bits(row[2]),
                    f64::from_bits(actual)
                );
            }
        }
        assert_eq!(failures, 0, "{name} vectors that differ from StrictMath");
    }

    #[test]
    fn fdlibm_atan2_vectors_match_strict_math() {
        check_binary("atan2", ATAN2, atan2);
    }

    #[test]
    fn fdlibm_pow_vectors_match_strict_math() {
        check_binary("pow", POW, pow);
    }

    #[test]
    fn fdlibm_vector_tables_cover_every_function() {
        // A truncated table would pass vacuously.
        assert!(UNARY.len() >= 300, "unary rows: {}", UNARY.len());
        assert!(ATAN2.len() >= 450, "atan2 rows: {}", ATAN2.len());
        assert!(POW.len() >= 1_000, "pow rows: {}", POW.len());
        assert_eq!(SWEEP.len(), 11);
    }

    // The sweep: for each function, chunks of pseudo-random arguments, each
    // chunk checked against the hash of the bits StrictMath returns for it.

    /// SplitMix64.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }
    }

    /// A double in `[0, 1)` from the high 53 bits of `r`.
    fn unit(r: u64) -> f64 {
        (r >> 11) as f64 * f64::from_bits(0x3ca0_0000_0000_0000)
    }

    /// The double of the sign bit `sign`, the unbiased exponent `e` and the
    /// low 52 bits of `mantissa`.
    fn compose(sign: u64, e: i64, mantissa: u64) -> f64 {
        f64::from_bits((sign << 63) | (((e + 1023) as u64) << 52) | (mantissa & 0xf_ffff_ffff_ffff))
    }

    /// An argument of a unary function: random bits, a normal double with
    /// an exponent in `[emin, emax]`, a value in `[lo, hi)`, or a subnormal.
    fn unary_arg(rng: &mut Rng, emin: i64, emax: i64, lo: f64, hi: f64) -> f64 {
        let r1 = rng.next();
        let r2 = rng.next();
        match r1 & 7 {
            0 => f64::from_bits(r2),
            1..=5 => {
                let span = (emax - emin + 1) as u64;
                compose((r1 >> 7) & 1, emin + ((r1 >> 8) % span) as i64, r2)
            }
            6 => lo + (hi - lo) * unit(r2),
            _ => {
                f64::from_bits(((r1 >> 7) << 63) | ((r2 & 0xf_ffff_ffff_ffff) >> ((r1 >> 8) % 52)))
            }
        }
    }

    /// An argument of `atan2`: random bits, a double with an exponent in
    /// `[-80, 80]`, or a value in `[-4, 4)`.
    fn atan2_arg(rng: &mut Rng) -> f64 {
        let r1 = rng.next();
        let r2 = rng.next();
        match r1 & 3 {
            0 => f64::from_bits(r2),
            1 | 2 => compose((r1 >> 7) & 1, -80 + ((r1 >> 8) % 161) as i64, r2),
            _ => -4.0 + 8.0 * unit(r2),
        }
    }

    /// A base of `pow`: random bits, a double with an exponent in
    /// `[-30, 30]`, a value near +-1, a value in `[0, 4)`, or a subnormal.
    fn pow_base(rng: &mut Rng) -> f64 {
        let r1 = rng.next();
        let r2 = rng.next();
        let sign = (r1 >> 7) & 1;
        match r1 & 7 {
            0 => f64::from_bits(r2),
            1..=3 => compose(sign, -30 + ((r1 >> 8) % 61) as i64, r2),
            4 | 5 => {
                let scale = compose(0, -(((r1 >> 8) % 50) as i64), 0);
                let v = 1.0 + (unit(r2) - 0.5) * scale;
                if sign == 0 {
                    v
                } else {
                    -v
                }
            }
            6 => 4.0 * unit(r2),
            _ => f64::from_bits((sign << 63) | ((r2 & 0xf_ffff_ffff_ffff) >> ((r1 >> 8) % 52))),
        }
    }

    /// An exponent of `pow`: random bits, an integer or half-integer in
    /// `[-1100, 1100]`, a double with an exponent in `[-20, 12]` or in
    /// `[28, 70]`, or a value in `[-10, 10)`.
    fn pow_exponent(rng: &mut Rng) -> f64 {
        let r1 = rng.next();
        let r2 = rng.next();
        let sign = (r1 >> 7) & 1;
        match r1 & 7 {
            0 => f64::from_bits(r2),
            1 | 2 => (((r1 >> 8) % 2201) as i64 - 1100) as f64,
            3 => (((r1 >> 8) % 2201) as i64 - 1100) as f64 + 0.5,
            4 | 5 => compose(sign, -20 + ((r1 >> 8) % 33) as i64, r2),
            6 => -10.0 + 20.0 * unit(r2),
            _ => compose(sign, 28 + ((r1 >> 8) % 43) as i64, r2),
        }
    }

    /// Folds the bits of `v` into `hash`.
    fn fold(hash: u64, v: f64) -> u64 {
        let h = (hash ^ canonical(v)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        h ^ (h >> 32)
    }

    const HASH_SEED: u64 = 0xcbf2_9ce4_8422_2325;

    /// The arguments of the chunks of function `id`, in the order the
    /// generators draw them: `(x, 0)` for a unary function, `(y, x)` for
    /// `atan2` and `(x, y)` for `pow`.
    fn sweep_args(id: usize) -> Vec<(f64, f64)> {
        let count = SWEEP[id].len() * SWEEP_CHUNK;
        let mut rng = Rng(0x5eed_0000 + id as u64);
        let mut args = Vec::with_capacity(count);
        for _ in 0..count {
            args.push(match id {
                0..=2 => (unary_arg(&mut rng, -40, 40, -8.0, 8.0), 0.0),
                3 | 4 => (unary_arg(&mut rng, -40, 1, -1.0, 1.0), 0.0),
                5 => (unary_arg(&mut rng, -40, 80, -4.0, 4.0), 0.0),
                6 => (unary_arg(&mut rng, -40, 11, -750.0, 750.0), 0.0),
                7 | 8 => (unary_arg(&mut rng, -1022, 1023, 0.0, 2.0), 0.0),
                9 => {
                    let y = atan2_arg(&mut rng);
                    (y, atan2_arg(&mut rng))
                }
                _ => {
                    let x = pow_base(&mut rng);
                    (x, pow_exponent(&mut rng))
                }
            });
        }
        args
    }

    /// The hashes of the chunks of `results`.
    fn sweep_hashes(results: &[f64]) -> Vec<u64> {
        results
            .chunks(SWEEP_CHUNK)
            .map(|chunk| chunk.iter().fold(HASH_SEED, |hash, &v| fold(hash, v)))
            .collect()
    }

    /// The results of function `id` of the scalar functions.
    fn scalar_results(id: usize, args: &[(f64, f64)]) -> Vec<f64> {
        args.iter()
            .map(|&(a, b)| match id {
                9 => atan2(a, b),
                10 => pow(a, b),
                _ => UNARY_FNS[id].1(a),
            })
            .collect()
    }

    /// The hashes of the chunks of function `id`.
    fn sweep(id: usize) -> Vec<u64> {
        sweep_hashes(&scalar_results(id, &sweep_args(id)))
    }

    #[test]
    fn fdlibm_random_sweep_matches_strict_math() {
        const NAMES: [&str; 11] = [
            "sin", "cos", "tan", "asin", "acos", "atan", "exp", "log", "log10", "atan2", "pow",
        ];
        let mut failures = Vec::new();
        for (id, expected) in SWEEP.iter().enumerate() {
            for (chunk, (actual, expected)) in sweep(id).iter().zip(expected.iter()).enumerate() {
                if actual != expected {
                    failures.push(format!("{} chunk {chunk}", NAMES[id]));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "sweep chunks that differ from StrictMath: {failures:?}"
        );
    }

    #[test]
    fn fdlibm_scalb_matches_java() {
        // Math.scalb rounds once, also into and out of the subnormal range.
        assert_eq!(scalb(1.0, 0), 1.0);
        assert_eq!(scalb(1.5, 1023).to_bits(), 0x7fe8_0000_0000_0000);
        assert_eq!(scalb(1.0, 1024), f64::INFINITY);
        assert_eq!(
            scalb(f64::from_bits(1), 2097).to_bits(),
            0x7fe0_0000_0000_0000
        );
        assert_eq!(scalb(1.0, -1074).to_bits(), 1);
        assert_eq!(scalb(1.0, -1075).to_bits(), 0);
        assert_eq!(scalb(1.5, -1074).to_bits(), 2);
        assert_eq!(scalb(f64::MAX, -2098).to_bits(), 1);
        assert_eq!(scalb(f64::MAX, -2099).to_bits(), 0);
        assert_eq!(scalb(f64::from_bits(1), 1074), 1.0);
        assert_eq!(scalb(-3.0, -1), -1.5);
        assert!(scalb(f64::NAN, 5).is_nan());
        assert_eq!(scalb(f64::INFINITY, -2000), f64::INFINITY);
        assert_eq!(scalb(1.0, i32::MAX), f64::INFINITY);
        assert_eq!(scalb(1.0, i32::MIN), 0.0);
    }

    // The vector functions: every lane must return the bits of the scalar
    // function, and so of StrictMath.

    use crate::kernel::expr::ops::kernels::LANES;
    use crate::kernel::expr::ops::vmath;
    use std::simd::Simd;

    type V = Simd<f64, LANES>;
    type VectorFn = fn(V) -> V;

    const VECTOR_FNS: [(&str, VectorFn); 9] = [
        ("sin", vmath::sin),
        ("cos", vmath::cos),
        ("tan", vmath::tan),
        ("asin", vmath::asin),
        ("acos", vmath::acos),
        ("atan", vmath::atan),
        ("exp", vmath::exp),
        ("log", vmath::log),
        ("log10", vmath::log10),
    ];

    /// `f` of each of `args`, [`LANES`] at a time.
    fn vector_unary(args: &[f64], f: VectorFn) -> Vec<f64> {
        args.chunks(LANES)
            .flat_map(|chunk| f(V::load_or_default(chunk)).to_array()[..chunk.len()].to_vec())
            .collect()
    }

    /// `f` of each pair of `args`, [`LANES`] at a time.
    fn vector_binary(args: &[(f64, f64)], f: fn(V, V) -> V) -> Vec<f64> {
        args.chunks(LANES)
            .flat_map(|chunk| {
                let a: Vec<f64> = chunk.iter().map(|p| p.0).collect();
                let b: Vec<f64> = chunk.iter().map(|p| p.1).collect();
                f(V::load_or_default(&a), V::load_or_default(&b)).to_array()[..chunk.len()].to_vec()
            })
            .collect()
    }

    /// The results of function `id` of the vector functions.
    fn vector_results(id: usize, args: &[(f64, f64)]) -> Vec<f64> {
        match id {
            9 => vector_binary(args, vmath::atan2),
            10 => vector_binary(args, vmath::pow),
            _ => {
                let xs: Vec<f64> = args.iter().map(|p| p.0).collect();
                vector_unary(&xs, VECTOR_FNS[id].1)
            }
        }
    }

    const NAMES: [&str; 11] = [
        "sin", "cos", "tan", "asin", "acos", "atan", "exp", "log", "log10", "atan2", "pow",
    ];

    /// Asserts that the vector function `id` returns the scalar bits for
    /// every argument, and returns how many arguments there were.
    fn assert_vector_matches_scalar(id: usize, args: &[(f64, f64)]) -> usize {
        let expected = scalar_results(id, args);
        let actual = vector_results(id, args);
        let mut failures = 0;
        for ((&(a, b), &e), &v) in args.iter().zip(&expected).zip(&actual) {
            if canonical(e) != canonical(v) {
                failures += 1;
                if failures <= 10 {
                    eprintln!(
                        "{}({a:e} = {:#018x}, {b:e} = {:#018x}): scalar {e:e} = {:#018x}, vector {v:e} = {:#018x}",
                        NAMES[id],
                        a.to_bits(),
                        b.to_bits(),
                        e.to_bits(),
                        v.to_bits()
                    );
                }
            }
        }
        assert_eq!(
            failures, 0,
            "{} lanes that differ from the scalar function",
            NAMES[id]
        );
        args.len()
    }

    #[test]
    fn vmath_unary_vectors_match_strict_math() {
        let xs: Vec<f64> = UNARY.iter().map(|row| f64::from_bits(row[0])).collect();
        let mut failures = 0;
        for (index, (name, f)) in VECTOR_FNS.iter().enumerate() {
            for (row, v) in UNARY.iter().zip(vector_unary(&xs, *f)) {
                if canonical(v) != row[index + 1] {
                    failures += 1;
                    eprintln!(
                        "{name}({:#018x}): expected {:#018x}, got {:#018x}",
                        row[0],
                        row[index + 1],
                        canonical(v)
                    );
                }
            }
        }
        assert_eq!(failures, 0, "unary vectors that differ from StrictMath");
    }

    #[test]
    fn vmath_binary_vectors_match_strict_math() {
        for (name, rows, f) in [
            ("atan2", ATAN2, vmath::atan2 as fn(V, V) -> V),
            ("pow", POW, vmath::pow),
        ] {
            let args: Vec<(f64, f64)> = rows
                .iter()
                .map(|row| (f64::from_bits(row[0]), f64::from_bits(row[1])))
                .collect();
            let mut failures = 0;
            for (row, v) in rows.iter().zip(vector_binary(&args, f)) {
                if canonical(v) != row[2] {
                    failures += 1;
                    eprintln!(
                        "{name}({:#018x}, {:#018x}): expected {:#018x}, got {:#018x}",
                        row[0],
                        row[1],
                        row[2],
                        canonical(v)
                    );
                }
            }
            assert_eq!(failures, 0, "{name} vectors that differ from StrictMath");
        }
    }

    #[test]
    fn vmath_random_sweep_matches_strict_math() {
        let mut failures = Vec::new();
        for (id, expected) in SWEEP.iter().enumerate() {
            let hashes = sweep_hashes(&vector_results(id, &sweep_args(id)));
            for (chunk, (actual, expected)) in hashes.iter().zip(expected.iter()).enumerate() {
                if actual != expected {
                    failures.push(format!("{} chunk {chunk}", NAMES[id]));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "sweep chunks that differ from StrictMath: {failures:?}"
        );
    }

    /// Doubles around each high word of `thresholds`: the word and its
    /// neighbours, with low words 0, 1, the middle, all ones and random,
    /// on either sign.
    fn around(thresholds: &[i32], rng: &mut Rng) -> Vec<f64> {
        let mut out = Vec::new();
        for &threshold in thresholds {
            for high in [threshold - 1, threshold, threshold + 1] {
                for low in [0, 1, 0x8000_0000_u32 as i32, -1, rng.next() as i32] {
                    let x = from_hi_lo(high, low);
                    out.push(x);
                    out.push(-x);
                }
            }
        }
        out
    }

    /// The doubles `k` ulps around `x` for `k` in `-steps..=steps`.
    fn ulps_around(x: f64, steps: i64) -> impl Iterator<Item = f64> {
        (-steps..=steps).map(move |k| f64::from_bits((x.to_bits() as i64 + k) as u64))
    }

    /// Arguments of every class for the unary function `id`: its branch
    /// thresholds, the specials, random bits and its domain.
    fn unary_cases(id: usize, rng: &mut Rng) -> Vec<f64> {
        let thresholds: &[i32] = match id {
            0..=2 => &[
                0x3e30_0000,
                0x3e40_0000,
                0x3fd3_3333,
                0x3fe5_9428,
                0x3fe9_0000,
                0x3fe9_21fb,
                0x3ff9_21fb,
                0x4002_d97c,
                0x4139_21fb,
                0x7fef_ffff,
                0x7ff0_0000,
            ],
            3 | 4 => &[
                0x3c60_0000,
                0x3e40_0000,
                0x3fe0_0000,
                0x3fef_3333,
                0x3fef_ffff,
                0x3ff0_0000,
                0x7ff0_0000,
            ],
            5 => &[
                0x3e20_0000,
                0x3fdc_0000,
                0x3fe6_0000,
                0x3ff3_0000,
                0x4003_8000,
                0x4410_0000,
                0x7ff0_0000,
            ],
            6 => &[
                0x3e30_0000,
                0x3fd6_2e42,
                0x3ff0_a2b2,
                0x4086_2e42,
                0x4086_2e43,
                0x4087_4910,
                0x7ff0_0000,
            ],
            _ => &[
                0x0000_0001,
                0x000f_ffff,
                0x0010_0000,
                0x3fe6_147a,
                0x3fe6_b851,
                0x3ff0_0000,
                0x3ff6_147a,
                0x3ff6_b851,
                0x7fef_ffff,
                0x7ff0_0000,
            ],
        };
        let mut cases = around(thresholds, rng);
        cases.extend([
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            -f64::NAN,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            f64::MAX,
            f64::MIN,
            1.0,
            -1.0,
        ]);
        match id {
            0..=2 => {
                // multiples of pi/2, near and far, where the reduction cancels
                for k in (1..200_i64).chain([1 << 19, (1 << 19) + 1, 1 << 20, 1 << 30, 1 << 52]) {
                    for x in ulps_around(k as f64 * f64::from_bits(0x3ff9_21fb_5444_2d18), 3) {
                        cases.extend([x, -x]);
                    }
                }
            }
            6 => {
                // the overflow and underflow limits and the subnormal range
                for x in [
                    O_THRESHOLD,
                    U_THRESHOLD,
                    -708.396_418_532_264_1,
                    -745.133_219_101_941_1,
                ] {
                    cases.extend(ulps_around(x, 4));
                }
                for _ in 0..4096 {
                    cases.push(-708.0 - 37.5 * unit(rng.next()));
                }
            }
            7 | 8 => {
                // powers of two and their neighbours, where f is tiny
                for e in -1074..1024 {
                    cases.extend(ulps_around(2f64.powi(e), 2));
                }
                // near 1, where fdlibm's form for |f| < 2^-20 rounds apart
                // from the general one
                for bits in [
                    0x3fef_fffe_0d67_cdd6_u64,
                    0x3fef_fffe_7d3d_cd9c,
                    0x3ff0_0000_d1cd_4494,
                    0x3ff0_0000_ce05_b594,
                    0x3ff0_0000_fb60_d25a,
                ] {
                    cases.push(f64::from_bits(bits));
                }
                // |f| < 2^-20 off a power of two, which fdlibm takes apart
                for _ in 0..1 << 14 {
                    let r = rng.next();
                    let f = (unit(rng.next()) - 0.5) * 2f64.powi(-19 - (r % 34) as i32);
                    cases.push(2f64.powi((r >> 8) as i32 % 1000 - 500) * (1.0 + f));
                }
            }
            _ => {}
        }
        let (emin, emax, lo, hi) = match id {
            0..=2 => (-40, 40, -8.0, 8.0),
            3 | 4 => (-40, 1, -1.0, 1.0),
            5 => (-40, 80, -4.0, 4.0),
            6 => (-40, 11, -750.0, 750.0),
            _ => (-1022, 1023, 0.0, 2.0),
        };
        for _ in 0..1 << 15 {
            cases.push(unary_arg(rng, emin, emax, lo, hi));
            cases.push(f64::from_bits(rng.next()));
        }
        cases
    }

    #[test]
    fn vmath_unary_functions_match_scalar_on_every_class() {
        let mut rng = Rng(0x7ec7_0000);
        for id in 0..9 {
            let args: Vec<(f64, f64)> = unary_cases(id, &mut rng)
                .into_iter()
                .map(|x| (x, 0.0))
                .collect();
            assert!(assert_vector_matches_scalar(id, &args) > 65_536);
        }
    }

    #[test]
    fn vmath_atan2_matches_scalar_on_every_class() {
        let mut rng = Rng(0x7ec7_0009);
        let specials = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            0.5,
            -2.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            f64::MAX,
        ];
        let mut args = Vec::new();
        for &y in &specials {
            for &x in &specials {
                args.push((y, x));
            }
        }
        // |y/x| around 2^60 and 2^-60, where atan2 stops dividing
        for k in [-62, -61, -60, -59, 59, 60, 61, 62] {
            let ratio = 2f64.powi(k);
            for x in [1.5, -1.5, 3.0e10, -3.0e-10] {
                for y in ulps_around(ratio * x, 2) {
                    args.extend([(y, x), (-y, x)]);
                }
            }
        }
        for _ in 0..1 << 16 {
            let y = atan2_arg(&mut rng);
            args.push((y, atan2_arg(&mut rng)));
            args.push((f64::from_bits(rng.next()), f64::from_bits(rng.next())));
        }
        assert_vector_matches_scalar(9, &args);
    }

    #[test]
    fn vmath_pow_matches_scalar_on_every_class() {
        let mut rng = Rng(0x7ec7_000a);
        let bases = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            2.0,
            -2.0,
            0.5,
            -0.5,
            10.0,
            -3.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            -f64::from_bits(3),
            f64::MAX,
            1.0 + f64::EPSILON,
            1.0 - f64::EPSILON / 2.0,
        ];
        let exponents = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            2.0,
            -2.0,
            0.5,
            -0.5,
            3.0,
            -3.0,
            1.5,
            53.0,
            2f64.powi(31),
            2f64.powi(31) + 1.0,
            2f64.powi(53),
            2f64.powi(64) + 2048.0,
            -2f64.powi(64) - 2048.0,
            1_023.999_999,
            -1074.5,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ];
        let mut args = Vec::new();
        for &x in &bases {
            for &y in &exponents {
                args.push((x, y));
            }
        }
        // results around the overflow, underflow and subnormal limits
        for _ in 0..8192 {
            let x = 1.0 + 3.0 * unit(rng.next());
            let limit = [1024.0, -1022.0, -1074.0, -1075.0][(rng.next() % 4) as usize];
            let y = limit / x.log2();
            args.extend(ulps_around(y, 2).map(|y| (x, y)));
        }
        for _ in 0..1 << 16 {
            let x = pow_base(&mut rng);
            args.push((x, pow_exponent(&mut rng)));
            args.push((f64::from_bits(rng.next()), f64::from_bits(rng.next())));
        }
        assert_vector_matches_scalar(10, &args);
        // A constant exponent takes the whole-vector shortcuts.
        let mut xs: Vec<f64> = bases.to_vec();
        for _ in 0..4096 {
            xs.push(pow_base(&mut rng));
        }
        for y in [2.0, 1.0, -1.0, 0.5, 0.0, 3.0, -0.5] {
            let args: Vec<(f64, f64)> = xs.iter().map(|&x| (x, y)).collect();
            assert_vector_matches_scalar(10, &args);
        }
    }

    #[test]
    fn vmath_reduction_table_is_the_products_of_pio2_1() {
        // rem_pio2 tests "x is near n*pi/2" on the high word of n*PIO2_1
        // instead of fdlibm's table of the high words of n*pi/2.
        for n in 1..=32 {
            assert_eq!(hi(n as f64 * PIO2_1), at(&NPIO2_HW, n - 1), "n = {n}");
        }
    }
}
