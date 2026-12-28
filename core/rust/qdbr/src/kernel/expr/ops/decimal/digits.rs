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

//! The digits of the decimals a program computes, and the type it computes
//! each in.
//!
//! The type SQL gives a result can have many more digits than any value of it:
//! that of a product has the 76 a decimal has at most, whatever the factors
//! hold. So a program gives every result the digits its operands tell, in the
//! narrowest storage that holds them: 64 bits, the lane of a vector, up to 18
//! digits, 128 bits up to 38, and 256 above. The product of two DECIMAL(15, 2)
//! then takes 128 bits rather than 256, and that of two DECIMAL(9, 2) a lane.
//!
//! The precision of the type of an instruction is thus the digits of its
//! values, from which the next instruction tells its own. It is a fact about
//! every value, not about those of a batch: an operation that can lack the
//! room for a result, or round one, keeps the type SQL gives it, and fails on
//! the rows it always failed on. A root converts to the type its reader asks
//! for, and the errors of a conversion name the type SQL gives its operand,
//! see [`Instr::declared`](crate::kernel::expr::program::Instr::declared).

use crate::kernel::error::KernelResult;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::types::{tag, SqlType};

use super::arith::{product_digits, sum_digits};
use super::operand::{digits_of, Stored, DIGITS_128, DIGITS_64};
use super::round::removes_decimals;
use super::wide::{pow10, I256, MAX_DIGITS};

/// Whether `raw` reads its argument `index` as a decimal at the scale of its
/// result or of its other arguments.
fn reads_decimal(raw: &RawInstr, index: usize) -> bool {
    match raw.name {
        "ADD_DECIMAL" | "SUB_DECIMAL" | "MUL_DECIMAL" | "DIV_DECIMAL" | "REM_DECIMAL"
        | "EQ_DECIMAL" | "LT_DECIMAL" | "BETWEEN_DECIMAL" => true,
        _ => is_choice(raw, index),
    }
}

/// Whether `raw` returns one of several decimals, of which argument `index` is
/// one.
fn is_choice(raw: &RawInstr, index: usize) -> bool {
    raw.ty.is_decimal()
        && match raw.name {
            "COALESCE" | "GREATEST" | "LEAST" => true,
            "CASE" => index % 2 == 1 || index + 1 == raw.args.len(),
            "CHOOSE" => index > 0,
            _ => false,
        }
}

/// The decimal type of the value of argument `index` of `raw`, an INT or a LONG
/// constant that `raw` reads as a decimal: `price * (CASE ... ELSE 0 END)`
/// computes with the one digit of the 0 rather than with the ten of an INT.
/// `None` for any other argument. An INT is, bit for bit, the decimal of its
/// width with no digits after the point.
pub fn constant_type(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<Option<SqlType>> {
    let arg = cx.arg(raw, index)?;
    let tag = match arg.ty.tag() {
        tag::INT => tag::DECIMAL32,
        tag::LONG => tag::DECIMAL64,
        _ => return Ok(None),
    };
    let Some(value) = cx.constant(raw, index)? else {
        return Ok(None);
    };
    if !reads_decimal(raw, index) {
        return Ok(None);
    }
    let ty = SqlType::decimal_in(tag, DIGITS_64, 0);
    Ok(constant_digits(ty, &value)
        .filter(|&digits| digits <= DIGITS_64)
        .map(|digits| SqlType::decimal_in(tag, digits.max(1), 0)))
}

/// The digits of the constant `value` of the decimal type `ty`; NULL has none.
fn constant_digits(ty: SqlType, value: &[u8]) -> Option<u32> {
    let bytes = value.get(..ty.fixed_width()?)?;
    let word = |bytes: &[u8]| {
        bytes
            .iter()
            .rev()
            .fold(0u64, |word, &byte| word << 8 | byte as u64)
    };
    let value: I256 = match bytes.as_chunks::<8>().0 {
        [a, b, c, d] => [a, b, c, d].map(|bytes| word(bytes)).to(),
        [a, b] => [a, b].map(|bytes| word(bytes)).to(),
        _ => {
            let unused = u64::BITS - 8 * bytes.len() as u32;
            let value = (word(bytes) << unused) as i64 >> unused;
            if value == i64::MIN >> unused {
                I256::NULL
            } else {
                I256::of(value as i128)
            }
        }
    };
    if value.is_null() {
        return Some(0);
    }
    (0..=MAX_DIGITS).find(|&digits| value.magnitude() < pow10(digits))
}

/// The digits of argument `index` of `raw` at `scale`, or `None` where the
/// argument has a larger scale, or is no decimal and no integer.
fn digits_at(raw: &RawInstr, cx: &Context, index: usize, scale: u32) -> KernelResult<Option<u32>> {
    let ty = cx.arg_type(raw, index)?;
    if ty.tag() == tag::NULL {
        return Ok(Some(0));
    }
    Ok(digits_of(ty)
        .filter(|&(_, own)| own <= scale)
        .map(|(digits, own)| digits + scale - own))
}

/// The type of the values of `raw`, a call whose result has the type `raw.ty` in
/// SQL: the narrowest that holds the digits of every value, where no value
/// rounds or fails; else `raw.ty`.
pub fn computed_type(raw: &RawInstr, cx: &Context) -> KernelResult<SqlType> {
    let ty = raw.ty;
    if !ty.is_decimal() {
        return Ok(ty);
    }
    let scale = ty.decimal_scale();
    let count = raw.args.len();
    let mut is_arithmetic = false;
    let digits = match (raw.name, count) {
        // the value of an argument, as it is
        ("REF" | "LET", 1 | 2) => {
            let value = cx.arg(raw, count - 1)?;
            return Ok(if value.declared == ty { value.ty } else { ty });
        }
        ("CONSTANT", 0) => {
            let offset = raw.imms.first().copied().unwrap_or(-1);
            let digits = usize::try_from(offset)
                .ok()
                .and_then(|offset| constant_digits(ty, cx.pool().get(offset..)?));
            // the pool has it in the storage of its type
            return Ok(digits.map_or(ty, |digits| {
                SqlType::decimal_in(ty.tag(), digits.max(scale).max(1), scale)
            }));
        }
        ("ADD_DECIMAL" | "SUB_DECIMAL" | "MUL_DECIMAL", 2) => {
            is_arithmetic = true;
            let operands = (
                digits_of(cx.arg_type(raw, 0)?),
                digits_of(cx.arg_type(raw, 1)?),
            );
            match operands {
                (Some(a), Some(b)) if raw.name == "MUL_DECIMAL" => product_digits(a, b),
                (Some(a), Some(b)) => Some(sum_digits(a, b)),
                _ => None,
            }
        }
        ("ABS_DECIMAL" | "NEG_DECIMAL", 1) => {
            is_arithmetic = true;
            digits_at(raw, cx, 0, scale)?
        }
        ("CAST" | "READ" | "NULLIF", _) if count > 0 => digits_at(raw, cx, 0, scale)?,
        (
            "CEIL_DECIMAL"
            | "FLOOR_DECIMAL"
            | "ROUND_DECIMAL"
            | "ROUND_DOWN_DECIMAL"
            | "ROUND_HALF_EVEN_DECIMAL"
            | "ROUND_UP_DECIMAL",
            1 | 2,
        ) if removes_decimals(raw, cx)? => {
            // the last digit kept can carry one more
            let carry = (raw.name != "ROUND_DOWN_DECIMAL") as u32;
            digits_of(cx.arg_type(raw, 0)?).and_then(|(digits, own)| {
                Some(digits.checked_sub(own.checked_sub(scale)?)? + carry)
            })
        }
        _ => {
            let mut most = None;
            for index in (0..count).filter(|&index| is_choice(raw, index)) {
                let Some(digits) = digits_at(raw, cx, index, scale)? else {
                    return Ok(ty);
                };
                most = most.max(Some(digits));
            }
            most
        }
    };
    let Some(digits) = digits.filter(|&digits| digits <= ty.decimal_precision()) else {
        return Ok(ty);
    };
    let tag = if digits <= DIGITS_64 {
        tag::DECIMAL64
    } else if digits <= DIGITS_128 {
        tag::DECIMAL128
    } else {
        tag::DECIMAL256
    };
    // a choice between columns of 32 bits keeps their storage
    let tag = if is_arithmetic {
        tag
    } else {
        tag.min(ty.tag())
    };
    Ok(SqlType::decimal_in(tag, digits.max(scale).max(1), scale))
}
