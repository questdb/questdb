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

//! QuestDB's SQL types as the expression engine sees them: the type codes of
//! Java's `ColumnType`, their storage widths and their NULL values.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::MAX_WIDTH;
use crate::kernel::expr::view::View;
use std::fmt::{Display, Formatter};
use std::mem::size_of;

/// The tags of Java's `ColumnType`, the low byte of a type code.
pub mod tag {
    pub const UNDEFINED: u8 = 0;
    pub const BOOLEAN: u8 = 1;
    pub const BYTE: u8 = 2;
    pub const SHORT: u8 = 3;
    pub const CHAR: u8 = 4;
    pub const INT: u8 = 5;
    pub const LONG: u8 = 6;
    pub const DATE: u8 = 7;
    pub const TIMESTAMP: u8 = 8;
    pub const FLOAT: u8 = 9;
    pub const DOUBLE: u8 = 10;
    pub const STRING: u8 = 11;
    pub const SYMBOL: u8 = 12;
    pub const LONG256: u8 = 13;
    pub const GEOBYTE: u8 = 14;
    pub const GEOSHORT: u8 = 15;
    pub const GEOINT: u8 = 16;
    pub const GEOLONG: u8 = 17;
    pub const BINARY: u8 = 18;
    pub const UUID: u8 = 19;
    pub const RECORD: u8 = 22;
    pub const LONG128: u8 = 24;
    pub const IPV4: u8 = 25;
    pub const VARCHAR: u8 = 26;
    pub const ARRAY: u8 = 27;
    pub const DECIMAL8: u8 = 28;
    pub const DECIMAL16: u8 = 29;
    pub const DECIMAL32: u8 = 30;
    pub const DECIMAL64: u8 = 31;
    pub const DECIMAL128: u8 = 32;
    pub const DECIMAL256: u8 = 33;
    pub const REGCLASS: u8 = 35;
    pub const REGPROCEDURE: u8 = 36;
    pub const ARRAY_STRING: u8 = 37;
    pub const INTERVAL: u8 = 39;
    pub const VARCHAR_SLICE: u8 = 40;
    pub const NULL: u8 = 41;
}

/// The bit of a TIMESTAMP type code that marks nanosecond precision, as
/// `ColumnType.TIMESTAMP_NANO` sets it.
const TIMESTAMP_NANO_BIT: i32 = 1 << 18;

/// Where the type code of an array holds the tag of its elements, and its
/// dimensions less one.
const ARRAY_ELEMENT_AT: u32 = 8;
const ARRAY_ELEMENT_MASK: i32 = 0x3F;
const ARRAY_DIMS_AT: u32 = 14;
const ARRAY_DIMS_MASK: i32 = 31;
/// The bit of an array's type code that marks dimensions the type does not
/// know, `ColumnType.TYPE_FLAG_ARRAY_WEAK_DIMS`.
const ARRAY_WEAK_DIMS_BIT: i32 = 1 << 19;

/// A SQL type: the code of Java's `ColumnType`, which carries the tag in its
/// low byte and the parameters of the type (timestamp precision, geohash
/// bits, decimal precision and scale, array element and dimensions) above it.
#[derive(Copy, Clone, PartialEq, Eq, Debug, Hash)]
pub struct SqlType(i32);

impl SqlType {
    pub const BOOLEAN: Self = Self(tag::BOOLEAN as i32);
    pub const BYTE: Self = Self(tag::BYTE as i32);
    pub const SHORT: Self = Self(tag::SHORT as i32);
    pub const CHAR: Self = Self(tag::CHAR as i32);
    pub const INT: Self = Self(tag::INT as i32);
    pub const LONG: Self = Self(tag::LONG as i32);
    pub const DATE: Self = Self(tag::DATE as i32);
    pub const TIMESTAMP_MICRO: Self = Self(tag::TIMESTAMP as i32);
    pub const TIMESTAMP_NANO: Self = Self(tag::TIMESTAMP as i32 | TIMESTAMP_NANO_BIT);
    pub const FLOAT: Self = Self(tag::FLOAT as i32);
    pub const DOUBLE: Self = Self(tag::DOUBLE as i32);
    pub const STRING: Self = Self(tag::STRING as i32);
    pub const LONG256: Self = Self(tag::LONG256 as i32);
    pub const SYMBOL: Self = Self(tag::SYMBOL as i32);
    pub const BINARY: Self = Self(tag::BINARY as i32);
    pub const UUID: Self = Self(tag::UUID as i32);
    pub const LONG128: Self = Self(tag::LONG128 as i32);
    pub const IPV4: Self = Self(tag::IPV4 as i32);
    pub const VARCHAR: Self = Self(tag::VARCHAR as i32);
    /// An array of whatever elements and dimensions: the code of a column's
    /// type carries both.
    pub const ARRAY: Self = Self(tag::ARRAY as i32);
    pub const NULL: Self = Self(tag::NULL as i32);
    pub const UNDEFINED: Self = Self(tag::UNDEFINED as i32);

    pub const fn of(code: i32) -> Self {
        Self(code)
    }

    /// `ColumnType.getDecimalType(precision, scale)`: the decimal of
    /// `precision` digits, `scale` of them after the point, in the narrowest
    /// storage that holds the precision.
    pub const fn decimal(precision: u32, scale: u32) -> Self {
        let tag = match precision {
            0..=2 => tag::DECIMAL8,
            3..=4 => tag::DECIMAL16,
            5..=9 => tag::DECIMAL32,
            10..=18 => tag::DECIMAL64,
            19..=38 => tag::DECIMAL128,
            _ => tag::DECIMAL256,
        };
        Self::decimal_in(tag, precision, scale)
    }

    /// `ColumnType.getDecimalType(tag, precision, scale)`: the decimal of
    /// `precision` digits in the storage of `tag`, which holds them.
    pub const fn decimal_in(tag: u8, precision: u32, scale: u32) -> Self {
        Self(((scale & 0xFF) << 18 | (precision & 0xFF) << 8 | tag as u32) as i32)
    }

    /// Whether a value of this type is, bit for bit, the same value of `other`:
    /// the types are equal, or decimals of one storage and one scale, of which
    /// `other` has at least the digits.
    pub const fn is_stored_as(self, other: Self) -> bool {
        self.has_bits_of(other) && self.decimal_precision() <= other.decimal_precision()
    }

    /// Whether a value both types have is the same bits in both: the types are
    /// equal, or decimals of one storage and one scale.
    pub const fn has_bits_of(self, other: Self) -> bool {
        self.0 == other.0
            || self.is_decimal()
                && self.tag() == other.tag()
                && self.decimal_scale() == other.decimal_scale()
    }

    /// `ColumnType.getGeoHashTypeWithBits(bits)`: the geohash of `bits` bits, 1
    /// to 60, in the narrowest storage that leaves its sign bit free.
    pub const fn geohash(bits: u32) -> Self {
        let tag = match bits {
            0..=7 => tag::GEOBYTE,
            8..=15 => tag::GEOSHORT,
            16..=31 => tag::GEOINT,
            _ => tag::GEOLONG,
        };
        Self((bits << 8 | tag as u32) as i32)
    }

    /// `ColumnType.getGeoHashBits`: the bits of a geohash, or `None` for
    /// another type and for a geohash without a precision.
    pub const fn geohash_bits(self) -> Option<u32> {
        let bits = (self.0 as u32 >> 8) & 0xFF;
        let is_geohash = matches!(
            self.tag(),
            tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG
        );
        if is_geohash && bits != 0 {
            Some(bits)
        } else {
            None
        }
    }

    /// Whether the type is a decimal of a known width, whose code carries its
    /// precision and its scale.
    pub const fn is_decimal(self) -> bool {
        let tag = self.tag();
        tag >= tag::DECIMAL8 && tag <= tag::DECIMAL256
    }

    /// `ColumnType.getDecimalPrecision`: the digits of a decimal.
    pub const fn decimal_precision(self) -> u32 {
        (self.0 as u32 >> 8) & 0xFF
    }

    /// `ColumnType.getDecimalScale`: the digits of a decimal after its point.
    pub const fn decimal_scale(self) -> u32 {
        (self.0 as u32 >> 18) & 0xFF
    }

    pub const fn code(self) -> i32 {
        self.0
    }

    pub const fn tag(self) -> u8 {
        (self.0 & 0xFF) as u8
    }

    /// Whether the type holds text: STRING, VARCHAR, a slice of VARCHAR or
    /// SYMBOL.
    pub const fn is_text(self) -> bool {
        matches!(
            self.tag(),
            tag::STRING | tag::VARCHAR | tag::VARCHAR_SLICE | tag::SYMBOL
        )
    }

    /// `ColumnType.getTimestampType`: the timestamp type a value of this type
    /// compares as, or UNDEFINED for a number.
    pub const fn timestamp_type(self) -> Self {
        match self.tag() {
            tag::TIMESTAMP => self,
            tag::STRING | tag::VARCHAR | tag::VARCHAR_SLICE | tag::SYMBOL => Self::TIMESTAMP_NANO,
            tag::DATE => Self::TIMESTAMP_MICRO,
            _ => Self::UNDEFINED,
        }
    }

    /// `ColumnType.getHigherPrecisionTimestampType`: the more precise of two
    /// timestamp types, the left one on a tie.
    pub const fn higher_precision(self, other: Self) -> Self {
        if self.timestamp_priority() >= other.timestamp_priority() {
            self
        } else {
            other
        }
    }

    const fn timestamp_priority(self) -> u8 {
        if self.0 == Self::TIMESTAMP_MICRO.0 {
            1
        } else if self.0 == Self::TIMESTAMP_NANO.0 {
            2
        } else {
            0
        }
    }

    pub const fn is_timestamp(self) -> bool {
        self.tag() == tag::TIMESTAMP
    }

    /// Whether this is the nanosecond timestamp, as
    /// `ColumnType.isTimestampNano` compares the whole code.
    pub const fn is_timestamp_nano(self) -> bool {
        self.0 == Self::TIMESTAMP_NANO.0
    }

    /// Whether this is the microsecond timestamp, as
    /// `ColumnType.isTimestampMicro` compares the whole code.
    pub const fn is_timestamp_micro(self) -> bool {
        self.0 == Self::TIMESTAMP_MICRO.0
    }

    /// The width in bytes of a value of this type in a fixed-width column,
    /// or `None` for a type stored in a variable-size layout or with no
    /// values at all.
    pub const fn fixed_width(self) -> Option<usize> {
        match self.tag() {
            tag::BOOLEAN | tag::BYTE | tag::GEOBYTE | tag::DECIMAL8 => Some(1),
            tag::SHORT | tag::CHAR | tag::GEOSHORT | tag::DECIMAL16 => Some(2),
            tag::INT
            | tag::FLOAT
            | tag::SYMBOL
            | tag::GEOINT
            | tag::IPV4
            | tag::DECIMAL32
            | tag::RECORD => Some(4),
            tag::LONG
            | tag::DATE
            | tag::TIMESTAMP
            | tag::DOUBLE
            | tag::GEOLONG
            | tag::DECIMAL64 => Some(8),
            tag::UUID | tag::LONG128 | tag::INTERVAL | tag::DECIMAL128 => Some(16),
            tag::LONG256 | tag::DECIMAL256 => Some(32),
            // the type of a bare NULL, which holds no value: a conversion
            // to the type its reader needs never reads the one byte
            tag::NULL => Some(1),
            _ => None,
        }
    }

    /// Whether the values of the type vary in size, so that a vector holds
    /// a [`View`] of each.
    pub const fn is_variable(self) -> bool {
        matches!(
            self.tag(),
            tag::STRING | tag::VARCHAR | tag::BINARY | tag::ARRAY
        )
    }

    /// The width in bytes of a value of this type in a vector: of the value
    /// itself, or of its [`View`]; `None` for a type with no values.
    pub const fn vector_width(self) -> Option<usize> {
        if self.is_variable() {
            Some(size_of::<View>())
        } else {
            self.fixed_width()
        }
    }

    /// `ColumnType.encodeArrayType(DOUBLE, dims)`: the array of DOUBLE
    /// elements in `dims` dimensions, 1 to 32.
    pub const fn double_array(dims: usize) -> Self {
        Self((tag::DOUBLE as i32) << ARRAY_ELEMENT_AT | tag::ARRAY as i32).with_array_dims(dims)
    }

    /// The array of the same elements in `dims` dimensions, 1 to 32.
    pub const fn with_array_dims(self, dims: usize) -> Self {
        let element = self.0 & (ARRAY_ELEMENT_MASK << ARRAY_ELEMENT_AT);
        let dims = (dims as i32 - 1) & ARRAY_DIMS_MASK;
        Self(dims << ARRAY_DIMS_AT | element | tag::ARRAY as i32)
    }

    /// `ColumnType.decodeArrayElementType`: the tag of an array's elements,
    /// UNDEFINED for the literal `ARRAY[]`.
    pub const fn array_element(self) -> u8 {
        (self.0 >> ARRAY_ELEMENT_AT & ARRAY_ELEMENT_MASK) as u8
    }

    /// `ColumnType.decodeArrayDimensionality`: the dimensions of an array.
    pub const fn array_dims(self) -> usize {
        (self.0 >> ARRAY_DIMS_AT & ARRAY_DIMS_MASK) as usize + 1
    }

    /// `ColumnType.isArrayWithWeakDims`: whether each value has dimensions of
    /// its own, as those of an array bind variable, which the value's type
    /// code tells.
    pub const fn has_weak_dims(self) -> bool {
        self.tag() == tag::ARRAY && self.0 & ARRAY_WEAK_DIMS_BIT != 0
    }

    /// Whether a value of this type is one of the primitives BOOLEAN to
    /// DOUBLE.
    pub const fn is_primitive(self) -> bool {
        let tag = self.tag();
        tag >= tag::BOOLEAN && tag <= tag::DOUBLE
    }
}

impl Display for SqlType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let name = match self.tag() {
            tag::UNDEFINED => "UNDEFINED",
            tag::BOOLEAN => "BOOLEAN",
            tag::BYTE => "BYTE",
            tag::SHORT => "SHORT",
            tag::CHAR => "CHAR",
            tag::INT => "INT",
            tag::LONG => "LONG",
            tag::DATE => "DATE",
            tag::TIMESTAMP if self.is_timestamp_nano() => "TIMESTAMP_NS",
            tag::TIMESTAMP => "TIMESTAMP",
            tag::FLOAT => "FLOAT",
            tag::DOUBLE => "DOUBLE",
            tag::STRING => "STRING",
            tag::SYMBOL => "SYMBOL",
            tag::LONG256 => "LONG256",
            tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => "GEOHASH",
            tag::BINARY => "BINARY",
            tag::UUID => "UUID",
            tag::RECORD => "RECORD",
            tag::LONG128 => "LONG128",
            tag::IPV4 => "IPv4",
            tag::VARCHAR => "VARCHAR",
            tag::ARRAY => "ARRAY",
            tag::DECIMAL8..=tag::DECIMAL256 => {
                let bits = 8 << (self.tag() - tag::DECIMAL8);
                let (precision, scale) = (self.decimal_precision(), self.decimal_scale());
                return write!(f, "DECIMAL{bits}({precision},{scale})");
            }
            tag::INTERVAL => "INTERVAL",
            tag::NULL => "NULL",
            _ => return write!(f, "type({})", self.0),
        };
        write!(f, "{name}")
    }
}

/// The NULL values of the fixed-width primitives, as Java's `Numbers`
/// defines them. BOOLEAN, BYTE, SHORT and CHAR have none.
pub mod nulls {
    pub const INT: i32 = i32::MIN;
    pub const LONG: i64 = i64::MIN;
    pub const IPV4: i32 = 0;
    /// The bits of `Float.NaN`.
    pub const FLOAT_BITS: u32 = 0x7fc0_0000;
    /// The bits of `Double.NaN`.
    pub const DOUBLE_BITS: u64 = 0x7ff8_0000_0000_0000;
}

/// The bytes of the NULL value of a type in a vector, little-endian, in the
/// first `vector_width` bytes: as Java's `FixedBits.nullOf` and the writers of
/// the wide types store it, or the NULL view of a type whose values vary in
/// size; the one byte of the type of a bare NULL, whose every value is NULL;
/// `None` for a type with no values.
pub fn null_bytes(ty: SqlType) -> Option<[u8; MAX_WIDTH]> {
    let mut out = [0u8; MAX_WIDTH];
    let long_min = i64::MIN.to_le_bytes();
    match ty.tag() {
        tag::BOOLEAN | tag::BYTE | tag::SHORT | tag::CHAR | tag::IPV4 | tag::NULL => {}
        tag::INT | tag::SYMBOL => out[..4].copy_from_slice(&nulls::INT.to_le_bytes()),
        tag::RECORD => out[..4].copy_from_slice(&(-1i32).to_le_bytes()),
        tag::LONG | tag::DATE | tag::TIMESTAMP => out[..8].copy_from_slice(&long_min),
        tag::FLOAT => out[..4].copy_from_slice(&nulls::FLOAT_BITS.to_le_bytes()),
        tag::DOUBLE => out[..8].copy_from_slice(&nulls::DOUBLE_BITS.to_le_bytes()),
        // GeoHashes.NULL is -1 at every width
        tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => {
            let width = ty.fixed_width()?;
            out[..width].fill(0xFF);
        }
        tag::DECIMAL8 => out[0] = i8::MIN as u8,
        tag::DECIMAL16 => out[..2].copy_from_slice(&i16::MIN.to_le_bytes()),
        tag::DECIMAL32 => out[..4].copy_from_slice(&i32::MIN.to_le_bytes()),
        tag::DECIMAL64 => out[..8].copy_from_slice(&long_min),
        // [high, low] and [hh, hl, lh, ll]: the high word is MIN, the rest 0
        tag::DECIMAL128 | tag::DECIMAL256 => out[..8].copy_from_slice(&long_min),
        // [lo, hi], both LONG_NULL
        tag::UUID | tag::LONG128 | tag::INTERVAL => {
            out[..8].copy_from_slice(&long_min);
            out[8..16].copy_from_slice(&long_min);
        }
        tag::LONG256 => {
            for word in out.as_chunks_mut::<8>().0 {
                word.copy_from_slice(&long_min);
            }
        }
        _ if ty.is_variable() => out = View::NULL.to_value_bytes(),
        _ => return None,
    }
    Some(out)
}

/// As [`null_bytes`], for a type that has values.
pub fn null_of(ty: SqlType) -> KernelResult<[u8; MAX_WIDTH]> {
    null_bytes(ty).ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))
}
