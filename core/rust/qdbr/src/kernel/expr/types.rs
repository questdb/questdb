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

use std::fmt::{Display, Formatter};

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
    pub const IPV4: Self = Self(tag::IPV4 as i32);
    pub const NULL: Self = Self(tag::NULL as i32);
    pub const UNDEFINED: Self = Self(tag::UNDEFINED as i32);

    pub const fn of(code: i32) -> Self {
        Self(code)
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

    /// Whether a value of this type is one of the primitives BOOLEAN to
    /// DOUBLE, as `BatchPrimitiveCast.isPrimitive` reads it.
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
            tag::DECIMAL8..=tag::DECIMAL256 => "DECIMAL",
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

/// The bytes of the NULL value of a fixed-width type, little-endian, in the
/// first `fixed_width` bytes, as Java's `FixedBits.nullOf` and the writers of
/// the wide types store it; `None` for a type with no fixed width.
pub fn null_bytes(ty: SqlType) -> Option<[u8; 32]> {
    let mut out = [0u8; 32];
    let long_min = i64::MIN.to_le_bytes();
    match ty.tag() {
        tag::BOOLEAN | tag::BYTE | tag::SHORT | tag::CHAR | tag::IPV4 => {}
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
        _ => return None,
    }
    Some(out)
}
