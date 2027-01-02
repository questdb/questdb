/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! Reads of blocks that the tests write themselves, after the table of the module.

use super::*;
use crate::kernel::simd::Isa;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{Rng, RngExt, SeedableRng};

const DIRECTIONS: [Direction; 2] = [Direction::OldestFirst, Direction::NewestFirst];

/// A block, and the bytes of each of its values.
struct Written {
    kind: Kind,
    block: Vec<u8>,
    values: Vec<Vec<u8>>,
}

/// Differences to a base, a bit at a time.
fn pack(values: &[u64], bits: usize) -> Vec<u8> {
    let mut packed = vec![0; (values.len() * bits).div_ceil(8)];
    for (at, value) in values.iter().enumerate() {
        for bit in (0..bits).filter(|bit| value >> bit & 1 != 0) {
            let bit = at * bits + bit;
            packed[bit / 8] |= 1 << (bit % 8);
        }
    }
    packed
}

fn differences(count: usize, bits: usize, rng: &mut StdRng) -> Vec<u64> {
    let any = |_| {
        if bits == 0 {
            0
        } else {
            rng.random::<u64>() >> (64 - bits)
        }
    };
    (0..count).map(any).collect()
}

/// The places of a few of `count` values, in their order.
fn places(count: usize, rng: &mut StdRng) -> Vec<usize> {
    let share = [0.0, 0.01, 0.3, 1.0][rng.random_range(0..4)];
    (0..count).filter(|_| rng.random_bool(share)).collect()
}

fn write(kind: Kind, count: usize, rng: &mut StdRng) -> Written {
    let mut block = (count as u32).to_le_bytes().to_vec();
    let values: Vec<Vec<u8>> = match kind {
        Kind::Double if rng.random_bool(0.2) => {
            block = (count as u32 | RAW).to_le_bytes().to_vec();
            (0..count)
                .map(|_| rng.random::<[u8; 8]>().to_vec())
                .collect()
        }
        Kind::Float if rng.random_bool(0.2) => {
            block = (count as u32 | RAW).to_le_bytes().to_vec();
            (0..count)
                .map(|_| rng.random::<[u8; 4]>().to_vec())
                .collect()
        }
        Kind::Double => {
            let (exponent, factor) = (rng.random_range(0..=18), rng.random_range(0..=18));
            let bits = rng.random_range(0..=50);
            let base = rng.random_range(-(1i64 << 50)..=0);
            let packed = differences(count, bits, rng);
            let number = |bits: &u64| (base + *bits as i64) as f64 * 10f64.powi(factor);
            let inverse: f64 = format!("1e-{exponent}").parse().unwrap();
            let mut values: Vec<_> = packed.iter().map(|bits| number(bits) * inverse).collect();
            let exceptions = places(count, rng);
            block.extend([exponent as u8, factor as u8, bits as u8]);
            block.extend((exceptions.len() as u32).to_le_bytes());
            block.extend(base.to_le_bytes());
            block.extend(pack(&packed, bits));
            for &at in &exceptions {
                values[at] = [f64::NAN, f64::INFINITY, -0.0, rng.random()][at % 4];
                block.extend((at as u32).to_le_bytes());
            }
            for &at in &exceptions {
                block.extend(values[at].to_le_bytes());
            }
            values
                .iter()
                .map(|value| value.to_le_bytes().to_vec())
                .collect()
        }
        Kind::Float => {
            let (exponent, factor) = (rng.random_range(0..=9), rng.random_range(0..=9));
            let bits = rng.random_range(0..=22);
            let base = rng.random_range(-(1i32 << 22)..=0);
            let packed = differences(count, bits, rng);
            let power: f32 = format!("1e{factor}").parse().unwrap();
            let inverse: f32 = format!("1e-{exponent}").parse().unwrap();
            let number = |bits: &u64| (base + *bits as i32) as f32 * power * inverse;
            let mut values: Vec<_> = packed.iter().map(number).collect();
            let exceptions = places(count, rng);
            block.extend([exponent as u8, factor as u8, bits as u8]);
            block.extend((exceptions.len() as u32).to_le_bytes());
            block.extend(base.to_le_bytes());
            block.extend(pack(&packed, bits));
            for &at in &exceptions {
                values[at] = [f32::NAN, f32::INFINITY, -0.0, rng.random()][at % 4];
                block.extend((at as u32).to_le_bytes());
            }
            for &at in &exceptions {
                block.extend(values[at].to_le_bytes());
            }
            values
                .iter()
                .map(|value| value.to_le_bytes().to_vec())
                .collect()
        }
        Kind::Plain(width) | Kind::Packed(width @ (16 | 32)) => {
            let any = |_| (0..width).map(|_| rng.random()).collect();
            (0..count).map(any).collect()
        }
        Kind::Packed(8) if rng.random() => {
            let bits = rng.random_range(0..=63);
            let packed = differences(count, bits, rng);
            let (base, first, step): (u64, u64, u64) = rng.random();
            block.push(bits as u8 | LINE);
            block.extend([base, first, step].map(u64::to_le_bytes).concat());
            block.extend(pack(&packed, bits));
            let line = |at: usize| first.wrapping_add(step.wrapping_mul(at as u64));
            let value = |(at, bits): (usize, &u64)| line(at).wrapping_add(base).wrapping_add(*bits);
            let values = packed.iter().enumerate().map(value);
            values.map(|value| value.to_le_bytes().to_vec()).collect()
        }
        Kind::Packed(width) => {
            let bits = rng.random_range(0..=8 * width);
            let packed = differences(count, bits, rng);
            let base = &rng.random::<[u8; 8]>()[..width];
            block.push(bits as u8);
            block.extend(base);
            block.extend(pack(&packed, bits));
            // a sum modulo the size of a value does not see how the base was extended
            let base = base
                .iter()
                .rev()
                .fold(0, |base, &byte| base << 8 | byte as u64);
            let value = |bits: &u64| base.wrapping_add(*bits).to_le_bytes()[..width].to_vec();
            packed.iter().map(value).collect()
        }
    };
    match kind {
        Kind::Plain(_) => block = values.concat(),
        Kind::Packed(16 | 32) => block.extend(values.concat()),
        _ if block[3] & 0x80 != 0 => block.extend(values.concat()),
        _ => {}
    }
    Written { kind, block, values }
}

const KINDS: [Kind; 11] = [
    Kind::Double,
    Kind::Float,
    Kind::Packed(1),
    Kind::Packed(2),
    Kind::Packed(4),
    Kind::Packed(8),
    Kind::Packed(16),
    Kind::Packed(32),
    Kind::Plain(1),
    Kind::Plain(8),
    Kind::Plain(32),
];

impl Written {
    fn read(
        &self,
        tier: Tier,
        block: &[u8],
        rows: Range<usize>,
        direction: Direction,
    ) -> KernelResult<Vec<Vec<u8>>> {
        let width = self.values.first().map_or(1, Vec::len);
        // values of 8 bytes at an address for them, with one behind the last that stays
        let mut output = vec![u64::MAX; (rows.len() * width).div_ceil(8) + 1];
        let count = rows.len();
        // SAFETY: there is room for the values.
        unsafe {
            read(
                tier,
                self.kind,
                block,
                rows,
                direction,
                output.as_mut_ptr().cast(),
            )
        }?;
        assert_eq!(output.last(), Some(&u64::MAX));
        let bytes: Vec<_> = output.iter().flat_map(|word| word.to_le_bytes()).collect();
        assert!(bytes[count * width..].iter().all(|&byte| byte == u8::MAX));
        Ok(bytes[..count * width]
            .chunks(width)
            .map(Vec::from)
            .collect())
    }
}

#[test]
fn a_read_has_the_values_of_its_rows() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let isas: Vec<_> = Isa::ALL.iter().filter(|isa| isa.is_supported()).collect();
    for round in 0..4_000 {
        let count = [1, 7, 255, 256, 257, 1_500][rng.random_range(0..6)];
        let written = write(KINDS[round % KINDS.len()], count, rng);
        // the file ends right behind the block, or later
        let mut block = written.block.clone();
        block.extend((0..[0, 3, 40][rng.random_range(0..3)]).map(|_| rng.random::<u8>()));
        let block = block.into_boxed_slice();
        let tier = Tier::new(*isas[rng.random_range(0..isas.len())]).unwrap();
        for direction in DIRECTIONS {
            let start = rng.random_range(0..=count);
            let rows =
                [0..count, start..rng.random_range(start..=count)][rng.random_range(0..2)].clone();
            let mut expected = written.values[rows.clone()].to_vec();
            if direction == Direction::NewestFirst {
                expected.reverse();
            }
            let values = written.read(tier, &block, rows.clone(), direction).unwrap();
            assert!(values == expected, "{:?} {rows:?} of {count}", written.kind);
        }
    }
}

#[test]
fn a_block_that_ends_early_is_an_error() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for round in 0..200 {
        let written = write(KINDS[round % KINDS.len()], 20, rng);
        for size in 0..written.block.len() {
            let block = written.block[..size].to_vec().into_boxed_slice();
            let read = written.read(Tier::detect(), &block, 0..20, Direction::OldestFirst);
            assert!(read.is_err(), "{:?} {size}", written.kind);
        }
        let read = written.read(
            Tier::detect(),
            &written.block,
            1..21,
            Direction::OldestFirst,
        );
        let message = read.unwrap_err().message().to_string();
        assert!(
            message.contains("20 values, not those of 1..21"),
            "{message}"
        );
    }
}

#[test]
fn a_header_that_no_writer_writes_is_an_error() {
    let read = |kind, header: &[u8]| {
        let mut block = 1u32.to_le_bytes().to_vec();
        block.extend(header);
        block.extend([0; 100]);
        let written = Written { kind, block, values: vec![vec![0; 8]] };
        let read = written.read(Tier::detect(), &written.block, 0..1, Direction::OldestFirst);
        read.map_err(|error| error.message().to_string())
    };
    assert!(read(Kind::Double, &[18, 18, 64]).is_ok());
    assert!(read(Kind::Double, &[19, 0, 8])
        .unwrap_err()
        .contains("exponents 19 and 0"));
    assert!(read(Kind::Float, &[0, 10, 8])
        .unwrap_err()
        .contains("exponents 0 and 10"));
    assert!(read(Kind::Packed(4), &[65])
        .unwrap_err()
        .contains("65 bits"));
    assert!(read(Kind::Packed(3), &[]).unwrap_err().contains("3 bytes"));
    // more exceptions than bytes
    assert!(read(Kind::Double, &[0, 0, 8, 255, 255, 255, 255])
        .unwrap_err()
        .contains("no end"));
}

/// A text of a row, or NULL.
type Text = Option<Vec<u8>>;

fn text(rng: &mut StdRng) -> Text {
    match rng.random_range(0..8) {
        0 => None,
        1 => Some(vec![]),
        // some that are no ASCII
        2 => Some("é".repeat(rng.random_range(1..12)).into_bytes()),
        3 => Some(vec![b'x'; rng.random_range(60..200)]),
        _ => {
            let mut text = vec![0; rng.random_range(1..20)];
            rng.fill_bytes(&mut text);
            Some(text.iter().map(|byte| b'a' + byte % 26).collect())
        }
    }
}

/// The texts of a column.
fn texts_of(kind: Texts, entries: &[u8], data: &[u8]) -> Vec<Text> {
    let word = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().unwrap()) as usize;
    match kind {
        Texts::Varchar => {
            let of = |entry: &[u8]| {
                let offset = word(&entry[8..]) >> 16;
                let header = word(&entry[..8]) as u32;
                let text = match header & 0xf {
                    4 => return None,
                    1 | 3 => entry[1..][..entry[0] as usize >> 4].to_vec(),
                    0 | 2 => {
                        let text = &data[offset..][..header as usize >> 4];
                        assert!(text.len() > 9 && text[..6] == entry[4..10]);
                        text.to_vec()
                    }
                    flags => panic!("{flags}"),
                };
                assert_eq!(header & 2 != 0, text.is_ascii());
                Some(text)
            };
            entries.chunks(16).map(of).collect()
        }
        Texts::String | Texts::Binary => {
            let size = if kind == Texts::String { 4 } else { 8 };
            let mut start = 0;
            let of = |entry: &[u8]| {
                let (text, end) = (&data[start..word(entry)], word(entry));
                start = end;
                (text != vec![0xff; size]).then(|| text[size..].to_vec())
            };
            entries.chunks(8).map(of).collect()
        }
    }
}

#[test]
fn a_column_has_the_texts_of_the_rows() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for round in 0..600 {
        let kind = [Texts::Varchar, Texts::String, Texts::Binary][round % 3];
        let entry = if kind == Texts::Varchar { 16 } else { 8 };
        let (mut entries, mut data, mut all) = (vec![], vec![], vec![]);
        for _ in 0..3 {
            let mut texts: Vec<_> = (0..rng.random_range(0..40)).map(|_| text(rng)).collect();
            if kind == Texts::String {
                // of characters, which take two bytes
                for text in texts.iter_mut().flatten() {
                    text.truncate(text.len() & !1);
                }
            }
            let (mut offsets, mut bytes) = (vec![5usize], vec![b'?'; 5]);
            for text in &texts {
                if let Some(text) = text {
                    match kind {
                        Texts::Varchar => bytes.push(0),
                        Texts::String => bytes.extend((text.len() as u32 / 2).to_le_bytes()),
                        Texts::Binary => bytes.extend((text.len() as u64).to_le_bytes()),
                    }
                    bytes.extend(text);
                }
                offsets.push(bytes.len());
            }
            let ints: Vec<_> = offsets
                .iter()
                .map(|&at| (at as u32).to_le_bytes())
                .collect();
            let longs: Vec<_> = offsets
                .iter()
                .map(|&at| (at as u64).to_le_bytes())
                .collect();
            let offsets = match rng.random_range(0..3) {
                0 => Offsets::Ints(&ints),
                1 => Offsets::Longs(&longs),
                _ => {
                    texts.fill(None);
                    Offsets::Nulls(texts.len())
                }
            };
            let direction = DIRECTIONS[rng.random_range(0..2)];
            let before = data.len();
            let mut added = vec![0; bytes.len() + 8 * texts.len()];
            let mut new = vec![0; entry * texts.len()];
            let column = Copied { entries: &mut new, data: &mut added, before };
            let taken = copy_texts(kind, offsets, &bytes, direction, column).unwrap();
            data.extend(&added[..taken]);
            entries.extend(new);
            if direction == Direction::NewestFirst {
                texts.reverse();
            }
            all.extend(texts);
        }
        assert_eq!(texts_of(kind, &entries, &data), all);
    }
}

#[test]
fn texts_outside_their_block_or_their_room_are_an_error() {
    let copy = |kind, offsets: [u32; 2], room| {
        // a text of 40 bytes, and one behind it that says it is longer than its bytes
        let mut bytes = [0; 60];
        bytes[0] = if kind == Texts::String { 18 } else { 32 };
        bytes[40] = 30;
        let (offsets, mut data) = (offsets.map(u32::to_le_bytes), vec![0; room]);
        let column = Copied { entries: &mut [0; 16], data: &mut data, before: 0 };
        copy_texts(
            kind,
            Offsets::Ints(&offsets),
            &bytes,
            Direction::OldestFirst,
            column,
        )
    };
    assert_eq!(copy(Texts::Varchar, [0, 40], 39).unwrap(), 39);
    assert_eq!(copy(Texts::String, [0, 40], 40).unwrap(), 40);
    for kind in [Texts::Varchar, Texts::String, Texts::Binary] {
        assert!(copy(kind, [0, 61], 100).is_err());
        assert!(copy(kind, [0, 40], 38).is_err());
        let backwards = copy(kind, [30, 20], 100).unwrap_err();
        assert!(
            backwards.message().contains("backwards text offsets"),
            "{kind:?}: {}",
            backwards.message()
        );
    }
    // a length that the text has not, as NULL has, negative, or that the text has no room for
    for kind in [Texts::String, Texts::Binary] {
        assert!(copy(kind, [0, 42], 100).is_err());
        assert!(copy(kind, [40, 60], 100).is_err());
        assert!(copy(kind, [1, 3], 100).is_err());
    }
}

#[cfg(feature = "jni-exports")]
#[test]
fn the_entry_points_read_a_block() {
    use super::ffi::*;
    use crate::kernel::boundary::failure_message;
    use crate::kernel::fixtures::calls::FAILED_CALL;
    // 3 INTs of 4 bits above 100
    let block = [3, 0, 0, 0, 4, 100, 0, 0, 0, 0x21, 0x03];
    let mut output = [0i32; 3];
    let mut read = |kind, width, first, count| {
        let output = output.as_mut_ptr().cast();
        qdb_covering_read(block.as_ptr(), 11, kind, width, first, count, 1, output)
    };
    assert_eq!(read(1, 4, 1, 2), 0);
    assert_eq!(read(2, 2, 0, 1), FAILED_CALL);
    assert_eq!(read(1, 4, 2, 2), FAILED_CALL);
    assert_eq!(
        failure_message(),
        "native covering index read: a covering index is corrupt: a block has 3 values, not those of 2..4"
    );
    assert_eq!(output, [103, 102, 0]);
    let (offsets, bytes) = ([0u32, 3, 3], b"\0ab");
    let (mut entries, mut data) = ([0u8; 32], [0u8; 8]);
    let mut copy = |kind, width| {
        let (entries, data) = (entries.as_mut_ptr(), data.as_mut_ptr());
        let offsets = offsets.as_ptr().cast();
        qdb_covering_copy_texts(
            kind,
            offsets,
            width,
            2,
            bytes.as_ptr(),
            3,
            0,
            entries,
            data,
            5,
            8,
        )
    };
    assert_eq!(copy(3, 4), FAILED_CALL);
    assert_eq!(copy(0, 5), FAILED_CALL);
    assert_eq!(copy(0, 4), 5);
    assert_eq!(
        texts_of(Texts::Varchar, &entries, &data),
        [Some(b"ab".to_vec()), None]
    );

    // Overflow and bounds checks on FFI entry points.
    assert_eq!(
        qdb_covering_read(
            block.as_ptr(),
            11,
            1,
            4,
            i64::MAX,
            1,
            1,
            output.as_mut_ptr().cast()
        ),
        FAILED_CALL
    );
    assert_eq!(
        qdb_covering_copy_texts(
            0,
            offsets.as_ptr().cast(),
            4,
            i64::MAX,
            bytes.as_ptr(),
            3,
            0,
            entries.as_mut_ptr(),
            data.as_mut_ptr(),
            0,
            8,
        ),
        FAILED_CALL
    );
    // before > room must fail rather than saturating to 0.
    assert_eq!(
        qdb_covering_copy_texts(
            0,
            offsets.as_ptr().cast(),
            4,
            2,
            bytes.as_ptr(),
            3,
            0,
            entries.as_mut_ptr(),
            data.as_mut_ptr(),
            9,
            8,
        ),
        FAILED_CALL
    );
    // Null data pointer with non-zero before must fail.
    assert_eq!(
        qdb_covering_copy_texts(
            0,
            offsets.as_ptr().cast(),
            4,
            2,
            bytes.as_ptr(),
            3,
            0,
            entries.as_mut_ptr(),
            std::ptr::null_mut(),
            1,
            8,
        ),
        FAILED_CALL
    );
}

#[test]
fn framed_rejects_negative_lengths_below_minus_one() {
    // STRING with length -2 (4-byte header) and BINARY with length -2 (8-byte header) must fail.
    for (kind, bad_header) in [
        (Texts::String, (-2i32).to_le_bytes().to_vec()),
        (Texts::String, i32::MIN.to_le_bytes().to_vec()),
        (Texts::Binary, (-2i64).to_le_bytes().to_vec()),
        (Texts::Binary, i64::MIN.to_le_bytes().to_vec()),
    ] {
        let offsets = [0u32, bad_header.len() as u32].map(u32::to_le_bytes);
        let mut entries = [0u8; 8];
        let mut data = [0u8; 16];
        let column = Copied { entries: &mut entries, data: &mut data, before: 0 };
        let err = copy_texts(
            kind,
            Offsets::Ints(&offsets),
            &bad_header,
            Direction::OldestFirst,
            column,
        )
        .unwrap_err();
        assert!(
            err.message().contains("length"),
            "{kind:?}: {}",
            err.message()
        );
    }
}

#[test]
fn fast_paths_for_bits_0_8_16_32_64_match_exact_values_across_tiers() {
    let isas: Vec<_> = Isa::ALL
        .iter()
        .copied()
        .filter(|isa| isa.is_supported())
        .collect();
    for bits in [0u8, 8, 16, 32, 64] {
        for count in [1usize, 7, 8, 9, 63, 64, 265] {
            let base: u64 = 0x1000_0000_0000_0010;
            let mask: u64 = if bits == 0 {
                0
            } else if bits == 64 {
                u64::MAX
            } else {
                (1u64 << bits) - 1
            };
            let deltas: Vec<u64> = (0..count)
                .map(|i| ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (i as u64)) & mask)
                .collect();
            let mut block = Vec::new();
            block.extend_from_slice(&(count as u32).to_le_bytes());
            block.push(bits);
            block.extend_from_slice(&base.to_le_bytes());
            let width_bytes = (bits as usize) / 8;
            for &d in &deltas {
                block.extend_from_slice(&d.to_le_bytes()[..width_bytes]);
            }
            let expected_all: Vec<u64> = deltas.iter().map(|&d| base.wrapping_add(d)).collect();
            for &isa in &isas {
                let tier = Tier::new(isa).unwrap();
                for direction in DIRECTIONS {
                    for range in [0..count, (count / 3)..count] {
                        let mut out = vec![0u64; range.len()];
                        // SAFETY: `out` has `range.len()` aligned `u64` slots.
                        unsafe {
                            read(
                                tier,
                                Kind::Packed(8),
                                &block,
                                range.clone(),
                                direction,
                                out.as_mut_ptr().cast(),
                            )
                        }
                        .unwrap();
                        let mut expected = expected_all[range.clone()].to_vec();
                        if direction == Direction::NewestFirst {
                            expected.reverse();
                        }
                        assert_eq!(
                            out,
                            expected,
                            "bits={bits} count={count} range={range:?} dir={direction:?} isa={}",
                            isa.name()
                        );
                    }
                }
            }
        }
    }
}
