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

//! The keys that a driver of a stream computes itself, as runs of rows.

use super::*;
use crate::allocator::AcVec;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::ops::time::buckets::{Clock, FixedBuckets, GridSpec};
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::program::flags;
use crate::kernel::expr::tests::fixed;
use crate::kernel::expr::types::nulls;
use crate::kernel::group::bucket::{ComputedKey, Source};
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::key_columns::{KeyReader, SymbolKeys};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::sample_by::Sampler;
use crate::kernel::simd::Tier;
use crate::kernel::tokens::Tokens;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng;
use std::slice;

const MICRO: SqlType = SqlType::TIMESTAMP_MICRO;

/// Reads the keys that `column` has, one for each of `count` rows.
fn read_words(
    key: &KeySpec,
    column: ColumnDesc,
    count: usize,
    allocator: &QdbAllocator,
) -> Vec<u64> {
    let mut reader = KeyReader::new(&key.shape, allocator).unwrap();
    let (shape, tier) = (&key.shape, Tier::detect());
    let mut words = vec![];
    for from in (0..count).step_by(BATCH_ROWS) {
        let mut moved = AcVec::new_in(allocator.clone());
        let columns = columns_from(slice::from_ref(&column), from, &mut moved).unwrap();
        let rows = BATCH_ROWS.min(count - from);
        // SAFETY: the caller has the memory of the column.
        let failure = unsafe { reader.read(shape, columns, &[0], rows, SymbolKeys::Own, tier) };
        assert!(failure.unwrap().is_none());
        words.extend_from_slice(reader.words());
    }
    words
}

/// The owner of what computes a key.
#[allow(clippy::large_enum_variant)]
enum Owner {
    Expression(State),
    Sampler(Sampler),
}

impl Owner {
    fn source(&mut self) -> Source {
        match self {
            Self::Expression(state) => Source::Expression(state),
            Self::Sampler(sampler) => Source::Sampler(sampler),
        }
    }

    /// The buckets on `grid`, or on none.
    fn sampler(grid: Option<&GridSpec>, tas: &TestAllocatorState) -> Self {
        let mut sampler = Sampler::new(MICRO, false, false, &tas.allocator()).unwrap();
        if let Some(grid) = grid {
            sampler.lay(grid).unwrap();
        }
        Self::Sampler(sampler)
    }
}

/// Checks the runs that the kernel finds in the keys that `owner` computes from `rows`, values
/// of `ty`, against the key of each row. Returns these keys, and the number of runs, or none
/// when it found that the runs are too short.
fn check(
    ty: SqlType,
    mut owner: Owner,
    rows: &[Option<i64>],
    rng: &mut StdRng,
    tas: &TestAllocatorState,
) -> (Vec<u64>, Option<usize>) {
    let cells = |&row: &Option<i64>| {
        vec![Some(if ty == SqlType::INT {
            let int = row.map_or(i32::MIN, |row| row as i32);
            int.to_le_bytes().to_vec()
        } else {
            row.unwrap_or(i64::MIN).to_le_bytes().to_vec()
        })]
    };
    let relation = Relation::new(vec![ty], rows.iter().map(cells).collect(), 1, rng);
    let batch = relation.batch(&relation.rows, rng);
    let allocator = &tas.allocator();
    let key = KeySpec::new(&[(0, ty)], allocator).unwrap();
    // SAFETY: the owner lives as long as the key, and the batch is there for the calls.
    let mut computed =
        unsafe { ComputedKey::new(owner.source(), &key, Tier::detect(), allocator) }.unwrap();
    let mut expected = vec![];
    for from in (0..rows.len()).step_by(BATCH_ROWS) {
        let mut moved = AcVec::new_in(allocator.clone());
        let input = GroupInput {
            columns: columns_from(&batch.descs, from, &mut moved).unwrap(),
            rows: BATCH_ROWS.min(rows.len() - from),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: as above.
        let column = unsafe { computed.compute(&input) }.unwrap();
        expected.extend(read_words(&key, column, input.rows, allocator));
    }
    let input = GroupInput {
        columns: &batch.descs,
        rows: rows.len(),
        tokens: Tokens::From(0),
        lasting: &[],
    };
    // SAFETY: as above.
    let count = unsafe { computed.find_runs(&input) }.unwrap();
    if count == 0 {
        return (expected, None);
    }
    let found = computed.runs(0..count);
    let starts: Vec<usize> = found.runs.iter().map(|run| run.first as usize).collect();
    assert_eq!(starts[0], 0);
    let ends = starts[1..].iter().copied().chain([rows.len()]);
    let mut words = vec![];
    let keys = read_words(&key, found.keys, starts.len(), allocator);
    for ((&start, end), word) in starts.iter().zip(ends).zip(keys) {
        assert!(start < end);
        words.extend((start..end).map(|_| word));
    }
    assert_eq!(words, expected);
    (expected, Some(starts.len()))
}

/// Adds the function `name` of the TIMESTAMP in column 0 and `unit` to `writer`.
fn floor(writer: &mut Writer, name: &str, unit: &str) -> u16 {
    let unit: Vec<u8> = unit.encode_utf16().flat_map(u16::to_le_bytes).collect();
    let unit = writer.constant(SqlType::STRING, &unit);
    let instant = writer.column(0, MICRO);
    writer.call(name, MICRO, &[unit, instant])
}

/// The open state of the function `name` of a TIMESTAMP and `unit`.
fn floor_key(name: &str, unit: &str, tas: &TestAllocatorState) -> Owner {
    let mut writer = Writer::default();
    let floor = floor(&mut writer, name, unit);
    writer.root(floor);
    let mut state = state(&writer, tas);
    state.open().unwrap();
    Owner::Expression(state)
}

/// The closed state of the function `name` of the TIMESTAMP in column 0, which has buckets of an
/// hour from `offset` on in the time of `zone`.
fn floor_at_offset(
    name: &str,
    offset: &str,
    zone: Option<&str>,
    tas: &TestAllocatorState,
) -> State {
    crate::kernel::expr::tests::time::register();
    let mut writer = Writer::default();
    let mut text = |text: Option<&str>| {
        let text = text
            .map(|text| -> Vec<u8> { text.encode_utf16().flat_map(u16::to_le_bytes).collect() });
        match text {
            Some(text) => writer.constant(SqlType::STRING, &text),
            None => {
                let imms = [0, -1];
                writer.instr("CONSTANT", flags::CONSTANT, SqlType::STRING, &[], &imms)
            }
        }
    };
    let [unit, offset, zone] = [Some("1h"), Some(offset), zone].map(&mut text);
    let instant = writer.column(0, MICRO);
    let origin = writer.constant(MICRO, &i64::MIN.to_le_bytes());
    let types = [
        SqlType::STRING,
        MICRO,
        MICRO,
        SqlType::STRING,
        SqlType::STRING,
    ];
    // the locale, and the positions of the offset and the zone
    let imms: Vec<_> = types
        .iter()
        .map(|ty| ty.code() as i64)
        .chain([0; 3])
        .collect();
    let args = [unit, instant, origin, offset, zone];
    let root = writer.instr(name, 0, MICRO, &args, &imms);
    writer.root(root);
    state(&writer, tas)
}

/// `count` keys in runs of up to `longest`, which go up from NULL on, or down to it.
fn keys(count: usize, longest: usize, rng: &mut StdRng) -> Vec<Option<i64>> {
    let (mut keys, mut key) = (vec![], None);
    while keys.len() < count {
        let run = rng.random_range(1..=longest).min(count - keys.len());
        keys.extend(std::iter::repeat_n(key, run));
        key = Some(key.map_or(-300, |key: i64| key + rng.random_range(1..5)));
    }
    if rng.random() {
        keys.reverse();
    }
    keys
}

#[test]
fn runs_have_the_key_of_each_row() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut found = 0;
    for ty in [SqlType::LONG, SqlType::INT] {
        for longest in [1, 3, 60, 700, 5_000, 50_000] {
            for count in [
                1, 65, 127, 128, 129, 130, 193, 1_000, 2_048, 2_049, 4_097, 70_000,
            ] {
                let keys = keys(count, longest, &mut rng);
                println!("{ty}, {count} rows, up to {longest} in a run");
                let tas = TestAllocatorState::new();
                let (words, runs) = check(
                    ty,
                    Owner::Expression(same_key(ty, &tas)),
                    &keys,
                    &mut rng,
                    &tas,
                );
                // the words of numbers have the order of the numbers, with NULL first
                let is_same = |i: usize, j: usize| (keys[i] == keys[j]) == (words[i] == words[j]);
                assert!((1..count).all(|row| is_same(row - 1, row) && is_same(0, row)));
                let changes = keys.windows(2).filter(|pair| pair[0] != pair[1]).count();
                assert!(runs.is_none_or(|runs| runs == changes + 1));
                if count < 128 || longest == 1 {
                    assert_eq!(runs, None);
                } else if changes <= count / 512 {
                    assert_eq!(runs, Some(changes + 1));
                    found += 1;
                }
            }
        }
    }
    assert!(found > 4);
}

#[test]
fn buckets_of_the_same_width_have_the_key_of_each_row() {
    const MINUTE: i64 = 60_000_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    // the width of the buckets, where they all have the same and start at their key
    for (name, unit, width) in [
        ("TIMESTAMP_FLOOR", "7T", Some(7_000)),
        ("TIMESTAMP_FLOOR", "15m", Some(15 * MINUTE)),
        ("DATE_TRUNC", "week", Some(7 * 24 * 60 * MINUTE)),
        ("DATE_TRUNC", "month", None),
        ("TIMESTAMP_CEIL", "h", None),
    ] {
        for rows_per_bucket in [1, 5, 50, 3_000] {
            for count in [128, 2_047, 2_049, 70_000] {
                let mean = width.unwrap_or(60 * MINUTE) / rows_per_bucket;
                let mut instant = rng.random_range(-4_000_000_000_000_000..4_000_000_000_000_000);
                let (is_regular, has_gaps) = (rng.random(), rng.random());
                let mut rows: Vec<Option<i64>> = vec![];
                for _ in 0..count {
                    rows.push(Some(instant));
                    instant += if is_regular {
                        mean
                    } else {
                        rng.random_range(0..=2 * mean)
                    };
                    if has_gaps && rng.random_range(0..100 * rows_per_bucket) == 0 {
                        instant += rng.random_range(0..3 * mean * rows_per_bucket);
                    }
                }
                if rng.random() {
                    rows.reverse();
                }
                println!("{name} {unit}, {count} rows, about {rows_per_bucket} in a bucket");
                let tas = TestAllocatorState::new();
                let state = floor_key(name, unit, &tas);
                let (words, runs) = check(MICRO, state, &rows, &mut rng, &tas);
                let changes = words.windows(2).filter(|pair| pair[0] != pair[1]).count();
                assert!(runs.is_none_or(|runs| runs == changes + 1));
                let span = (words[0] as i64).abs_diff(words[count as usize - 1] as i64) as i64;
                if let Some(width) = width {
                    assert_eq!(runs.is_some(), span / width * 4 <= count, "{span} {width}");
                }
            }
        }
    }
}

/// The buckets of a SAMPLE BY at an offset, some of which are known without an evaluation.
#[test]
fn buckets_at_an_offset_have_the_key_of_each_row() {
    const MINUTE: i64 = 60_000_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    for name in ["TIMESTAMP_FLOOR_OFFSET", "TIMESTAMP_FLOOR_OFFSET_UTC"] {
        for (zone, zone_shift) in [
            (None, 0),
            (Some("UTC"), 0),
            (Some("+03:30"), 30 * MINUTE),
            (Some("-07:00"), 0),
        ] {
            for (offset, start) in [("00:00", 0), ("00:15", 15 * MINUTE)] {
                let tas = TestAllocatorState::new();
                let mut state = floor_at_offset(name, offset, zone, &tas);
                state.open().unwrap();
                // a row each minute, strictly inside a local hour bucket (never on a boundary)
                let first = 20_000 * 24 * 60 * MINUTE + start - zone_shift
                    + rng.random_range(1..60) * MINUTE;
                let mut rows: Vec<_> = (0..3_000).map(|row| Some(first + row * MINUTE)).collect();
                if rng.random() {
                    rows.reverse();
                }
                let owner = Owner::Expression(state);
                let (words, runs) = check(MICRO, owner, &rows, &mut rng, &tas);
                let changes = words.windows(2).filter(|pair| pair[0] != pair[1]).count();
                // 50 hours that begin and end within a bucket
                assert_eq!(changes, 50, "{name} {offset} {zone:?}");
                assert_eq!(runs, Some(changes + 1), "{name} {offset} {zone:?}");
            }
        }
    }
}

/// The last buckets tell the width of a bucket, which that of the first ones is not.
#[test]
fn buckets_whose_width_changes_have_the_key_of_each_row() {
    const HOUR: i64 = 3_600_000_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    for units in [["1h", "2h"], ["2h", "1h"]] {
        let tas = TestAllocatorState::new();
        let mut writer = Writer::default();
        let instant = writer.column(0, MICRO);
        let change = writer.constant(MICRO, &(20 * HOUR).to_le_bytes());
        let is_before = writer.call("LT_TIMESTAMP", SqlType::BOOLEAN, &[instant, change]);
        let [before, after] = units.map(|unit| floor(&mut writer, "TIMESTAMP_FLOOR", unit));
        let key = writer.call("CASE", MICRO, &[is_before, before, after]);
        writer.root(key);
        let mut state = state(&writer, &tas);
        state.open().unwrap();
        let rows: Vec<_> = (0..4_000).map(|row| Some(row * HOUR / 100)).collect();
        let (words, runs) = check(MICRO, Owner::Expression(state), &rows, &mut rng, &tas);
        assert_eq!(runs, Some(30));
        assert_eq!(
            (words[0], words[3_999]),
            (0, [38, 39][usize::from(units[1] == "1h")] * HOUR as u64)
        );
    }
}

/// Buckets of the same width that start some values before or behind their key.
#[test]
fn buckets_beside_their_key_have_the_key_of_each_row() {
    const HOUR: i64 = 3_600_000_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    for shift in [-HOUR, -5, -1, 1, 5, HOUR] {
        let tas = TestAllocatorState::new();
        let mut writer = Writer::default();
        let unit: Vec<u8> = "1h".encode_utf16().flat_map(u16::to_le_bytes).collect();
        let unit = writer.constant(SqlType::STRING, &unit);
        let instant = writer.column(0, MICRO);
        let shift = writer.constant(SqlType::LONG, &shift.to_le_bytes());
        let shifted = writer.call("ADD_TIMESTAMP_LONG", MICRO, &[instant, shift]);
        let key = writer.call("TIMESTAMP_FLOOR", MICRO, &[unit, shifted]);
        writer.root(key);
        let mut state = state(&writer, &tas);
        state.open().unwrap();
        // a row at each full hour, whose bucket is another one than with a shift of 0
        let rows: Vec<_> = (100..4_100).map(|row| Some(row * HOUR / 100)).collect();
        let (words, runs) = check(MICRO, Owner::Expression(state), &rows, &mut rng, &tas);
        let changes = words.windows(2).filter(|pair| pair[0] != pair[1]).count();
        assert_eq!(runs, Some(changes + 1));
    }
}

/// Values at the ends of their type: a NULL, whose key is NULL, and buckets out of the range.
#[test]
fn buckets_at_the_ends_of_the_range_have_the_key_of_each_row() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let days = |from: i64| (0..1_000).map(move |row| Some(from + row * 1_000_000_000));
    for rows in [
        std::iter::repeat_n(None, 500).chain(days(0)).collect(),
        std::iter::repeat_n(Some(i64::MIN + 1), 500)
            .chain(days(0))
            .collect(),
        days(0)
            .chain(std::iter::repeat_n(Some(i64::MAX), 500))
            .collect(),
        vec![None; 500],
        vec![Some(i64::MAX); 500],
    ] {
        let rows: Vec<Option<i64>> = rows;
        let tas = TestAllocatorState::new();
        let (words, runs) = check(
            MICRO,
            floor_key("TIMESTAMP_FLOOR", "1d", &tas),
            &rows,
            &mut rng,
            &tas,
        );
        let changes = words.windows(2).filter(|pair| pair[0] != pair[1]).count();
        assert_eq!(runs, Some(changes + 1));
    }
}

/// The buckets of a SAMPLE BY whose first row starts the grid, of a fixed width or of months.
#[test]
fn buckets_of_a_grid_have_the_key_of_each_row() {
    const DAY: i64 = 86_400_000_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    for (unit, stride, width) in [(b'h', 5, Some(DAY / 24 * 5)), (b'M', 1, None)] {
        for rows_per_bucket in [2, 600] {
            let step = width.unwrap_or(30 * DAY) / rows_per_bucket;
            let first = 20_000 * DAY + rng.random_range(0..DAY);
            let nulls = rng.random_range(0..300);
            let rows: Vec<_> = std::iter::repeat_n(None, nulls)
                .chain((0..3_000).map(|row| Some(first + row * step)))
                .collect();
            let grid = GridSpec {
                is_nano: false,
                unit,
                stride,
                clock: Clock::Ahead(0),
                origin: first,
                first,
                end: first,
            };
            let tas = TestAllocatorState::new();
            let owner = Owner::sampler(Some(&grid), &tas);
            let (words, runs) = check(MICRO, owner, &rows, &mut rng, &tas);
            let changes = words.windows(2).filter(|pair| pair[0] != pair[1]).count();
            assert_eq!(runs, (rows_per_bucket == 600).then_some(changes + 1));
            if let Some(width) = width {
                let buckets = (3_000 * step + width - 1) / width + (nulls > 0) as i64;
                assert_eq!(changes as i64 + 1, buckets);
            }
        }
    }
    // no row has a timestamp, so nothing has laid a grid
    let tas = TestAllocatorState::new();
    let (_, runs) = check(
        MICRO,
        Owner::sampler(None, &tas),
        &[None; 500],
        &mut rng,
        &tas,
    );
    assert_eq!(runs, Some(1));
}

#[test]
fn refuses_a_key_that_is_no_number() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let message = |columns: &[(u32, SqlType)]| {
        let key = KeySpec::new(columns, allocator).unwrap();
        let mut state = same_key(SqlType::LONG, &tas);
        // SAFETY: nobody uses the state.
        let refused = unsafe {
            ComputedKey::new(
                Source::Expression(&mut state),
                &key,
                Tier::detect(),
                allocator,
            )
        }
        .err();
        refused.unwrap().message().to_string()
    };
    assert_eq!(message(&[(0, SqlType::UUID)]), "an ordered UUID");
    let two = [(0, SqlType::LONG), (1, SqlType::LONG)];
    assert_eq!(message(&two), "several computed keys");
    let key = KeySpec::new(&[(1, SqlType::LONG)], allocator).unwrap();
    let mut state = same_key(SqlType::LONG, &tas);
    // SAFETY: the state lives as long as the key, and the batch is there for the call.
    let mut computed = unsafe {
        ComputedKey::new(
            Source::Expression(&mut state),
            &key,
            Tier::detect(),
            allocator,
        )
    }
    .unwrap();
    let columns = [fixed(SqlType::LONG, &[1i64])];
    let input = GroupInput {
        columns: &columns,
        rows: 1,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    let error = unsafe { computed.compute(&input) }.err().unwrap();
    assert_eq!(error.message(), "a batch without the column 1 of its key");
}

/// The buckets that a floor tells for two timestamps, without an evaluation: on a grid of any
/// width, but not for months, years, a finer unit than that of the timestamps, a ceiling, a local
/// time, another column, or a state that is not open.
#[test]
fn fixed_buckets_have_the_same_width() {
    const NANO: SqlType = SqlType::TIMESTAMP_NANO;
    const HOUR_US: i64 = 3_600_000_000;
    const MINUTE_US: i64 = 60_000_000;
    const SEC_NS: i64 = 1_000_000_000;
    let tas = TestAllocatorState::new();
    let some = |first, last, width| Some(FixedBuckets { first, last, width });

    let utf16_bytes =
        |s: &str| -> Vec<u8> { s.encode_utf16().flat_map(u16::to_le_bytes).collect() };
    let build_floor = |name: &str, unit: &str, ty: SqlType, col: u32, open: bool| {
        let mut writer = Writer::default();
        let unit = writer.constant(SqlType::STRING, &utf16_bytes(unit));
        let instant = writer.column(col, ty);
        let root = writer.call(name, ty, &[unit, instant]);
        writer.root(root);
        let mut st = state(&writer, &tas);
        if open {
            st.open().unwrap();
        }
        st
    };

    // before and after 1970, in both directions, and the same bucket twice
    let st_1h = build_floor("TIMESTAMP_FLOOR", "1h", MICRO, 0, true);
    let (first, last) = (-10 * HOUR_US, 10 * HOUR_US);
    assert_eq!(
        st_1h.fixed_buckets(0, first + 5, last + HOUR_US - 1),
        some(first, last, HOUR_US)
    );
    assert_eq!(
        st_1h.fixed_buckets(0, last, first),
        some(last, first, HOUR_US)
    );
    assert_eq!(st_1h.fixed_buckets(0, 7, 8), some(0, 0, HOUR_US));
    // NULL, and a bucket that starts before the first timestamp there is
    assert_eq!(st_1h.fixed_buckets(0, i64::MIN, 0), None);
    assert_eq!(st_1h.fixed_buckets(0, 0, i64::MIN), None);
    assert_eq!(st_1h.fixed_buckets(0, i64::MIN + 1, 0), None);
    assert_eq!(
        st_1h.fixed_buckets(0, 0, i64::MAX),
        some(0, i64::MAX / HOUR_US * HOUR_US, HOUR_US)
    );
    assert_eq!(st_1h.fixed_buckets(1, 0, 10 * HOUR_US), None);
    // a unit from a bind variable needs a state that is open
    {
        let mut writer = Writer::default();
        let unit = writer.instr("BIND", flags::RUNTIME_CONSTANT, SqlType::STRING, &[], &[0]);
        let instant = writer.column(0, MICRO);
        let root = writer.call("TIMESTAMP_FLOOR", MICRO, &[unit, instant]);
        writer.root(root);
        let st_closed = state(&writer, &tas);
        assert_eq!(st_closed.fixed_buckets(0, 0, 10 * HOUR_US), None);
    }

    // each timestamp has a bucket of its own
    let st_same_us = build_floor("TIMESTAMP_FLOOR", "1U", MICRO, 0, true);
    assert_eq!(st_same_us.fixed_buckets(0, -100, 100), some(-100, 100, 1));
    let st_same_ns = build_floor("TIMESTAMP_FLOOR", "1n", NANO, 0, true);
    assert_eq!(st_same_ns.fixed_buckets(0, -100, 100), some(-100, 100, 1));

    let st_nano = build_floor("TIMESTAMP_FLOOR", "10s", NANO, 0, true);
    assert_eq!(
        st_nano.fixed_buckets(0, -95 * SEC_NS, 105 * SEC_NS),
        some(-100 * SEC_NS, 100 * SEC_NS, 10 * SEC_NS)
    );
    let st_day = build_floor("DATE_TRUNC", "day", MICRO, 0, true);
    assert_eq!(
        st_day.fixed_buckets(0, -1, 50 * HOUR_US),
        some(-24 * HOUR_US, 48 * HOUR_US, 24 * HOUR_US)
    );

    // what lies before the origin belongs to the bucket that starts there
    {
        let origin = 5 * HOUR_US + 3;
        let mut writer = Writer::default();
        let unit = writer.constant(SqlType::STRING, &utf16_bytes("1h"));
        let instant = writer.column(0, MICRO);
        let orig = writer.constant(MICRO, &origin.to_le_bytes());
        let root = writer.call("TIMESTAMP_FLOOR_FROM", MICRO, &[unit, instant, orig]);
        writer.root(root);
        let mut st = state(&writer, &tas);
        st.open().unwrap();
        for first in [origin - 2 * HOUR_US, origin - 1, origin, origin + 1] {
            assert_eq!(
                st.fixed_buckets(0, first, 20 * HOUR_US),
                some(origin, 19 * HOUR_US + 3, HOUR_US)
            );
        }
    }

    for (name, unit) in [
        ("TIMESTAMP_FLOOR", "1M"),
        ("TIMESTAMP_FLOOR", "1y"),
        ("DATE_TRUNC", "month"),
        ("DATE_TRUNC", "year"),
        ("TIMESTAMP_FLOOR", "5n"),
        ("TIMESTAMP_CEIL", "h"),
    ] {
        let st = build_floor(name, unit, MICRO, 0, true);
        assert_eq!(
            st.fixed_buckets(0, 0, 100 * HOUR_US),
            None,
            "{name} {unit} must return None"
        );
    }

    // a SAMPLE BY at an offset, in the time of a zone
    let quarter = Some(15 * MINUTE_US);
    for (name, offset, zone, expected) in [
        ("TIMESTAMP_FLOOR_OFFSET", "00:00", None, Some(0)),
        ("TIMESTAMP_FLOOR_OFFSET", "00:15", None, quarter),
        ("TIMESTAMP_FLOOR_OFFSET", "00:15", Some("UTC"), quarter),
        ("TIMESTAMP_FLOOR_OFFSET_UTC", "00:15", None, quarter),
        // 03:15 and so on there is a quarter past the hour less half an hour here
        (
            "TIMESTAMP_FLOOR_OFFSET_UTC",
            "00:15",
            Some("+03:30"),
            Some(45 * MINUTE_US),
        ),
        // local times, which the timestamps are not
        ("TIMESTAMP_FLOOR_OFFSET", "00:15", Some("+03:30"), None),
        ("TIMESTAMP_FLOOR_OFFSET", "00:15", Some("Test/Zone"), None),
    ] {
        let mut st = floor_at_offset(name, offset, zone, &tas);
        st.open().unwrap();
        // 100 hours, from and to the last timestamp before a bucket
        let buckets = expected.map(|start| FixedBuckets {
            first: 9 * HOUR_US + start,
            last: 109 * HOUR_US + start,
            width: HOUR_US,
        });
        let last = 109 * HOUR_US + expected.unwrap_or(0) + HOUR_US - 1;
        assert_eq!(
            st.fixed_buckets(0, last - 100 * HOUR_US, last),
            buckets,
            "{name} {offset} {zone:?}"
        );
    }

    // Reject cast before floor (column type != root type)
    {
        let mut writer = Writer::default();
        let unit = writer.constant(SqlType::STRING, &utf16_bytes("1h"));
        let raw_col = writer.column(0, NANO);
        let cast = writer.call("CAST", MICRO, &[raw_col]);
        let root = writer.call("TIMESTAMP_FLOOR", MICRO, &[unit, cast]);
        writer.root(root);
        let mut st = state(&writer, &tas);
        st.open().unwrap();
        assert_eq!(st.fixed_buckets(0, 0, 100 * HOUR_US), None);
    }
}

/// `ComputedKey::find_buckets` for NANO timestamps, pre-1970 crossing epoch, DESC order,
/// `LONG_NULL`, and misaligned span (`span % width != 0`).
#[test]
fn find_buckets_handles_nano_pre_epoch_desc_null_and_misaligned_span() {
    const NANO: SqlType = SqlType::TIMESTAMP_NANO;
    const HOUR_US: i64 = 3_600_000_000;
    const SEC_NS: i64 = 1_000_000_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let utf16_bytes =
        |s: &str| -> Vec<u8> { s.encode_utf16().flat_map(u16::to_le_bytes).collect() };

    // 1. NANO precision ASC and DESC crossing epoch (-20s..+20s) with TIMESTAMP_FLOOR and Sampler
    for desc in [false, true] {
        let mut rows: Vec<Option<i64>> = (-20 * 100..20 * 100)
            .map(|i| Some(i * (SEC_NS / 100)))
            .collect();
        if desc {
            rows.reverse();
        }
        let tas = TestAllocatorState::new();
        let mut writer = Writer::default();
        let unit = writer.constant(SqlType::STRING, &utf16_bytes("1s"));
        let instant = writer.column(0, NANO);
        let root = writer.call("TIMESTAMP_FLOOR", NANO, &[unit, instant]);
        writer.root(root);
        let mut st = state(&writer, &tas);
        st.open().unwrap();
        let (words, runs) = check(NANO, Owner::Expression(st), &rows, &mut rng, &tas);
        let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
        assert_eq!(runs, Some(changes + 1), "nano expr desc={desc}");

        let grid = GridSpec {
            is_nano: true,
            unit: b's',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: i64::MIN,
            first: i64::MIN,
            end: i64::MIN,
        };
        let mut sampler = Sampler::new(NANO, false, false, &tas.allocator()).unwrap();
        sampler.lay(&grid).unwrap();
        let (words, runs) = check(NANO, Owner::Sampler(sampler), &rows, &mut rng, &tas);
        let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
        assert_eq!(runs, Some(changes + 1), "nano sampler desc={desc}");
    }

    // 2. Pre-1970 crossing epoch with fixed-offset Sampler in ASC and DESC + leading/trailing NULL
    for desc in [false, true] {
        let mut rows: Vec<Option<i64>> = (-10 * 200..10 * 200)
            .map(|i| Some(i * (HOUR_US / 200)))
            .collect();
        if desc {
            rows.reverse();
            rows.push(None);
        } else {
            rows.insert(0, None);
        }
        let tas = TestAllocatorState::new();
        let grid = GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(30 * 60_000_000),
            origin: i64::MIN,
            first: i64::MIN,
            end: i64::MIN,
        };
        let owner = Owner::sampler(Some(&grid), &tas);
        let (words, runs) = check(MICRO, owner, &rows, &mut rng, &tas);
        let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
        assert_eq!(runs, Some(changes + 1), "pre-epoch offset desc={desc}");
    }

    // 3. Misaligned span (`span % width != 0`) when `first` clamps initial rows to an off-grid value:
    //    `fixed_width` returns `None` (clamped) or `span % width != 0` falls back cleanly to stride search.
    {
        let tas = TestAllocatorState::new();
        let first_clamp = 777;
        let rows: Vec<Option<i64>> = std::iter::repeat_n(Some(0), 500)
            .chain((1..=10).flat_map(|h| std::iter::repeat_n(Some(h * HOUR_US), 300)))
            .collect();
        let grid = GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: first_clamp,
            end: 20 * HOUR_US,
        };
        let owner = Owner::sampler(Some(&grid), &tas);
        let (words, runs) = check(MICRO, owner, &rows, &mut rng, &tas);
        let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
        assert_eq!(runs, Some(changes + 1));
        assert_eq!(words[0], first_clamp as u64);
    }
}

/// `CutRuns::cut` must handle 4-byte-aligned (non-8-byte-aligned) timestamp buffers without UB
/// for both direct (`index == 0`) and indexed (`index != 0`) columns in ASC and DESC order.
#[test]
fn find_runs_reads_4_byte_aligned_timestamps() {
    const HOUR_US: i64 = 3_600_000_000;
    const ROWS: usize = 3_000;
    for (desc, indexed) in [(false, false), (true, false), (false, true), (true, true)] {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        // Force 4-byte (non-8-byte) alignment by offsetting into a u64-aligned Vec<u32> by 1 u32.
        let mut backing = vec![0u64; ROWS + 1];
        let base_ptr = (backing.as_mut_ptr() as *mut u8).wrapping_add(4);
        assert_eq!(base_ptr as usize % 8, 4);
        for i in 0..ROWS {
            let bucket = (i / 150) as i64;
            let ts = if desc {
                (20 - bucket) * HOUR_US + (149 - (i % 150) as i64) * 1_000_000
            } else {
                bucket * HOUR_US + (i % 150) as i64 * 1_000_000
            };
            // SAFETY: `base_ptr + i * 8` lies within `backing` (`(ROWS + 1) * 8 - 4 >= ROWS * 8`).
            unsafe {
                (base_ptr.add(i * 8) as *mut i64).write_unaligned(ts);
            }
        }
        let indices: Vec<i32> = (0..ROWS as i32).collect();
        let col = ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: MICRO.code(),
            data: base_ptr as u64,
            data_size: (ROWS * 8) as u64,
            index: if indexed { indices.as_ptr() as u64 } else { 0 },
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let mut owner = floor_key("TIMESTAMP_FLOOR", "1h", &tas);
        let key = KeySpec::new(&[(0, MICRO)], allocator).unwrap();
        // SAFETY: `owner`, `backing`, and `indices` outlive `computed` and all calls below.
        let mut computed =
            unsafe { ComputedKey::new(owner.source(), &key, Tier::detect(), allocator) }.unwrap();
        let mut expected = vec![];
        for from in (0..ROWS).step_by(BATCH_ROWS) {
            let mut moved = AcVec::new_in(allocator.clone());
            let input = GroupInput {
                columns: columns_from(slice::from_ref(&col), from, &mut moved).unwrap(),
                rows: BATCH_ROWS.min(ROWS - from),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: as above.
            let column = unsafe { computed.compute(&input) }.unwrap();
            expected.extend(read_words(&key, column, input.rows, allocator));
        }
        let input = GroupInput {
            columns: slice::from_ref(&col),
            rows: ROWS,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: as above.
        let count = unsafe { computed.find_runs(&input) }.unwrap();
        assert_eq!(count, ROWS / 150, "desc={desc}, indexed={indexed}");
        let found = computed.runs(0..count);
        let starts: Vec<usize> = found.runs.iter().map(|run| run.first as usize).collect();
        assert_eq!(starts[0], 0);
        let ends = starts[1..].iter().copied().chain([ROWS]);
        let keys = read_words(&key, found.keys, count, allocator);
        let mut actual = vec![];
        for ((&start, end), word) in starts.iter().zip(ends).zip(keys) {
            actual.extend((start..end).map(|_| word));
        }
        assert_eq!(actual, expected);
    }
}

#[test]
fn strict_sampler_rejects_descending_and_null_after_non_null() {
    const EXPECTED_MSG: &str =
        "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order";
    const HOUR_US: i64 = 3_600_000_000;
    const HOUR_NS: i64 = 3_600_000_000_000;

    for (ty, is_nano, hour) in [
        (MICRO, false, HOUR_US),
        (SqlType::TIMESTAMP_NANO, true, HOUR_NS),
    ] {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let key = KeySpec::new(&[(0, ty)], allocator).unwrap();
        let grid = GridSpec {
            is_nano,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: nulls::LONG,
            end: nulls::LONG,
        };
        let make_col = |vals: &[i64]| ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: ty.code(),
            data: vals.as_ptr() as u64,
            data_size: size_of_val(vals) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        // 1. Intra-batch descending fails with exact query error.
        let mut sampler = Sampler::new(ty, true, false, allocator).unwrap();
        sampler.lay(&grid).unwrap();
        let mut computed = unsafe {
            ComputedKey::new(
                Source::Sampler(&mut sampler),
                &key,
                Tier::detect(),
                allocator,
            )
        }
        .unwrap();
        let desc_vals = [2 * hour, hour, 0];
        let col = make_col(&desc_vals);
        let input = GroupInput {
            columns: slice::from_ref(&col),
            rows: desc_vals.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let err = unsafe { computed.compute(&input) }.unwrap_err();
        assert!(err.is_query());
        assert_eq!(err.message(), EXPECTED_MSG);

        // 2. Cross-batch descending fails on second batch.
        let mut sampler = Sampler::new(ty, true, false, allocator).unwrap();
        sampler.lay(&grid).unwrap();
        let mut computed = unsafe {
            ComputedKey::new(
                Source::Sampler(&mut sampler),
                &key,
                Tier::detect(),
                allocator,
            )
        }
        .unwrap();
        let b1 = [nulls::LONG, hour + 20, hour + 10, 2 * hour];
        let col1 = make_col(&b1);
        let in1 = GroupInput {
            columns: slice::from_ref(&col1),
            rows: b1.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { computed.compute(&in1) }.unwrap();
        let b2 = [hour];
        let col2 = make_col(&b2);
        let in2 = GroupInput {
            columns: slice::from_ref(&col2),
            rows: b2.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let err = unsafe { computed.compute(&in2) }.unwrap_err();
        assert!(err.is_query());
        assert_eq!(err.message(), EXPECTED_MSG);

        // 3. NULL after non-NULL fails (intra-batch and cross-batch).
        for (first, second) in [
            (&[hour, nulls::LONG][..], &[][..]),
            (&[hour], &[nulls::LONG]),
        ] {
            let mut sampler = Sampler::new(ty, true, false, allocator).unwrap();
            sampler.lay(&grid).unwrap();
            let mut computed = unsafe {
                ComputedKey::new(
                    Source::Sampler(&mut sampler),
                    &key,
                    Tier::detect(),
                    allocator,
                )
            }
            .unwrap();
            let col1 = make_col(first);
            let in1 = GroupInput {
                columns: slice::from_ref(&col1),
                rows: first.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            if second.is_empty() {
                let err = unsafe { computed.compute(&in1) }.unwrap_err();
                assert!(err.is_query());
                assert_eq!(err.message(), EXPECTED_MSG);
            } else {
                unsafe { computed.compute(&in1) }.unwrap();
                let col2 = make_col(second);
                let in2 = GroupInput {
                    columns: slice::from_ref(&col2),
                    rows: second.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                let err = unsafe { computed.compute(&in2) }.unwrap_err();
                assert!(err.is_query());
                assert_eq!(err.message(), EXPECTED_MSG);
            }
        }

        // 4. Large batch (>= 128 rows) with ascending endpoints and interior dip:
        //    `find_runs` returns 0 so `compute` validates every row and catches the dip.
        let mut dip: Vec<i64> = (0..200).map(|i| (i / 20) * hour).collect();
        dip[101] = 3 * hour; // dip from 5h down to 3h while endpoints are [0h, 9h]
        let mut sampler = Sampler::new(ty, true, false, allocator).unwrap();
        sampler.lay(&grid).unwrap();
        let mut computed = unsafe {
            ComputedKey::new(
                Source::Sampler(&mut sampler),
                &key,
                Tier::detect(),
                allocator,
            )
        }
        .unwrap();
        let col = make_col(&dip);
        let input = GroupInput {
            columns: slice::from_ref(&col),
            rows: dip.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        assert_eq!(unsafe { computed.find_runs(&input) }.unwrap(), 0);
        let err = unsafe { computed.compute(&input) }.unwrap_err();
        assert!(err.is_query());
        assert_eq!(err.message(), EXPECTED_MSG);
    }
}

#[test]
fn strict_stream_grouping_rejects_cross_morsel_descending_buckets() {
    use crate::kernel::group::edges::StreamGrouping;
    use crate::kernel::group::stream::{StreamDriver, StreamSpec};
    use crate::kernel::row_store::RowBatch;
    use std::sync::Arc;

    const HOUR_US: i64 = 3_600_000_000;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let spec = Arc::try_new_in(
        StreamSpec::new(&[(0, MICRO)], &[], &[], false, allocator).unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let grid = GridSpec {
        is_nano: false,
        unit: b'h',
        stride: 1,
        clock: Clock::Ahead(0),
        origin: 0,
        first: nulls::LONG,
        end: nulls::LONG,
    };

    let mut sampler0 = Sampler::new(MICRO, true, false, allocator).unwrap();
    sampler0.lay(&grid).unwrap();
    let mut sampler1 = Sampler::new(MICRO, true, false, allocator).unwrap();
    sampler1.lay(&grid).unwrap();

    let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
    unsafe {
        d0.sample_key(&mut sampler0).unwrap();
        d1.sample_key(&mut sampler1).unwrap();
    }

    let ts0 = [2 * HOUR_US];
    let ts1 = [HOUR_US];
    let col0 = ColumnDesc {
        layout: crate::kernel::expr::input::layout::FIXED,
        ty: MICRO.code(),
        data: ts0.as_ptr() as u64,
        data_size: size_of_val(&ts0) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let col1 = ColumnDesc {
        layout: crate::kernel::expr::input::layout::FIXED,
        ty: MICRO.code(),
        data: ts1.as_ptr() as u64,
        data_size: size_of_val(&ts1) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let mut out = RowBatch::new(allocator);

    // Morsel 0 ([2h]) is locally valid.
    d0.begin(0).unwrap();
    let in0 = GroupInput {
        columns: slice::from_ref(&col0),
        rows: 1,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    unsafe { d0.push(&grouping, &in0, &mut out) }.unwrap();
    d0.end(Some(1)).unwrap();
    unsafe { d0.next(&grouping, &mut out) }.unwrap();

    // Morsel 1 ([1h]) is locally valid, but meeting Morsel 0 must fail with exact strict-order error.
    d1.begin(1).unwrap();
    let in1 = GroupInput {
        columns: slice::from_ref(&col1),
        rows: 1,
        tokens: Tokens::From(1),
        lasting: &[],
    };
    unsafe { d1.push(&grouping, &in1, &mut out) }.unwrap();
    d1.end(None).unwrap();
    let err = unsafe { d1.next(&grouping, &mut out) }.unwrap_err();
    assert!(err.is_query());
    assert_eq!(
        err.message(),
        "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order"
    );
}

#[test]
fn cut_validates_index_alignment_and_bounds_when_count_is_zero() {
    const HOUR_US: i64 = 3_600_000_000;
    const ROWS: usize = 200;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let key = KeySpec::new(&[(0, MICRO)], allocator).unwrap();
    // All timestamps fall in bucket 0 so `FixedBuckets::count() == 0`.
    let ts: Vec<i64> = (0..ROWS as i64).map(|i| i * 1_000).collect();

    // 1. Unaligned `column.index` when `count == 0` must fail cleanly.
    {
        let mut owner = floor_key("TIMESTAMP_FLOOR", "1h", &tas);
        let mut computed =
            unsafe { ComputedKey::new(owner.source(), &key, Tier::detect(), allocator) }.unwrap();
        let mut backing = vec![0u32; ROWS + 1];
        let unaligned_ptr = (backing.as_mut_ptr() as *mut u8).wrapping_add(1);
        assert_ne!(unaligned_ptr as usize % align_of::<i32>(), 0);
        for i in 0..ROWS {
            // SAFETY: `unaligned_ptr + i * 4` lies within `backing`.
            unsafe { (unaligned_ptr.add(i * 4) as *mut i32).write_unaligned(i as i32) };
        }
        let col = ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: MICRO.code(),
            data: ts.as_ptr() as u64,
            data_size: size_of_val(ts.as_slice()) as u64,
            index: unaligned_ptr as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let input = GroupInput {
            columns: slice::from_ref(&col),
            rows: ROWS,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let err = unsafe { computed.find_runs(&input) }.unwrap_err();
        assert_eq!(err.message(), "unaligned column index");
    }

    // 2. Aligned `column.index` with valid endpoints (same bucket -> `count == 0`) but an
    //    out-of-bounds interior index (`-1` or `ROWS`) must fail cleanly.
    for bad_idx in [-1i32, ROWS as i32] {
        let mut owner = floor_key("TIMESTAMP_FLOOR", "1h", &tas);
        let mut computed =
            unsafe { ComputedKey::new(owner.source(), &key, Tier::detect(), allocator) }.unwrap();
        let mut indices: Vec<i32> = (0..ROWS as i32).collect();
        indices[ROWS / 2] = bad_idx;
        let col = ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: MICRO.code(),
            data: ts.as_ptr() as u64,
            data_size: size_of_val(ts.as_slice()) as u64,
            index: indices.as_ptr() as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let input = GroupInput {
            columns: slice::from_ref(&col),
            rows: ROWS,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let err = unsafe { computed.find_runs(&input) }.unwrap_err();
        assert_eq!(
            err.message(),
            "an index outside its column",
            "bad_idx={bad_idx}"
        );
    }

    // 3. `known_buckets` succeeding with `cut` returning `false` (too many buckets for `cut`)
    //    must still produce exact runs (or 0 when runs are too short) without re-evaluating endpoints.
    {
        let mut rng = StdRng::seed_from_u64(test_seed());
        // 60 buckets across 240 rows: `count = 59`, `59 * 4 = 236 <= 240` (cuts),
        // vs 80 buckets across 240 rows: `count = 79`, `79 * 4 = 316 > 240` (`cut` returns false).
        let rows: Vec<Option<i64>> = (0..240)
            .map(|i| Some((i / 3) * HOUR_US + (i % 3) * 1_000))
            .collect();
        let owner = floor_key("TIMESTAMP_FLOOR", "1h", &tas);
        let (_words, runs) = check(MICRO, owner, &rows, &mut rng, &tas);
        assert_eq!(runs, None);
    }
}

#[test]
fn fixed_buckets_handles_origin_clamping_and_offset_saturation() {
    const HOUR_US: i64 = 3_600_000_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let utf16_bytes =
        |s: &str| -> Vec<u8> { s.encode_utf16().flat_map(u16::to_le_bytes).collect() };

    // 1. `origin`-clamped timestamps spanning `< origin` and `>= origin` (both ASC and DESC)
    //    for both `TIMESTAMP_FLOOR_FROM` and `Sampler` (`GridSpec::first`).
    let origin = 5 * HOUR_US + 777;
    for desc in [false, true] {
        let mut rows: Vec<Option<i64>> = (-3..=12)
            .flat_map(|h| (0..30).map(move |j| Some(h * HOUR_US + j * 1_000_000)))
            .collect();
        if desc {
            rows.reverse();
        }
        let tas = TestAllocatorState::new();

        // `TIMESTAMP_FLOOR_FROM`
        let mut writer = Writer::default();
        let unit = writer.constant(SqlType::STRING, &utf16_bytes("1h"));
        let instant = writer.column(0, MICRO);
        let orig = writer.constant(MICRO, &origin.to_le_bytes());
        let root = writer.call("TIMESTAMP_FLOOR_FROM", MICRO, &[unit, instant, orig]);
        writer.root(root);
        let mut st = state(&writer, &tas);
        st.open().unwrap();
        assert!(st
            .fixed_buckets(0, rows[0].unwrap(), rows.last().unwrap().unwrap())
            .is_some());
        let (words, runs) = check(MICRO, Owner::Expression(st), &rows, &mut rng, &tas);
        let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
        assert_eq!(runs, Some(changes + 1), "TIMESTAMP_FLOOR_FROM desc={desc}");

        // `Sampler` with `GridSpec::first = origin`
        let grid = GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: origin,
            end: 20 * HOUR_US,
        };
        let mut sampler = Sampler::new(MICRO, false, false, &tas.allocator()).unwrap();
        sampler.lay(&grid).unwrap();
        assert!(sampler
            .fixed_buckets(rows[0].unwrap(), rows.last().unwrap().unwrap())
            .is_some());
        let (words, runs) = check(MICRO, Owner::Sampler(sampler), &rows, &mut rng, &tas);
        let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
        assert_eq!(runs, Some(changes + 1), "Sampler first-clamp desc={desc}");
    }

    // 2. `TIMESTAMP_FLOOR_OFFSET_UTC` with positive and negative fixed offsets near `i64::MAX`
    //    (including saturation to `i64::MAX`) and near `i64::MIN` (both ASC and DESC).
    for zone in ["+03:30", "-03:30"] {
        for desc in [false, true] {
            // Near `i64::MAX`: spans 8 hours ending right at `i64::MAX`.
            let mut near_max: Vec<Option<i64>> = (0..320)
                .map(|i| {
                    let step = 8 * HOUR_US / 320;
                    Some(i64::MAX - (319 - i) * step)
                })
                .collect();
            if desc {
                near_max.reverse();
            }
            let tas = TestAllocatorState::new();
            let mut st = floor_at_offset("TIMESTAMP_FLOOR_OFFSET_UTC", "00:15", Some(zone), &tas);
            st.open().unwrap();
            let (words, runs) = check(MICRO, Owner::Expression(st), &near_max, &mut rng, &tas);
            let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
            assert_eq!(
                runs,
                Some(changes + 1),
                "near i64::MAX zone={zone} desc={desc}"
            );

            // Near `i64::MIN`: spans 10 hours starting at `i64::MIN + 1` (hits underflow -> NULL
            // on early rows, then valid buckets).
            let mut near_min: Vec<Option<i64>> = (0..400)
                .map(|i| {
                    let step = 10 * HOUR_US / 400;
                    Some(i64::MIN + 1 + i * step)
                })
                .collect();
            if desc {
                near_min.reverse();
            }
            let mut st = floor_at_offset("TIMESTAMP_FLOOR_OFFSET_UTC", "00:15", Some(zone), &tas);
            st.open().unwrap();
            let (words, runs) = check(MICRO, Owner::Expression(st), &near_min, &mut rng, &tas);
            let changes = words.windows(2).filter(|p| p[0] != p[1]).count();
            assert_eq!(
                runs,
                Some(changes + 1),
                "near i64::MIN zone={zone} desc={desc}"
            );
        }
    }
}

#[test]
fn strict_find_runs_fast_path_and_fallbacks() {
    use crate::kernel::group::edges::StreamGrouping;
    use crate::kernel::group::stream::{StreamDriver, StreamSpec};
    use crate::kernel::row_store::RowBatch;
    use std::sync::Arc;

    const ORDER_ERR: &str = "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order";
    const NULL_ERR: &str = "SAMPLE BY designated timestamp cannot be NULL";
    const HOUR_US: i64 = 3_600_000_000;
    const HOUR_NS: i64 = 3_600_000_000_000;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let make_col = |ty: SqlType, vals: &[i64]| ColumnDesc {
        layout: crate::kernel::expr::input::layout::FIXED,
        ty: ty.code(),
        data: vals.as_ptr() as u64,
        data_size: size_of_val(vals) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // Helper: expand `computed.runs(0..count)` to per-row bucket keys and compare with `compute`.
    let assert_runs_match_compute = |ty: SqlType,
                                     grid: &GridSpec,
                                     is_filled: bool,
                                     col: ColumnDesc,
                                     rows: usize,
                                     tier: Tier,
                                     expect_runs: bool| {
        let key = KeySpec::new(&[(0, ty)], allocator).unwrap();
        let input = GroupInput {
            columns: slice::from_ref(&col),
            rows,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut s_fast = Sampler::new(ty, true, is_filled, allocator).unwrap();
        s_fast.lay(grid).unwrap();
        let mut c_fast =
            unsafe { ComputedKey::new(Source::Sampler(&mut s_fast), &key, tier, allocator) }
                .unwrap();
        let count = unsafe { c_fast.find_runs(&input) }.unwrap();
        assert_eq!(count > 0, expect_runs, "tier={tier:?} count={count}");

        let mut s_ref = Sampler::new(ty, true, is_filled, allocator).unwrap();
        s_ref.lay(grid).unwrap();
        let mut c_ref =
            unsafe { ComputedKey::new(Source::Sampler(&mut s_ref), &key, tier, allocator) }
                .unwrap();
        let out_ref = unsafe { c_ref.compute(&input) }.unwrap();
        let expected = read_words(&key, out_ref, rows, allocator);
        if count > 0 {
            let found = c_fast.runs(0..count);
            let run_keys = read_words(&key, found.keys, count, allocator);
            let mut actual = Vec::with_capacity(rows);
            for (idx, run) in found.runs.iter().enumerate() {
                let end = found
                    .runs
                    .get(idx + 1)
                    .map_or(rows, |next| next.first as usize);
                actual.extend((run.first as usize..end).map(|_| run_keys[idx]));
            }
            assert_eq!(actual, expected, "tier={tier:?}");
            assert_eq!(c_fast.last_sample(), c_ref.last_sample(), "tier={tier:?}");
        }
    };

    for &isa in crate::kernel::simd::Isa::ALL {
        if !isa.is_supported() {
            continue;
        }
        let tier = Tier::new(isa).unwrap();
        for (ty, is_nano, hour) in [
            (MICRO, false, HOUR_US),
            (SqlType::TIMESTAMP_NANO, true, HOUR_NS),
        ] {
            let grid = GridSpec {
                is_nano,
                unit: b'h',
                stride: 1,
                clock: Clock::Ahead(0),
                origin: 0,
                first: nulls::LONG,
                end: nulls::LONG,
            };

            // 1. Strictly ascending (512 rows, 16 buckets): takes `find_runs` fast path.
            let asc: Vec<i64> = (0..512)
                .map(|i| (i / 32) * hour + (i % 32) * 1000)
                .collect();
            assert_runs_match_compute(ty, &grid, true, make_col(ty, &asc), asc.len(), tier, true);

            // 2. All-equal timestamps: takes `find_runs` fast path (1 run).
            let eq = vec![5 * hour + 42; 256];
            assert_runs_match_compute(ty, &grid, true, make_col(ty, &eq), eq.len(), tier, true);

            // 3. Intra-bucket raw dip (legal in FILL(LINEAR)): falls back from `find_runs`,
            //    and `compute` succeeds.
            let mut intra = asc.clone();
            intra[100] = intra[99] - 500; // still inside bucket 3
            assert_runs_match_compute(
                ty,
                &grid,
                true,
                make_col(ty, &intra),
                intra.len(),
                tier,
                false,
            );

            // 4. Strided (`identity_step = 2` and `identity_step = 0`) and indexed ascending columns.
            let strided_backing: Vec<i64> = (0..1024).map(|i| (i / 64) * hour + i * 100).collect();
            let strided_col = ColumnDesc { identity_step: 2, ..make_col(ty, &strided_backing) };
            assert_runs_match_compute(ty, &grid, true, strided_col, 512, tier, true);

            let const_col = ColumnDesc { identity_step: 0, ..make_col(ty, &asc) };
            assert_runs_match_compute(ty, &grid, true, const_col, 256, tier, true);

            let indices: Vec<i32> = (0..512i32).map(|i| i * 2).collect();
            let indexed_col = ColumnDesc {
                index: indices.as_ptr() as u64,
                ..make_col(ty, &strided_backing)
            };
            assert_runs_match_compute(ty, &grid, true, indexed_col, 512, tier, true);

            // 5. Cross-batch dip after `find_runs` succeeded on batch 1 must fail on batch 2.
            let key = KeySpec::new(&[(0, ty)], allocator).unwrap();
            let mut sampler = Sampler::new(ty, true, true, allocator).unwrap();
            sampler.lay(&grid).unwrap();
            let mut computed =
                unsafe { ComputedKey::new(Source::Sampler(&mut sampler), &key, tier, allocator) }
                    .unwrap();
            let col1 = make_col(ty, &asc);
            let in1 = GroupInput {
                columns: slice::from_ref(&col1),
                rows: asc.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            assert!(unsafe { computed.find_runs(&in1) }.unwrap() > 0);
            let earlier: Vec<i64> = (0..256).map(|i| (i / 32) * hour + i).collect();
            let col2 = make_col(ty, &earlier);
            let in2 = GroupInput {
                columns: slice::from_ref(&col2),
                rows: earlier.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            assert_eq!(unsafe { computed.find_runs(&in2) }.unwrap(), 0);
            let err = unsafe { computed.compute(&in2) }.unwrap_err();
            assert!(err.is_query());
            assert_eq!(err.message(), ORDER_ERR);

            // 6. NULL timestamp at start, middle, or end falls back and rejects when filled.
            for null_pos in [0, 128, 255] {
                let mut with_null: Vec<i64> = (0..256).map(|i| (i / 32) * hour + i * 100).collect();
                with_null[null_pos] = nulls::LONG;
                let mut s = Sampler::new(ty, true, true, allocator).unwrap();
                s.lay(&grid).unwrap();
                let mut c =
                    unsafe { ComputedKey::new(Source::Sampler(&mut s), &key, tier, allocator) }
                        .unwrap();
                let col_n = make_col(ty, &with_null);
                let in_n = GroupInput {
                    columns: slice::from_ref(&col_n),
                    rows: with_null.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                assert_eq!(unsafe { c.find_runs(&in_n) }.unwrap(), 0);
                let err = unsafe { c.compute(&in_n) }.unwrap_err();
                assert!(err.is_query());
                let expected_msg = if null_pos == 0 { NULL_ERR } else { ORDER_ERR };
                assert_eq!(err.message(), expected_msg, "null_pos={null_pos}");
            }
        }

        // 7. Calendar months and DST autumn fall-back timezone (`test/zone`, 30m stride).
        crate::kernel::expr::tests::time::register();
        let month_grid = GridSpec {
            is_nano: false,
            unit: b'M',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: nulls::LONG,
            end: nulls::LONG,
        };
        let month_ts: Vec<i64> = (0..512)
            .map(|i| 1_700_000_000_000_000i64 + i * 24 * HOUR_US)
            .collect();
        assert_runs_match_compute(
            MICRO,
            &month_grid,
            true,
            make_col(MICRO, &month_ts),
            month_ts.len(),
            tier,
            true,
        );

        let tz_grid = GridSpec {
            is_nano: false,
            unit: b'm',
            stride: 30,
            clock: Clock::Zone("test/zone"),
            origin: 0,
            first: nulls::LONG,
            end: nulls::LONG,
        };
        // 2024-10-27 00:00:00Z to ~05:00:00Z crosses the 01:00Z autumn DST fall-back in `test/zone`.
        let dst_start = 1_729_987_200_000_000i64;
        let dst_ts: Vec<i64> = (0..512).map(|i| dst_start + i * 35_000_000).collect();
        assert_runs_match_compute(
            MICRO,
            &tz_grid,
            true,
            make_col(MICRO, &dst_ts),
            dst_ts.len(),
            tier,
            true,
        );

        // 8a. Near-`i64::MAX` with `Clock::Ahead(+2h)` and `FROM 0` saturates monotonically in
        //     `shift_within_range`; `find_runs` matches `compute` on every row.
        let high_grid = GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(2 * HOUR_US),
            origin: 0,
            first: 0,
            end: nulls::LONG,
        };
        let mut high_ts: Vec<i64> = (0..256).map(|i| (i / 32) * HOUR_US + i * 1000).collect();
        high_ts[255] = i64::MAX - HOUR_US;
        assert_runs_match_compute(
            MICRO,
            &high_grid,
            true,
            make_col(MICRO, &high_ts),
            high_ts.len(),
            tier,
            true,
        );

        // 8b. Near-`i64::MIN + 1` with `Clock::Ahead(-2h)` and unbounded `first = LONG_NULL`
        //     underflows to `LONG_NULL`; `find_runs` falls back and `compute` rejects it.
        let low_grid = GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(-2 * HOUR_US),
            origin: 0,
            first: nulls::LONG,
            end: nulls::LONG,
        };
        let mut low_ts: Vec<i64> = (0..256).map(|i| (i / 32) * HOUR_US + i * 1000).collect();
        low_ts[0] = i64::MIN + 1;
        let key = KeySpec::new(&[(0, MICRO)], allocator).unwrap();
        let mut s = Sampler::new(MICRO, true, true, allocator).unwrap();
        s.lay(&low_grid).unwrap();
        let mut c =
            unsafe { ComputedKey::new(Source::Sampler(&mut s), &key, tier, allocator) }.unwrap();
        let col_low = make_col(MICRO, &low_ts);
        let in_low = GroupInput {
            columns: slice::from_ref(&col_low),
            rows: low_ts.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut s_ref = Sampler::new(MICRO, true, true, allocator).unwrap();
        s_ref.lay(&low_grid).unwrap();
        let mut c_ref =
            unsafe { ComputedKey::new(Source::Sampler(&mut s_ref), &key, tier, allocator) }
                .unwrap();
        let ref_err = unsafe { c_ref.compute(&in_low) }.unwrap_err();
        assert!(ref_err.is_query());
        match unsafe { c.find_runs(&in_low) } {
            Ok(0) => {
                let err = unsafe { c.compute(&in_low) }.unwrap_err();
                assert!(err.is_query());
                assert_eq!(err.message(), ref_err.message());
            }
            Err(err) => {
                assert!(err.is_query());
                assert_eq!(err.message(), ref_err.message());
            }
            Ok(count) => panic!("expected error or fallback, got {count} runs"),
        }
    }

    // 9. Keyed strict `StreamDriver` with a cell error in a non-timestamp key column (`add_apart`):
    //    `read(..., check_order = false)` must not advance `sampler.last` and cause a false
    //    ascending-order error when `add_apart` replays rows from row 0.
    {
        use crate::kernel::expr::errors::CellError;
        let spec = Arc::try_new_in(
            StreamSpec::new(&[(0, MICRO)], &[(1, SqlType::LONG)], &[], false, allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let grid = GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: nulls::LONG,
            end: nulls::LONG,
        };
        let mut sampler = Sampler::new(MICRO, true, true, allocator).unwrap();
        sampler.lay(&grid).unwrap();
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        unsafe { driver.sample_key(&mut sampler).unwrap() };
        driver.begin(0).unwrap();

        let ts: Vec<i64> = (0..256).map(|i| (i / 32) * HOUR_US + i * 100).collect();
        let keys: Vec<i64> = (0..256).map(|i| i % 4).collect();
        let cell_err = CellError {
            row: 100,
            kind: 1,
            position: 7,
            ..CellError::default()
        };
        let col_ts = make_col(MICRO, &ts);
        let col_key = ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: SqlType::LONG.code(),
            data: keys.as_ptr() as u64,
            data_size: size_of_val(keys.as_slice()) as u64,
            identity_step: 1,
            errors: (&cell_err as *const CellError) as u64,
            error_count: 1,
            ..ColumnDesc::default()
        };
        let cols = [col_ts, col_key];
        let input = GroupInput {
            columns: &cols,
            rows: ts.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut out = RowBatch::new(allocator);
        // Must report the cell error at position 7 (or drain complete buckets before it), NOT
        // a spurious ascending-order error from `add_apart` advancing `sampler.last`.
        let mut got_pos = None;
        loop {
            match unsafe { driver.push(&grouping, &input, &mut out) } {
                Ok(crate::kernel::progress::Progress::HasOutput) => {}
                Ok(crate::kernel::progress::Progress::NeedsInput) => break,
                Ok(crate::kernel::progress::Progress::Failed) => {
                    got_pos = out.failure().map(|f| f.position);
                    break;
                }
                Ok(other) => panic!("unexpected progress from push: {other:?}"),
                Err(e) => panic!("spurious kernel error instead of cell error: {e:?}"),
            }
        }
        if got_pos.is_none() {
            driver.end(None).unwrap();
            loop {
                match unsafe { driver.next(&grouping, &mut out) } {
                    Ok(crate::kernel::progress::Progress::HasOutput) => {}
                    Ok(crate::kernel::progress::Progress::NeedsInput) => break,
                    Ok(crate::kernel::progress::Progress::Failed) => {
                        got_pos = out.failure().map(|f| f.position);
                        break;
                    }
                    Ok(other) => panic!("unexpected progress from next: {other:?}"),
                    Err(e) => panic!("spurious kernel error instead of cell error: {e:?}"),
                }
            }
        }
        assert_eq!(got_pos, Some(7), "must propagate cell error at position 7");
    }
}

/// #11A: `CutRuns` covers short-bucket linear SIMD (`avg < 64`), 16-bucket anchor-grouped search
/// (`avg >= 64, count >= 4`), few-bucket fallback (`count < 4`), ASC & DESC order, irregular gaps,
/// empty buckets, extreme timestamps, and indexed/strided columns across all SIMD tiers.
#[test]
fn cut_runs_short_and_grouped_all_tiers() {
    use crate::kernel::simd::{Isa, Tier};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let key = KeySpec::new(&[(0, MICRO)], allocator).unwrap();
    let stride_us = 1_000_000i64; // 1s buckets

    for &isa in Isa::ALL {
        if !isa.is_supported() {
            continue;
        }
        let tier = Tier::new(isa).unwrap();

        for &(avg_per_bucket, total_rows, expect_runs) in &[
            (1usize, 50usize, false),
            (2, 128, false),
            (10, 400, true),
            (32, 1_024, true),
            (63, 1_260, true),
            (64, 1_536, true),
            (65, 1_600, true),
            (128, 2_560, true),
            (400, 4_000, true),
            (1_200, 2_400, true),
        ] {
            for desc in [false, true] {
                for indexed in [false, true] {
                    // Generate irregular ascending timestamps with occasional empty-bucket gaps.
                    let mut ts = Vec::with_capacity(total_rows);
                    let mut cur = 1_704_067_200_000_000i64;
                    let step = (stride_us / avg_per_bucket as i64).max(1);
                    for i in 0..total_rows {
                        if i > 0 && i % (avg_per_bucket * 5).max(7) == 0 {
                            cur += stride_us * 3; // skip 2 empty buckets
                        } else {
                            cur += rng.random_range(0..=(step * 2));
                        }
                        ts.push(cur);
                    }
                    if desc {
                        ts.reverse();
                    }
                    let indices: Vec<i32> = (0..total_rows as i32).collect();
                    let col = ColumnDesc {
                        layout: crate::kernel::expr::input::layout::FIXED,
                        ty: MICRO.code(),
                        data: ts.as_ptr() as u64,
                        data_size: size_of_val(ts.as_slice()) as u64,
                        index: if indexed { indices.as_ptr() as u64 } else { 0 },
                        identity_step: 1,
                        ..ColumnDesc::default()
                    };
                    let mut owner = floor_key("TIMESTAMP_FLOOR", "1s", &tas);
                    // SAFETY: `owner`, `ts`, `indices` outlive `computed`.
                    let mut computed =
                        unsafe { ComputedKey::new(owner.source(), &key, tier, allocator) }.unwrap();
                    let mut expected = Vec::with_capacity(total_rows);
                    for from in (0..total_rows).step_by(BATCH_ROWS) {
                        let mut moved = AcVec::new_in(allocator.clone());
                        let input = GroupInput {
                            columns: columns_from(slice::from_ref(&col), from, &mut moved).unwrap(),
                            rows: BATCH_ROWS.min(total_rows - from),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        };
                        let computed_col = unsafe { computed.compute(&input) }.unwrap();
                        expected.extend(read_words(&key, computed_col, input.rows, allocator));
                    }
                    let input = GroupInput {
                        columns: slice::from_ref(&col),
                        rows: total_rows,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    let count = unsafe { computed.find_runs(&input) }.unwrap();
                    if !expect_runs {
                        assert_eq!(count, 0, "isa={isa:?} avg={avg_per_bucket} desc={desc}");
                        continue;
                    }
                    assert!(count >= 1, "isa={isa:?} avg={avg_per_bucket} desc={desc}");
                    let found = computed.runs(0..count);
                    let starts: Vec<usize> =
                        found.runs.iter().map(|run| run.first as usize).collect();
                    assert_eq!(starts[0], 0);
                    let ends = starts[1..].iter().copied().chain([total_rows]);
                    let keys = read_words(&key, found.keys, count, allocator);
                    let mut actual = Vec::with_capacity(total_rows);
                    for ((&s, e), word) in starts.iter().zip(ends).zip(keys) {
                        assert!(s < e, "empty run in CutRuns");
                        actual.extend((s..e).map(|_| word));
                    }
                    assert_eq!(
                        actual, expected,
                        "isa={isa:?} avg={avg_per_bucket} rows={total_rows} desc={desc} indexed={indexed}"
                    );
                }
            }
        }

        // Extreme timestamps near i64::MIN+1, crossing 0, and near i64::MAX (tests overflow-free
        // order_u64 diff in `CutRuns` with >= 128 rows and ~16 rows/bucket).
        for base in [i64::MIN + 1_000_000_000, -8_000_000, i64::MAX - 20_000_000] {
            let extreme: Vec<i64> = (0..256i64).map(|i| base + i * 62_500).collect();
            let col = ColumnDesc {
                layout: crate::kernel::expr::input::layout::FIXED,
                ty: MICRO.code(),
                data: extreme.as_ptr() as u64,
                data_size: size_of_val(extreme.as_slice()) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let mut owner = floor_key("TIMESTAMP_FLOOR", "1s", &tas);
            let mut computed =
                unsafe { ComputedKey::new(owner.source(), &key, tier, allocator) }.unwrap();
            let input = GroupInput {
                columns: slice::from_ref(&col),
                rows: extreme.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            let expected_col = unsafe { computed.compute(&input) }.unwrap();
            let expected = read_words(&key, expected_col, extreme.len(), allocator);
            let count = unsafe { computed.find_runs(&input) }.unwrap();
            assert!(count >= 1, "extreme base={base} on {isa:?}");
            let found = computed.runs(0..count);
            let starts: Vec<usize> = found.runs.iter().map(|run| run.first as usize).collect();
            let ends = starts[1..].iter().copied().chain([extreme.len()]);
            let keys = read_words(&key, found.keys, count, allocator);
            let mut actual = Vec::with_capacity(extreme.len());
            for ((&s, e), word) in starts.iter().zip(ends).zip(keys) {
                actual.extend((s..e).map(|_| word));
            }
            assert_eq!(
                actual, expected,
                "extreme timestamps base={base} on {isa:?}"
            );
        }
    }
}
