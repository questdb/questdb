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

//! The rounds of a sort of many rows: their order whatever the keys, and what is left of a sort
//! that has little memory, or that ends halfway.

use crate::allocator::TestAllocatorState;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::breach_everywhere;
use crate::kernel::sort::driver::{Limit, Refs};
use crate::kernel::sort::encode::Input;
use crate::kernel::sort::in_place::SORTED_ROWS;
use crate::kernel::sort::keys::SortKeys;
use crate::kernel::sort::tests::{
    check, finish, in_threads, rank_rest, read, shared, Key, Order, Query,
};
use crate::kernel::sort::{Output, Sort, MAX_SMALL_ROWS, PIECES_PER_WORKER};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::BTreeSet;
use std::ptr::null;
use std::sync::Mutex;

const ROWS: usize = 20 * MAX_SMALL_ROWS;

/// The values of columns that a sample may tell little of. The smallest is NULL.
fn shapes(rng: &mut StdRng, rows: usize) -> Vec<(&'static str, Vec<i64>)> {
    let mut of = |value: &dyn Fn(&mut StdRng, i64) -> i64| -> Vec<i64> {
        (0..rows as i64).map(|row| value(rng, row)).collect()
    };
    let null = i64::MIN;
    let block = rows as i64 / 3..rows as i64 / 2;
    vec![
        ("random", of(&|rng, _| rng.random())),
        ("equal", of(&|_, _| 7)),
        ("null", of(&|_, _| null)),
        (
            "half null",
            of(&|rng, row| if row % 2 == 0 { null } else { rng.random() }),
        ),
        ("few", of(&|rng, _| rng.random_range(0..5) * 1_000)),
        ("hundreds", of(&|rng, _| rng.random_range(0..300))),
        ("rising", of(&|_, row| row / 3)),
        ("falling", of(&|_, row| -row)),
        ("falling with ties", of(&|_, row| -row / 40)),
        ("stretches", of(&|_, row| row % (rows as i64 / 5 + 1))),
        (
            "a block of one key",
            of(&|rng, row| match block.contains(&row) {
                true => 1 << 40,
                false => rng.random_range(0..1 << 41),
            }),
        ),
        (
            "few far apart",
            of(&|rng, row| match row % 997 {
                0 => rng.random(),
                _ => rng.random_range(0..1_000),
            }),
        ),
        (
            "the ends",
            of(&|rng, _| match rng.random_range(0..4) {
                0 => null + rng.random_range(0..3),
                1 => i64::MAX - rng.random_range(0..3),
                _ => rng.random_range(-2..3),
            }),
        ),
        ("powers", of(&|rng, _| 1 << rng.random_range(0..63))),
    ]
}

fn text_of(value: i64) -> Option<String> {
    let prefix = ["", "https://example.com/", "ab"][value.unsigned_abs() as usize % 3];
    (value != i64::MIN).then(|| format!("{prefix}{value}"))
}

#[test]
fn rows_of_any_keys_sort_in_ranges() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for (name, values) in shapes(&mut rng, ROWS) {
        let order = Order::default();
        let longs = || Key::longs(&values, order);
        let texts: Vec<_> = values.iter().map(|&value| text_of(value)).collect();
        let ty = [SqlType::VARCHAR, SqlType::STRING][rng.random_range(0..2)];
        let text = || Key::text(&texts, ty, false, order);
        for keys in [vec![longs()], vec![text()], vec![longs(), text()]] {
            println!("{name}, {} keys", keys.len());
            let query = Query::new(keys, ROWS);
            let from = rng.random_range(0..ROWS);
            let to = ROWS.min(from + rng.random_range(0..3 * MAX_SMALL_ROWS));
            check(&query, 300, 1, 0, ROWS);
            check(&query, 170, 4, 0, ROWS);
            check(&query, 1_000, 3, from, to);
        }
    }
}

#[test]
fn symbols_get_their_ranks_as_they_go_to_their_ranges() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for count in [1, 3, 500, 40_000] {
        let key = Key::symbols(&mut rng, count, true, Order::default(), ROWS);
        let query = Query::new(vec![key], ROWS);
        check(&query, 250, 3, 0, ROWS);
        check(&query, 250, 1, 5, 60);
    }
}

/// A sort of the rows of the query, which `drivers` drivers took in turns, `batch` at a time, and
/// its keys.
fn pushed(
    query: &Query,
    tas: &TestAllocatorState,
    drivers: usize,
    batch: usize,
) -> (Sort, SortKeys) {
    let mut keys = query.sort_keys(&tas.allocator());
    // some keys need their ranks before their first row
    query.rank(&mut keys, 0);
    let sort = Sort::new(tas.allocator(), &keys, drivers, Limit::NONE, 0).unwrap();
    for (at, lo) in (0..query.rows).step_by(batch).enumerate() {
        let hi = (lo + batch).min(query.rows);
        query.push(&sort, &keys, at % drivers, lo, hi, Refs::Rows(lo as u64));
    }
    rank_rest(query, &sort, &mut keys);
    (sort, keys)
}

fn random_longs(rng: &mut StdRng) -> (Query, Vec<u64>) {
    let values: Vec<i64> = (0..ROWS).map(|_| rng.random_range(0..9_999)).collect();
    let query = Query::new(vec![Key::longs(&values, Order::default())], ROWS);
    let sorted = query.sorted((0..ROWS).collect());
    (query, sorted.iter().map(|&row| row as u64).collect())
}

#[test]
fn less_memory_has_fewer_calls_at_a_time() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let (query, expected) = random_longs(&mut rng);
    check_little_memory(&query, &expected, 250);
    // the rounds of a sort without memory begin with the ranks of the symbols
    let symbols = Key::symbols(&mut rng, 3_000, true, Order::default(), ROWS);
    // the drivers alternate all the time within the rows of a key
    let values: Vec<i64> = (0..ROWS).map(|_| rng.random_range(0..8)).collect();
    let few = Key::longs(&values, Order::default());
    for (key, batch) in [(symbols, 250), (few, 2)] {
        let query = Query::new(vec![key], ROWS);
        let sorted = query.sorted((0..ROWS).collect());
        let expected: Vec<u64> = sorted.iter().map(|&row| row as u64).collect();
        check_little_memory(&query, &expected, batch);
    }
}

/// Sorts the query, which four drivers took in turns, `batch` rows at a time, on as many threads
/// with more and more memory.
fn check_little_memory(query: &Query, expected: &[u64], batch: usize) {
    let threads = 4;
    let mut seen = BTreeSet::new();
    for free in (0..200).map(|step| step * 2_000) {
        let tas = TestAllocatorState::new();
        let (mut sort, keys) = pushed(query, &tas, threads, batch);
        let used = tas.rss_mem_used();
        tas.set_mem_rss_limit(used + free);
        let mut rounds = vec![];
        let mut sorted = || -> KernelResult<()> {
            let mut calls = sort.begin(&keys, 0..ROWS, threads, Output::Anywhere)?;
            while calls > 0 {
                rounds.push(calls);
                let failed = Mutex::new(None);
                // SAFETY: each call has a number of its own.
                in_threads(threads, calls, |_, call| unsafe {
                    if let Err(error) = shared(&sort).run(&keys, call) {
                        *failed.lock().unwrap() = Some(error);
                    }
                });
                failed.into_inner().unwrap().map_or(Ok(()), Err)?;
                calls = sort.next_round()?;
            }
            sort.finish().map(drop)
        };
        match sorted() {
            Ok(()) => {
                assert!(read(&sort, null(), ROWS, Output::Anywhere) == expected);
                // the entries, or the references alone
                let has_array = tas.rss_mem_used() < ROWS * 16;
                let most = rounds.iter().skip(1).max();
                seen.insert((most.copied().unwrap_or(0).min(threads), has_array));
                if free < 10_000 {
                    // no pieces, but steps of one call each
                    assert!(
                        most == Some(&1) && rounds.len() > ROWS / SORTED_ROWS,
                        "{rounds:?}"
                    );
                }
            }
            // what the sort does without memory for rows lists a few dozens of chunks
            Err(error) => {
                assert!(error.is_out_of_memory(), "{}", error.message());
                assert!(free < 8_000, "{free}: {}", error.message());
            }
        }
        drop((sort, keys));
        assert_eq!(tas.rss_mem_used(), 0);
    }
    // one call at a time, some, one for each thread, and then with an array of the references
    assert_eq!(
        Vec::from_iter(seen),
        [(1, false), (2, false), (4, false), (4, true)]
    );
}

#[test]
fn memory_runs_out_anywhere_in_a_sort() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 3 * MAX_SMALL_ROWS;
    let texts: Vec<_> = (0..rows)
        .map(|_| text_of(rng.random_range(0..900)))
        .collect();
    let query = Query::new(
        vec![Key::text(&texts, SqlType::VARCHAR, false, Order::default())],
        rows,
    );
    let expected = query.sorted((0..rows).collect());
    let expected: Vec<u64> = expected.iter().map(|&row| row as u64).collect();
    for output in [
        Output::Ints,
        Output::Longs,
        Output::Anywhere,
        Output::WithKeys,
    ] {
        breach_everywhere(|tas| {
            let descs = [query.keys[0].key_desc(0)];
            let keys = SortKeys::new(tas.allocator(), &descs, false)?;
            let mut sort = Sort::new(tas.allocator(), &keys, 2, Limit::NONE, 0)?;
            let columns = query.columns();
            for (at, from) in (0..rows).step_by(256).enumerate() {
                let input = Input {
                    columns: &columns,
                    batch_rows: rows,
                    from,
                    rows: 256,
                    ordinals: None,
                    ids: None,
                    id_base: 0,
                };
                // SAFETY: the columns are those of the query, and one thread pushes.
                unsafe { sort.push(&keys, at % 2, &input, Refs::Rows(0)) }?;
            }
            sort.mark_peers(&keys, &[1])?;
            let order = sort.order(&keys, 0..rows, output)?;
            assert!(read(&sort, order, rows, output) == expected);
            Ok(())
        });
    }
}

#[test]
fn a_sort_that_ends_halfway_frees_its_memory() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let (query, expected) = random_longs(&mut rng);
    for output in [Output::Longs, Output::Anywhere, Output::WithKeys] {
        let mut ends = 0;
        loop {
            let tas = TestAllocatorState::new();
            let (mut sort, keys) = pushed(&query, &tas, 3, 250);
            let mut calls = sort.begin(&keys, 0..ROWS, 3, output).unwrap();
            let mut left = ends;
            while calls > 0 && left > 0 {
                for call in 0..calls.min(left) {
                    // SAFETY: one thread makes all calls.
                    unsafe { sort.run(&keys, call) }.unwrap();
                }
                left = left.saturating_sub(calls);
                if left > 0 {
                    calls = sort.next_round().unwrap();
                }
            }
            let is_sorted = calls == 0;
            if ends % 2 == 0 {
                // the sort goes on with other rows, as if it were new
                sort.clear();
                for lo in (0..ROWS).step_by(250) {
                    let hi = (lo + 250).min(ROWS);
                    query.push(&sort, &keys, 1, lo, hi, Refs::Rows(lo as u64));
                }
                assert!(finish(&mut sort, &keys, 0..ROWS, 2, output) == expected);
            }
            drop((sort, keys));
            assert_eq!(tas.rss_mem_used(), 0);
            if is_sorted {
                break;
            }
            ends += 1;
        }
        assert!(ends > 2 * 3 * PIECES_PER_WORKER, "{ends}");
    }
}
