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

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI32, AtomicUsize};
use std::sync::Barrier;
use std::thread;

fn bytes(text: &str) -> Vec<u8> {
    text.encode_utf16().flat_map(u16::to_le_bytes).collect()
}

/// The text of `key` as a reader of the directory sees it.
fn text(dictionary: &Dictionary, key: i32) -> Option<Vec<u8>> {
    let address = dictionary.directory().text_address(key);
    if address == 0 {
        return None;
    }
    // SAFETY: the address is that of a length and as many units.
    unsafe {
        let len = (address as *const i32).read_unaligned();
        let units = (address as *const u8).add(4);
        Some(std::slice::from_raw_parts(units, len as usize * 2).to_vec())
    }
}

/// The texts of every shape a SYMBOL can have.
fn odd_texts() -> Vec<Vec<u8>> {
    let mut texts: Vec<Vec<u8>> = [
        "",
        "a",
        "\u{0}",
        "\u{0}\u{0}",
        "\u{e9}\u{444}\u{20ac}",
        "\u{1f600}",
        "\u{10ffff}\u{1f600}a",
        "\u{ffff}",
        "null",
    ]
    .iter()
    .map(|text| bytes(text))
    .collect();
    // half of a surrogate pair
    texts.push(0xD83Du16.to_le_bytes().to_vec());
    for len in [15, 16, 17, 511, 512, 513, 100_000, 1 << 20] {
        texts.push(bytes(&"x".repeat(len)));
        texts.push(bytes(&format!("{}y", "x".repeat(len - 1))));
    }
    texts
}

#[test]
fn a_text_keeps_its_key_and_a_key_its_text() {
    let tas = TestAllocatorState::new();
    {
        let dictionary = Dictionary::new(&tas.allocator()).unwrap();
        let mut interner = Interner::new(dictionary.clone());
        let mut texts = odd_texts();
        texts.extend((0..20_000).map(|i| bytes(&format!("text {i}"))));
        for _ in 0..2 {
            for (key, units) in texts.iter().enumerate() {
                // one thread hands out the keys in order
                assert_eq!(interner.intern(units).unwrap(), key as i32);
            }
        }
        for (key, units) in texts.iter().enumerate() {
            assert_eq!(text(&dictionary, key as i32).as_ref(), Some(units), "{key}");
        }
        let count = dictionary.directory().count() as usize;
        assert_eq!(count, texts.len().next_multiple_of(KEY_BLOCK as usize));
        for key in (texts.len() as i32..count as i32 + 5).chain([-1, NULL_KEY, i32::MAX]) {
            assert_eq!(text(&dictionary, key), None, "{key}");
        }
        assert!(dictionary.root().len() > 1 << FIRST_TABLE_BITS);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn a_batch_gets_the_keys_of_its_texts() {
    let tas = TestAllocatorState::new();
    let mut rnd = StdRng::seed_from_u64(test_seed());
    let dictionary = Dictionary::new(&tas.allocator()).unwrap();
    let mut interner = Interner::new(dictionary.clone());
    let distinct = [
        odd_texts(),
        (0..3_000).map(|i| bytes(&i.to_string())).collect(),
    ]
    .concat();
    let mut known: HashMap<&[u8], i32> = HashMap::new();
    for rows in [0, 1, 63, 64, 65, 1_000, 10_000] {
        let texts: Vec<Option<&[u8]>> = (0..rows)
            .map(|_| {
                (rnd.random_range(0..10) > 0)
                    .then(|| distinct[rnd.random_range(0..distinct.len())].as_slice())
            })
            .collect();
        let mut keys = vec![7; rows];
        interner.intern_all(&texts, &mut keys).unwrap();
        for (units, key) in texts.iter().zip(keys) {
            match units {
                None => assert_eq!(key, NULL_KEY),
                Some(units) => {
                    assert_eq!(*known.entry(units).or_insert(key), key);
                    assert_eq!(text(&dictionary, key).as_deref(), Some(*units));
                }
            }
        }
    }
    assert_eq!(known.values().collect::<HashSet<_>>().len(), known.len());
}

/// The lengths of a group choose the words by which the next one is read: groups of
/// short, middling and long texts by turns, in the first table and in a grown one.
#[test]
fn every_group_gets_its_keys_whatever_the_lengths_before_it() {
    let tas = TestAllocatorState::new();
    let mut rnd = StdRng::seed_from_u64(test_seed());
    for (distinct, is_small) in [(3, true), (2_000, false)] {
        let dictionary = Dictionary::new(&tas.allocator()).unwrap();
        let mut interner = Interner::new(dictionary.clone());
        let mut known: HashMap<Vec<u8>, i32> = HashMap::new();
        for _ in 0..200 {
            let units = [0..=1, 2..=8, 4..=8, 4..=16, 17..=40][rnd.random_range(0..5)].clone();
            let texts: Vec<Vec<u8>> = (0..GROUP)
                .map(|_| {
                    let len = rnd.random_range(units.clone());
                    let number = rnd.random_range(0..distinct).to_string();
                    let text = number.chars().chain(('a'..='z').cycle()).take(len);
                    bytes(&text.collect::<String>())
                })
                .collect();
            let group: Vec<Option<&[u8]>> = texts.iter().map(|text| Some(&text[..])).collect();
            let mut keys = [0; GROUP];
            interner.intern_all(&group, &mut keys).unwrap();
            for (units, key) in texts.into_iter().zip(keys) {
                assert_eq!(text(&dictionary, key).as_ref(), Some(&units));
                assert_eq!(*known.entry(units).or_insert(key), key);
            }
        }
        assert_eq!(
            dictionary.root().is_small(),
            is_small,
            "{} texts",
            known.len()
        );
    }
}

/// Runs `threads` threads that intern the texts `texts` gives them, in batches, and
/// checks that all agree on one key per text and one text per key.
fn race(threads: usize, texts: impl Fn(usize, &mut StdRng) -> Vec<u64> + Sync, seed: u64) {
    let tas = TestAllocatorState::new();
    {
        let dictionary = Dictionary::new(&tas.allocator()).unwrap();
        let barrier = Barrier::new(threads);
        let results: Vec<Vec<(u64, i32)>> = thread::scope(|scope| {
            let running: Vec<_> = (0..threads)
                .map(|thread| {
                    let (dictionary, barrier, texts) = (&dictionary, &barrier, &texts);
                    scope.spawn(move || {
                        let mut rnd = StdRng::seed_from_u64(seed ^ thread as u64);
                        let numbers = texts(thread, &mut rnd);
                        let units: Vec<Vec<u8>> =
                            numbers.iter().map(|n| bytes(&format!("s{n}"))).collect();
                        let mut interner = Interner::new(dictionary.clone());
                        let mut keys = vec![0; numbers.len()];
                        barrier.wait();
                        for (texts, keys) in units.chunks(777).zip(keys.chunks_mut(777)) {
                            let texts: Vec<_> = texts.iter().map(|t| Some(t.as_slice())).collect();
                            interner.intern_all(&texts, keys).unwrap();
                            // the texts are there for whoever has the key
                            for (units, &key) in texts.iter().zip(&*keys) {
                                assert_eq!(text(dictionary, key).as_deref(), *units);
                            }
                        }
                        numbers.into_iter().zip(keys).collect()
                    })
                })
                .collect();
            running.into_iter().map(|t| t.join().unwrap()).collect()
        });
        let mut keys: HashMap<u64, i32> = HashMap::new();
        for (number, key) in results.into_iter().flatten() {
            assert_eq!(*keys.entry(number).or_insert(key), key, "s{number}");
        }
        let distinct: HashSet<i32> = keys.values().copied().collect();
        assert_eq!(distinct.len(), keys.len());
        for (number, key) in &keys {
            assert_eq!(text(&dictionary, *key), Some(bytes(&format!("s{number}"))));
        }
        // every key with a text that no value has is one whose thread came too late
        let used = (0..dictionary.directory().count() as i32)
            .filter(|&key| text(&dictionary, key).is_some())
            .count();
        assert!(used >= keys.len());
        let mut tables = 1;
        // SAFETY: the dictionary has a first table.
        let mut table = unsafe { dictionary.first.as_ref() };
        while let Some(next) = table.next() {
            table = next;
            tables += 1;
        }
        println!(
            "{} texts, {used} keys used of {}, {tables} tables",
            keys.len(),
            dictionary.directory().count()
        );
        assert!(keys.len() < 5_000 || tables > 2);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn threads_agree_on_equal_texts_in_the_same_order() {
    let seed = test_seed();
    for _ in 0..5 {
        race(8, |_, _| (0..50_000).collect(), seed);
    }
}

#[test]
fn threads_agree_on_equal_texts_in_any_order() {
    let texts = |_: usize, rnd: &mut StdRng| {
        let mut texts: Vec<u64> = (0..100_000).collect();
        texts.shuffle(rnd);
        texts
    };
    race(8, texts, test_seed());
    // more threads than cores, which stall where the system stops them
    race(48, texts, test_seed());
}

#[test]
fn threads_add_texts_of_their_own() {
    race(
        8,
        |thread, _| {
            let first = thread as u64 * 60_000;
            (first..first + 60_000).collect()
        },
        test_seed(),
    );
}

/// Threads that get the keys of a batch read their texts, and those of the batches
/// before, while the thread that added them goes on and the table and the directory grow.
#[test]
fn threads_read_the_texts_of_keys_while_another_adds() {
    let tas = TestAllocatorState::new();
    let seed = test_seed();
    {
        let dictionary = Dictionary::new(&tas.allocator()).unwrap();
        let units: Vec<Vec<u8>> = (0..200_000).map(|i| bytes(&format!("s{i}"))).collect();
        let keys: Vec<AtomicI32> = units.iter().map(|_| AtomicI32::new(NULL_KEY)).collect();
        // the texts whose keys the other threads may read
        let count = AtomicUsize::new(0);
        thread::scope(|scope| {
            for reader in 0..4 {
                let (dictionary, units, keys, count) = (&dictionary, &units, &keys, &count);
                scope.spawn(move || {
                    let mut rnd = StdRng::seed_from_u64(seed ^ reader);
                    let mut seen = 0;
                    while seen < units.len() {
                        let now = count.load(Ordering::Acquire);
                        let earlier = (0..seen.min(100)).map(|_| rnd.random_range(0..seen));
                        for i in earlier.collect::<Vec<_>>().into_iter().chain(seen..now) {
                            let key = keys[i].load(Ordering::Relaxed);
                            assert_eq!(text(dictionary, key).as_ref(), Some(&units[i]), "{i}");
                        }
                        seen = now;
                    }
                });
            }
            let mut interner = Interner::new(dictionary.clone());
            let mut batch = [0; 500];
            for (chunk, units) in units.chunks(batch.len()).enumerate() {
                let texts: Vec<_> = units.iter().map(|units| Some(&units[..])).collect();
                interner.intern_all(&texts, &mut batch).unwrap();
                let first = chunk * batch.len();
                for (to, key) in keys[first..].iter().zip(batch) {
                    to.store(key, Ordering::Relaxed);
                }
                count.store(first + batch.len(), Ordering::Release);
            }
        });
        assert!(dictionary.root().len() >= units.len());
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn threads_agree_on_few_texts_in_a_young_dictionary() {
    let seed = test_seed();
    for round in 0..200 {
        race(
            16,
            |_, rnd| (0..500).map(|_| rnd.random_range(0..700)).collect(),
            seed.wrapping_add(round),
        );
    }
}

/// Interns `units` as a thread does that has been stalling since the root was
/// `table`: it searches from there and puts its entry where the search ends.
fn intern_late(dictionary: &Dictionary, table: &Table, units: &[u8], key: i32) -> i32 {
    let hash = hash_text::<4, 4>(units);
    let mut room = Room::new();
    let entry = room
        .write(hash, key, units, &dictionary.chunks, &dictionary.allocator)
        .unwrap();
    let mut table = table;
    loop {
        match dictionary.search(table, hash, units).unwrap() {
            Ok(key) => return key,
            Err((found, at)) => {
                if found.put(at, hash, entry) {
                    return key;
                }
                table = found;
            }
        }
    }
}

#[test]
fn a_thread_that_stalls_finds_the_keys_of_the_others() {
    let tas = TestAllocatorState::new();
    let dictionary = Dictionary::new(&tas.allocator()).unwrap();
    let mut interner = Interner::new(dictionary.clone());
    // SAFETY: the dictionary has a first table.
    let old = unsafe { dictionary.first.as_ref() };
    let units = bytes("late");
    let hash = hash_text::<4, 4>(&units);
    let Search::Empty(at) = old.search(hash, &units) else {
        panic!("the table is empty");
    };
    // a thread stalls with a slot it found empty, and one with a block it took
    old.abandon_block();
    let key = interner.intern(&units).unwrap();
    let texts: Vec<_> = (0..20_000).map(|i| bytes(&format!("s{i}"))).collect();
    for (at, units) in texts.iter().enumerate() {
        assert_eq!(interner.intern(units).unwrap(), at as i32 + 1);
    }
    assert!(!std::ptr::eq(old, dictionary.root()));
    // the slot is taken, whoever took it
    assert!(!old.put(at, hash, std::ptr::null()));
    assert_eq!(intern_late(&dictionary, old, &units, -7), key);
    for (at, units) in texts.iter().enumerate() {
        assert_eq!(intern_late(&dictionary, old, units, -7), at as i32 + 1);
    }
    // a text that nobody had yet goes through all tables, and all threads find it
    let units = bytes("later");
    assert_eq!(intern_late(&dictionary, old, &units, 1_000_000), 1_000_000);
    assert_eq!(interner.intern(&units).unwrap(), 1_000_000);
    // the thread with the block wakes and moves it once more
    let next = old.next().unwrap();
    assert!(old.help_move(next));
    for (at, units) in texts.iter().enumerate() {
        assert_eq!(interner.intern(units).unwrap(), at as i32 + 1);
    }
}

#[test]
fn an_insert_during_a_move_is_found_from_every_table() {
    let tas = TestAllocatorState::new();
    let dictionary = Dictionary::new(&tas.allocator()).unwrap();
    let mut interner = Interner::new(dictionary.clone());
    // the second table, of 4 blocks, with room for all texts of the test
    let count = 600;
    let new_count = 400;
    for i in 0..count {
        interner.intern(&bytes(&format!("s{i}"))).unwrap();
    }
    let old = dictionary.root();
    assert_eq!(old.len(), 4 << FIRST_TABLE_BITS);
    // half of the slots move
    let next = old.grow(&dictionary.allocator).unwrap();
    assert!(!old.help_move(next));
    assert!(!old.help_move(next));
    // new texts go into the old table where it is not frozen, and else into the next
    let mut in_old = 0;
    for i in 0..new_count {
        let units = bytes(&format!("n{i}"));
        let key = interner.intern(&units).unwrap();
        in_old += matches!(
            old.search(hash_text::<4, 4>(&units), &units),
            Search::Found(_)
        ) as usize;
        assert_eq!(intern_late(&dictionary, old, &units, -7), key);
    }
    assert!((100..300).contains(&in_old), "{in_old}");
    // the rest moves, and the next table alone has every text
    while !old.help_move(next) {}
    for i in 0..count {
        let units = bytes(&format!("s{i}"));
        let key = interner.intern(&units).unwrap();
        assert_eq!(key, i);
        assert_eq!(intern_late(&dictionary, next, &units, -7), key);
    }
    for i in 0..new_count {
        let units = bytes(&format!("n{i}"));
        let key = interner.intern(&units).unwrap();
        assert_eq!(key, count + i);
        assert_eq!(intern_late(&dictionary, next, &units, -7), key);
    }
}

#[test]
fn the_memory_limit_ends_an_insert_and_leaves_the_dictionary_readable() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let before = tas.rss_mem_used();
    {
        tas.set_tracker_limit(1 << 20);
        let dictionary = Dictionary::new(&tas.allocator()).unwrap();
        let mut interner = Interner::new(dictionary.clone());
        let mut count = 0;
        let error = loop {
            match interner.intern(&bytes(&format!("s{count}"))) {
                Ok(key) => assert_eq!(key, count),
                Err(error) => break error,
            }
            count += 1;
        };
        assert!(error.is_out_of_memory(), "{error}");
        assert!(count > 5_000, "{count}");
        assert!(tas.tracker_used() <= 1 << 20);
        for key in 0..count {
            assert_eq!(interner.intern(&bytes(&format!("s{key}"))).unwrap(), key);
        }
    }
    assert_eq!(tas.rss_mem_used(), before);
    assert_eq!(tas.tracker_used(), 0);
    // no memory for the first table, or for the dictionary itself
    for limit in [16, 8 << 10, 8_400] {
        tas.set_tracker_limit(limit);
        assert!(Dictionary::new(&tas.allocator()).is_err(), "{limit}");
        assert_eq!(tas.tracker_used(), 0);
    }
}

#[test]
fn help_move_returns_true_immediately_when_last_block_finishes() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    // 1-block initial table: the very first `help_move` moves block 0 and completes the move.
    let single = Table::new(FIRST_TABLE_BITS, &allocator).unwrap();
    let next1 = single.grow(&allocator).unwrap();
    assert!(single.help_move(next1));
    // SAFETY: `single` owns its linked `next` chain until freed.
    unsafe { Table::free(Box::into_raw_with_allocator(single).0, &allocator) };

    // 4-block table: calls 1..=3 return false, call 4 immediately returns true (`moved == blocks`).
    let four = Table::new(FIRST_TABLE_BITS + 2, &allocator).unwrap();
    let next4 = four.grow(&allocator).unwrap();
    assert!(!four.help_move(next4));
    assert!(!four.help_move(next4));
    assert!(!four.help_move(next4));
    assert!(four.help_move(next4));
    // SAFETY: `four` owns its linked `next` chain until freed.
    unsafe { Table::free(Box::into_raw_with_allocator(four).0, &allocator) };
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}
