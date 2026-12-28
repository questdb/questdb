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

//! A query that reaches its memory limit in the middle of a GROUP BY.

use super::hash::{Way, SMALL};
use super::stream::{ordered_keys, random_morsels};
use super::*;
use crate::kernel::test_seed;
use rand::SeedableRng;

#[test]
fn a_breach_in_a_hash_group_by_leaves_nothing_behind() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in [SqlType::SYMBOL, SqlType::VARCHAR] {
        let keys = random_keys(&[ty], 4_000, 2_500, false, &mut rng);
        let case = Case::new(&[ty], keys, &ALL_CALLS, &mut rng);
        for drivers in [1, 2] {
            let way = Way {
                drivers,
                has_threads: false,
                expected_groups: 0,
                limits: SMALL,
            };
            let seed = rng.random();
            breach_everywhere(|tas| {
                let mut rng = StdRng::seed_from_u64(seed);
                case.group(way, &mut rng, tas).map(|_| ())
            });
        }
    }
}

#[test]
fn a_breach_in_a_stream_group_by_leaves_nothing_behind() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let types = [SqlType::VARCHAR, SqlType::VARCHAR];
    for ordered in [1, 2] {
        let keys = ordered_keys(&types, ordered, 3_000, 700, 20, &mut rng);
        let case = Case::new(&types, keys, &ALL_CALLS, &mut rng);
        let morsels = random_morsels(3_000, 6, &mut rng);
        let seed = rng.random();
        breach_everywhere(|tas| {
            let mut rng = StdRng::seed_from_u64(seed);
            case.stream(ordered, &morsels, 2, false, &mut rng, tas)
                .map(|_| ())
        });
    }
}
