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

//! The order of the conjuncts of a filter, from times that a model gives: what
//! a conjunct costs a row, and the rows it keeps.

use crate::allocator::TestAllocatorState;
use crate::kernel::expr::adaptive::{Adaptive, Traits};

const ROWS: f64 = 2048.0;
/// More batches than a round of three conjuncts takes, with the longest rest
/// before it.
const LONG: usize = 4096;

/// A conjunct whose costs and rows depend on nothing but itself.
#[derive(Copy, Clone)]
struct Model {
    cost: f64,
    share: f64,
    traits: Traits,
}

const HEAVY: Traits = Traits { is_movable: true, is_narrowing: true, width: 8 };
const LIGHT: Traits = Traits { is_movable: true, is_narrowing: false, width: 4 };
const FIXED: Traits = Traits { is_movable: false, is_narrowing: true, width: 8 };

fn model(cost: f64, share: f64, traits: Traits) -> Model {
    Model { cost, share, traits }
}

struct Run {
    adaptive: Adaptive,
    /// The batches that read the clock.
    timed: usize,
    /// The orders the batches had, each once for every change.
    orders: Vec<Vec<u16>>,
}

impl Run {
    fn new(models: &[Model], tas: &TestAllocatorState) -> Self {
        let traits: Vec<Traits> = models.iter().map(|m| m.traits).collect();
        let adaptive = Adaptive::new(traits.iter().copied(), &tas.allocator()).unwrap();
        let orders = vec![adaptive.order().to_vec()];
        Self { adaptive, timed: 0, orders }
    }

    fn order(&self) -> &[u16] {
        self.orders.last().unwrap()
    }

    /// Runs `batches` batches, in which `share` tells which part of the rows that
    /// the conjuncts of a list keep the next one keeps.
    fn run_with(
        &mut self,
        batches: usize,
        models: &[Model],
        skipped: u64,
        share: impl Fn(&[u16], u16) -> f64,
    ) {
        let mut was_timed = false;
        for _ in 0..batches {
            let timed = self.adaptive.next(skipped);
            assert!(
                !(was_timed && timed.is_some()),
                "two batches in a row read the clock"
            );
            was_timed = timed.is_some();
            self.timed += was_timed as usize;
            let order = self.adaptive.order().to_vec();
            if order != self.order() {
                self.orders.push(order.clone());
            }
            let (mut evaluated, mut kept) = (ROWS, ROWS);
            let mut before = Vec::new();
            for (place, &at) in order.iter().enumerate() {
                if skipped >> at & 1 != 0 {
                    assert_ne!(timed, Some(place), "a conjunct no batch evaluates is timed");
                    continue;
                }
                let Model { cost, traits, .. } = models[at as usize];
                if traits.is_narrowing {
                    evaluated = kept;
                }
                let part = share(&before, at);
                if timed == Some(place) {
                    // a filter times a conjunct that no row reaches on a few rows
                    let evaluated = if evaluated < 1.0 { 64.0 } else { evaluated };
                    let nanos = 64.0 + cost * evaluated;
                    let left = evaluated * part;
                    self.adaptive
                        .record(evaluated as usize, left as usize, nanos as u64);
                }
                kept *= part;
                before.push(at);
            }
        }
    }

    fn run(&mut self, batches: usize, models: &[Model]) {
        self.run_with(batches, models, 0, |_, at| models[at as usize].share);
    }
}

/// The time of a batch with `models` in `order`.
fn cost(models: &[Model], order: &[u16]) -> f64 {
    let (mut evaluated, mut kept, mut cost) = (1.0, 1.0, 0.0);
    for &at in order {
        let Model { cost: own, share, traits } = models[at as usize];
        if traits.is_narrowing {
            evaluated = kept;
        }
        cost += evaluated * own;
        kept *= share;
    }
    cost
}

fn permutations(count: usize) -> Vec<Vec<u16>> {
    if count == 0 {
        return vec![Vec::new()];
    }
    let mut out = Vec::new();
    for shorter in permutations(count - 1) {
        for at in 0..count {
            let mut order = shorter.clone();
            order.insert(at, count as u16 - 1);
            out.push(order);
        }
    }
    out
}

#[test]
fn every_written_order_ends_near_the_best() {
    let tas = TestAllocatorState::new();
    let cases: [&[Model]; 5] = [
        // the one that keeps the least is not the cheapest
        &[
            model(8.0, 0.1, HEAVY),
            model(1.0, 0.5, HEAVY),
            model(40.0, 0.9, HEAVY),
        ],
        &[model(5.0, 1.0, HEAVY), model(5.0, 0.0, HEAVY)],
        // light ones cost every row, wherever they are after the first
        &[
            model(0.3, 0.02, LIGHT),
            model(20.0, 0.5, HEAVY),
            model(0.3, 0.9, LIGHT),
        ],
        &[
            model(10.0, 0.5, HEAVY),
            model(20.0, 0.2, HEAVY),
            model(3.0, 0.9, HEAVY),
            model(0.5, 0.3, LIGHT),
        ],
        // one that keeps no row leaves nothing to tell about the others
        &[
            model(9.0, 0.0, HEAVY),
            model(3.0, 0.5, HEAVY),
            model(1.0, 0.0, HEAVY),
        ],
    ];
    for (case, models) in cases.into_iter().enumerate() {
        let orders = permutations(models.len());
        // neighbours alone change places, so a light conjunct may stay in front of
        // another one that keeps less
        let light: f64 = models
            .iter()
            .filter(|m| !m.traits.is_narrowing)
            .map(|m| m.cost)
            .sum();
        let best = orders
            .iter()
            .map(|order| cost(models, order))
            .fold(f64::INFINITY, f64::min);
        for order in orders {
            let written: Vec<Model> = order.iter().map(|&at| models[at as usize]).collect();
            let mut run = Run::new(&written, &tas);
            run.run(LONG, &written);
            let settled = cost(&written, run.order());
            // a gain of less than an eighth is not worth a trial, at each place
            assert!(
                settled <= best * 1.3 + light,
                "case {case} as {order:?} settled on {:?}, {settled} rather than {best}",
                run.order(),
            );
        }
    }
}

#[test]
fn the_best_order_stays_and_the_clock_rests() {
    let tas = TestAllocatorState::new();
    let models = [
        model(1.0, 0.1, HEAVY),
        model(5.0, 0.5, HEAVY),
        model(50.0, 0.5, HEAVY),
    ];
    let mut run = Run::new(&models, &tas);
    run.run(100_000, &models);
    assert_eq!(run.orders, vec![vec![0, 1, 2]]);
    // a round times each conjunct in 4 batches, the first at once and the later
    // ones after 128, 256, 512 and then 1024 batches
    assert_eq!(
        run.timed,
        12 * (3 + (100_000 - 3 * 24 - 896_usize).div_ceil(1024 + 24))
    );
}

#[test]
fn a_filter_without_a_choice_never_reads_the_clock() {
    let tas = TestAllocatorState::new();
    let cases: [&[Model]; 6] = [
        &[],
        &[model(9.0, 0.5, HEAVY)],
        &[model(1.0, 0.9, LIGHT)],
        &[model(9.0, 0.9, FIXED), model(1.0, 0.1, HEAVY)],
        &[model(9.0, 0.9, HEAVY), model(1.0, 0.1, FIXED)],
        &[
            model(9.0, 0.9, HEAVY),
            model(1.0, 0.5, FIXED),
            model(1.0, 0.1, HEAVY),
        ],
    ];
    for models in cases {
        let mut run = Run::new(models, &tas);
        run.run(LONG, models);
        assert_eq!((run.timed, run.orders.len()), (0, 1));
    }
}

#[test]
fn light_conjuncts_reorder_by_selectivity() {
    let tas = TestAllocatorState::new();
    let models = [
        model(1.0, 0.9, LIGHT),
        model(1.0, 0.5, LIGHT),
        model(1.0, 0.02, LIGHT),
        model(1.0, 0.2, LIGHT),
    ];
    let mut run = Run::new(&models, &tas);
    run.run(LONG, &models);
    assert_eq!(run.order(), [2, 3, 1, 0]);
    assert!(run.timed > 0);
}

#[test]
fn nothing_passes_a_conjunct_that_keeps_its_place() {
    let tas = TestAllocatorState::new();
    // the last is by far the cheapest and keeps the least
    let models = [
        model(50.0, 0.9, HEAVY),
        model(10.0, 0.5, HEAVY),
        model(10.0, 0.9, FIXED),
        model(30.0, 0.9, HEAVY),
        model(0.1, 0.01, HEAVY),
    ];
    let mut run = Run::new(&models, &tas);
    run.run(LONG, &models);
    assert_eq!(run.order(), [1, 0, 2, 4, 3]);
    for order in &run.orders {
        assert_eq!(order[2], 2, "{order:?}");
    }
}

#[test]
fn a_change_that_does_no_good_goes_back() {
    let tas = TestAllocatorState::new();
    let models = [model(4.0, 0.0, HEAVY), model(2.0, 0.0, HEAVY)];
    // the second drops the rows that the first keeps, and hardly any other
    let share = |before: &[u16], at: u16| match (before, at) {
        ([], 0) => 0.2,
        ([], _) => 0.95,
        (_, 0) => 0.2,
        _ => 0.0,
    };
    let mut run = Run::new(&models, &tas);
    run.run_with(100_000, &models, 0, share);
    assert_eq!(run.order(), [0, 1]);
    // one trial a round, and a round every 1024 batches
    let trials = run.orders.len() / 2;
    assert!((90..=100).contains(&trials), "{trials} trials");
    // the trial ends with the first batch that reads the clock
    let mut run = Run::new(&models, &tas);
    let mut tried = 0;
    for _ in 0..64 {
        run.run_with(1, &models, 0, share);
        tried += (run.adaptive.order() == [1, 0]) as usize;
    }
    assert_eq!((run.order(), tried), ([0, 1].as_slice(), 2));
}

#[test]
fn a_change_of_the_data_changes_the_order() {
    let tas = TestAllocatorState::new();
    let before = [model(1.0, 0.1, HEAVY), model(5.0, 0.5, HEAVY)];
    let after = [model(1.0, 1.0, HEAVY), model(8.0, 0.01, HEAVY)];
    let mut run = Run::new(&before, &tas);
    run.run(LONG, &before);
    assert_eq!(run.order(), [0, 1]);
    // the first now drops nothing, which costs a little: not worth a change
    run.run(LONG, &after);
    assert_eq!(run.order(), [0, 1]);
    let after = [model(5.0, 1.0, HEAVY), model(1.0, 0.01, HEAVY)];
    run.run(LONG, &after);
    assert_eq!(run.order(), [1, 0]);
    run.run(LONG, &before);
    assert_eq!(run.order(), [0, 1]);
}

#[test]
fn conjuncts_that_no_batch_evaluates_do_not_count() {
    let tas = TestAllocatorState::new();
    let models = [
        model(50.0, 0.9, HEAVY),
        model(9.0, 0.5, FIXED),
        model(1.0, 0.1, HEAVY),
        model(0.5, 0.05, HEAVY),
    ];
    let share = |_: &[u16], at: u16| models[at as usize].share;
    // the conjunct nothing passes is not there: the others may pass its place,
    // but none does, as it evaluates again in the next batches
    let mut run = Run::new(&models, &tas);
    run.run_with(LONG, &models, 0b0010, share);
    assert_eq!(run.order(), [0, 1, 3, 2]);
    // with one conjunct left there is nothing to time
    let timed = run.timed;
    run.run_with(LONG, &models, 0b0111, share);
    assert_eq!(run.timed, timed);
    run.run_with(LONG, &models, 0, share);
    assert_eq!(run.order(), [0, 1, 3, 2]);
}

#[test]
fn a_batch_without_rows_teaches_nothing() {
    let tas = TestAllocatorState::new();
    let traits = [HEAVY; 2];
    let mut adaptive = Adaptive::new(traits.iter().copied(), &tas.allocator()).unwrap();
    for _ in 0..1000 {
        if adaptive.next(0).is_some() {
            adaptive.record(0, 0, 1_000_000);
        }
    }
    assert_eq!(adaptive.order(), [0, 1]);
}

#[test]
fn light_conjuncts_order_by_cache_footprint_and_smith_rule() {
    let tas = TestAllocatorState::new();
    let light_of = |width: u8| Traits { is_movable: true, is_narrowing: false, width };

    // 1. Q40/Q41 shape: 4B CounterID (5% pass) vs 8B RefererHash/URLHash (0.5% pass).
    //    Footprint [4B, 8B] = 4 + min(0.05*64, 8) = 7.2B < [8B, 4B] = 8 + min(0.005*64, 4) = 8.32B.
    {
        let models = [
            model(1.0, 0.005, light_of(8)),
            model(1.0, 0.05, light_of(4)),
        ];
        let mut run = Run::new(&models, &tas);
        run.run(LONG, &models);
        assert_eq!(run.order(), [1, 0], "4B selective must precede 8B column");
    }

    // 2. Q36/Q37 shape: 1B DontCountHits (95%) + 1B IsRefresh (95%) + 16B Title IS NOT NULL (99%)
    //    + 4B CounterID (1%). CounterID (4B, 1%) cuts downstream footprints to 0.64B each,
    //    putting Title (16B) strictly after CounterID regardless of written order.
    {
        let models = [
            model(1.0, 0.99, light_of(16)), // 0: Title IS NOT NULL
            model(1.0, 0.95, light_of(1)),  // 1: DontCountHits = 0
            model(1.0, 0.95, light_of(1)),  // 2: IsRefresh = 0
            model(1.0, 0.01, light_of(4)),  // 3: CounterID = 62
        ];
        let mut run = Run::new(&models, &tas);
        run.run(LONG, &models);
        let pos_counter = run.order().iter().position(|&x| x == 3).unwrap();
        let pos_title = run.order().iter().position(|&x| x == 0).unwrap();
        assert!(
            pos_counter < pos_title,
            "4B CounterID must precede 16B Title IS NOT NULL: {:?}",
            run.order()
        );
        assert_eq!(
            run.order()[0],
            3,
            "4B 1%-selective CounterID should lead: {:?}",
            run.order()
        );
    }

    // 3. Equal footprint tie-break via Smith's rule: 1B (50%) vs 4B (50%) -> 1B first;
    //    and 4B (1%) vs 4B (50%) -> 1% first.
    {
        let models = [model(1.0, 0.5, light_of(4)), model(1.0, 0.5, light_of(1))];
        let mut run = Run::new(&models, &tas);
        run.run(LONG, &models);
        assert_eq!(run.order(), [1, 0], "narrower width wins on equal share");
    }
    {
        let models = [model(1.0, 0.5, light_of(4)), model(1.0, 0.01, light_of(4))];
        let mut run = Run::new(&models, &tas);
        run.run(LONG, &models);
        assert_eq!(run.order(), [1, 0], "lower share wins on equal width");
    }

    // 4. Immovable barrier is never crossed by light footprint swaps.
    {
        let models = [
            model(1.0, 0.99, light_of(16)),
            model(1.0, 0.5, FIXED),
            model(1.0, 0.01, light_of(4)),
        ];
        let mut run = Run::new(&models, &tas);
        run.run(LONG, &models);
        assert_eq!(run.order(), [0, 1, 2]);
    }
}
