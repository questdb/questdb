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

//! Calls that read one state per group, against each of them with a state of its own.

use super::decimals;
use super::*;
use crate::kernel::agg::create::{aggregate, results, Call, Function};
use crate::kernel::agg::types::Views;
use crate::kernel::fixtures::value;

/// A call: its function, the type of its result, and its parameters.
type Asked<'a> = (Function, SqlType, &'a [i64]);

/// `rows` values of the type `ty`, NULL and special ones among them.
fn column(rng: &mut StdRng, ty: SqlType, rows: usize) -> Column {
    let width = ty.fixed_width().unwrap();
    let cells = (0..rows).flat_map(|_| value(ty, rng.random_range(0..40), false).unwrap());
    let mut bytes: Vec<u8> = cells.collect();
    bytes.resize(bytes.len().next_multiple_of(8) + 8, 0);
    let words = bytes.as_chunks::<8>().0.iter();
    Column {
        width,
        words: words.map(|&word| u64::from_le_bytes(word)).collect(),
        rows,
    }
}

/// Checks that `calls` of values of `types` keep `distinct` states per group between them, and
/// that each gives of these what it gives of its own.
fn check(types: &[SqlType], calls: &[Asked], distinct: usize) {
    let mut bench = Bench::new();
    let allocator = bench.tas.allocator();
    for tier in tiers() {
        let columns = types.iter().map(|&ty| column(&mut bench.rng, ty, 900));
        let columns: Vec<Column> = columns.collect();
        let args = bench.vectors(&columns);
        // the last of six groups has no rows, and the one before it a run of them
        let groups = (0..900).map(|row| match row / 100 {
            3 => 4,
            _ => bench.rng.random_range(0..5),
        });
        let groups: Vec<usize> = groups.collect();
        let fold = |aggregate: &dyn Aggregate| {
            let mut heap = Heap::new(bench.tas.allocator());
            let mut states = Groups::new(aggregate, 6, 0);
            let bases = states.bases(&groups);
            let all = Sel::All(groups.len());
            let update = aggregate.update(&args, all, states.states(&bases), &mut heap);
            update.unwrap();
            // the rows of a long run in one call
            let state = states.state(4);
            aggregate.update_all(&args, all, state, &mut heap).unwrap();
            (states, heap)
        };
        let of_all = |finish: &dyn Finish, ty, (states, heap): &mut (Groups, Heap)| {
            let bases = states.bases(&[0, 1, 2, 3, 4, 5]);
            let outcomes = bench.outcomes(finish, ty, states.states(&bases), heap);
            outcomes.unwrap()
        };
        let mut own = 0;
        let mut shared: Vec<((Function, i64), (Groups, Heap))> = vec![];
        for &(function, result, params) in calls {
            let call = Call {
                function,
                args: types,
                result,
                params,
                allocator: &allocator,
            };
            let alone = aggregate::<Views>(&call, tier).unwrap();
            let is_called = |function| calls.iter().any(|&(other, ..)| other == function);
            let Some(states) = call.shared_states(is_called) else {
                own += 1;
                continue;
            };
            let known = shared.iter().position(|(known, _)| *known == states);
            let at = known.unwrap_or_else(|| {
                let call = Call { function: states.0, ..call };
                let aggregate = aggregate::<Views>(&call, tier).unwrap();
                shared.push((states, fold(&*aggregate)));
                shared.len() - 1
            });
            let finish = results::<Views>(&call, states.0, tier).unwrap();
            assert_eq!(
                of_all(&*finish, result, &mut shared[at].1),
                of_all(&*alone, result, &mut fold(&*alone)),
                "{function:?} of {types:?} beside {calls:?}"
            );
        }
        assert_eq!(shared.len() + own, distinct, "{types:?} {calls:?}");
    }
}

/// `sum` and `count` read the states of `avg`, or keep theirs together without it. An `avg` of INT
/// or LONG adds doubles, which are no sum of integers, and `count` of DOUBLE leaves out the
/// infinite values that the others add.
#[test]
fn sums_counts_and_averages() {
    use Function::{Avg, AvgRescale, Count, Sum};
    let position = [7];
    let plain = [
        (SqlType::BOOLEAN, None, SqlType::DOUBLE),
        (SqlType::SHORT, Some(SqlType::LONG), SqlType::DOUBLE),
        (SqlType::INT, Some(SqlType::LONG), SqlType::DOUBLE),
        (SqlType::LONG, Some(SqlType::LONG), SqlType::DOUBLE),
        (SqlType::DOUBLE, Some(SqlType::DOUBLE), SqlType::DOUBLE),
    ];
    let decimals = decimals::types().map(|(ty, sum)| (ty, Some(sum), ty));
    for (ty, sum, mean) in plain.into_iter().chain(decimals) {
        let is_rounded = (ty == SqlType::INT || ty == SqlType::LONG) as usize;
        let has_infinite = (ty == SqlType::DOUBLE) as usize;
        let count = (Count, SqlType::LONG, &[][..]);
        let avg = (Avg, mean, &position[..]);
        check(&[ty], &[count, avg], 1 + has_infinite);
        if let Some(sum) = sum {
            let sum = (Sum, sum, &position[..]);
            check(&[ty], &[sum, count], 1 + has_infinite);
            check(&[ty], &[sum, avg], 1 + is_rounded);
            check(&[ty], &[count, sum, avg], 1 + is_rounded + has_infinite);
        }
        if ty.is_decimal() {
            let scale = ty.decimal_scale() + 1;
            let rescaled = (AvgRescale, SqlType::decimal(76, scale), &position[..]);
            check(&[ty], &[rescaled, avg, count], 1);
        }
    }
    // what no other call reads
    check(&[SqlType::DOUBLE], &[(Sum, SqlType::DOUBLE, &[])], 1);
    check(&[SqlType::DATE], &[(Count, SqlType::LONG, &[])], 1);
}

#[test]
fn statistics() {
    use Function::*;
    let double = |function| (function, SqlType::DOUBLE, &[][..]);
    let one = [VarPop, StddevSamp, KurtosisSamp, SkewnessPop, KurtosisPop];
    let one = [&one[..], &[VarSamp, StddevPop, SkewnessSamp]].concat();
    check(
        &[SqlType::DOUBLE],
        &one.iter().copied().map(double).collect::<Vec<_>>(),
        3,
    );
    let two = [CovarSamp, Corr, RegrSlope, CovarPop, RegrIntercept, RegrR2];
    check(&[SqlType::DOUBLE; 2], &two.map(double), 2);
}

/// Percentiles read the values of a group from one list, or one histogram for each number of
/// digits.
#[test]
fn percentiles() {
    use Function::{ApproxMedian, ApproxPercentile, PercentileCont, PercentileDisc};
    let double = SqlType::DOUBLE;
    let [half, most] = [0.5, 0.93].map(|fraction: f64| fraction.to_bits() as i64);
    let calls: [Asked; 6] = [
        (PercentileCont, double, &[0, 0, half]),
        (PercentileDisc, double, &[0, 0, most]),
        (PercentileCont, double, &[0, 0, most]),
        (ApproxMedian, double, &[2, 0, 0, half]),
        (ApproxPercentile, double, &[2, 0, 0, most]),
        (ApproxPercentile, double, &[3, 0, 0, most]),
    ];
    check(&[double], &calls, 3);
}
