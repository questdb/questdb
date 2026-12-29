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

//! The joins with and without keys behind one type.

use super::*;
use crate::kernel::join::either::Counted;
use crate::kernel::join::{
    EitherBuild, EitherBuildDriver, EitherProbe, EitherReader, EitherSpec, Extension, KeyColumn,
    SpecParts,
};

const KEY: KeyColumn = KeyColumn {
    ty: SqlType::LONG,
    build: 0,
    probe: 0,
    is_null_equal: true,
};

fn parts(kind: JoinKind, keys: &[KeyColumn]) -> SpecParts<'_> {
    SpecParts {
        kind,
        keys,
        stored: &[],
        output: &[],
        residual: None,
        extension: Extension::ByKeys,
        is_marked: false,
        is_counting: true,
        extremes: None,
        deferred: None,
    }
}

fn message<T>(result: KernelResult<T>) -> String {
    result.map(|_| ()).unwrap_err().message().to_string()
}

#[test]
fn a_count_takes_as_many_batches_as_it_needs() {
    let tas = TestAllocatorState::new();
    let mut batch = RowBatch::new(&tas.allocator());
    let most = i32::MAX as u64;
    let mut counted = Counted { rows: 2 * most + 5 };
    let mut give = |progress| {
        (
            counted.give(progress, &mut batch).unwrap(),
            batch.rows() as u64,
        )
    };
    assert_eq!(give(Progress::NeedsInput), (Progress::HasOutput, most));
    assert_eq!(give(Progress::Evaluate).0, Progress::Evaluate);
    assert_eq!(give(Progress::NeedsInput), (Progress::HasOutput, most));
    assert_eq!(give(Progress::NeedsInput), (Progress::NeedsInput, 5));
    assert_eq!(give(Progress::NotDone), (Progress::NotDone, 0));
    counted.rows = 3;
    let progress = counted.give(Progress::NotDone, &mut batch).unwrap();
    assert_eq!((progress, batch.rows()), (Progress::HasOutput, 3));
}

#[test]
fn parts_of_joins_that_differ_are_errors() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let full = JoinKind::Pairs { keeps_probe: true, keeps_build: true };
    let spec = |keys| EitherSpec::new(parts(full, keys), None, false, allocator).unwrap();
    let specs = [spec(&[KEY]), spec(&[])];
    for (spec, other) in [(&specs[0], &specs[1]), (&specs[1], &specs[0])] {
        let build = EitherBuild::new(spec, 0, 0, allocator).unwrap();
        let mut driver = EitherBuildDriver::new(other, allocator).unwrap();
        let mut probe = EitherProbe::new(other, allocator).unwrap();
        let mut reader = EitherReader::new(other, allocator).unwrap();
        let mut batch = RowBatch::new(allocator);
        let another = "a part of another join";
        // SAFETY: the calls read nothing, in this block.
        unsafe {
            assert_eq!(message(driver.push(&build, &[], 0, &[])), another);
            assert_eq!(message(build.finish(&mut driver)), another);
            assert_eq!(message(probe.begin(&build, &[], 0)), another);
            assert_eq!(message(probe.next(&build, None, 1, &mut batch)), another);
            assert_eq!(message(probe.resolve(&build, &[], &[])), another);
            assert_eq!(message(reader.next(&build, &mut batch)), another);
        }
        assert_eq!(message(reader.begin(&build, 0)), another);
    }
    assert_eq!(
        message(EitherSpec::new(
            parts(full, &[KEY]),
            Some(0),
            false,
            allocator
        )),
        "a join by keys of rows that pair with none"
    );
}

/// What a join returns without a build row, before a row of the probing side is there.
#[test]
fn an_empty_build_ends_the_joins_that_need_a_match() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let pairs = |keeps_probe, keeps_build| JoinKind::Pairs { keeps_probe, keeps_build };
    for (kind, paired, expected) in [
        (pairs(false, false), None, true),
        (pairs(false, true), None, true),
        (pairs(true, false), None, false),
        // a row that pairs with none comes back
        (pairs(false, false), Some(0), false),
        (JoinKind::Semi, None, true),
        (JoinKind::Anti, None, false),
        (JoinKind::BuildSemi, None, true),
        (JoinKind::BuildAnti, None, true),
    ] {
        for keys in [&[][..], &[KEY]] {
            if paired.is_some() && !keys.is_empty() {
                continue;
            }
            let parts = SpecParts { is_counting: false, ..parts(kind, keys) };
            let spec = EitherSpec::new(parts, paired, false, allocator).unwrap();
            let build = EitherBuild::new(&spec, 0, 0, allocator).unwrap();
            let mut driver = EitherBuildDriver::new(&spec, allocator).unwrap();
            build.finish(&mut driver).unwrap();
            // SAFETY: the build has no text, in this block.
            unsafe {
                while build.next_round(&[], 1).unwrap() > 0 {
                    build.merge(&mut driver, 0).unwrap();
                }
            }
            let is_done_early = build.is_done_early().unwrap();
            assert_eq!(is_done_early, expected, "{kind:?} {} keys", keys.len());
            assert_eq!(build.rows().unwrap(), 0);
        }
    }
}

/// Join M5: keyless SEMI/ANTI inequality joins with `extremes` fold the build side down to at
/// most 4 extreme rows (min, max, NULL, etc.) instead of storing every build row.
#[test]
fn round2_fold_extremes_caps_keyless_build() {
    use crate::kernel::expr::tests::fixed;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let stored = [(0, SqlType::LONG)];
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        let parts = SpecParts {
            kind,
            extension: Extension::ByKeys,
            is_marked: false,
            is_counting: false,
            keys: &[],
            stored: &stored,
            output: &[],
            residual: None,
            extremes: Some(0),
            deferred: None,
        };
        let spec = EitherSpec::new(parts, None, false, allocator).unwrap();
        let build = EitherBuild::new(&spec, 0, 0, allocator).unwrap();
        let mut driver = EitherBuildDriver::new(&spec, allocator).unwrap();

        let vals: Vec<i64> = (0..1_024i64)
            .map(|i| {
                if i % 100 == 0 {
                    i64::MIN
                } else {
                    (i * 37) % 500 - 250
                }
            })
            .collect();
        let cols = [fixed(SqlType::LONG, &vals)];
        let lasting = [0u8];
        // SAFETY: `cols` stays alive for `push`.
        assert!(unsafe { driver.push(&build, &cols, vals.len(), &lasting) }.unwrap());
        build.finish(&mut driver).unwrap();
        // SAFETY: no text columns.
        unsafe {
            while build.next_round(&[], 1).unwrap() > 0 {
                build.merge(&mut driver, 0).unwrap();
            }
        }
        let kept = build.rows().unwrap();
        assert!(
            (2..=4).contains(&kept),
            "{kind:?}: expected Fold::Extremes to cap 1024 build rows to 2..=4, got {kept}"
        );
        drop((driver, build, spec));
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
