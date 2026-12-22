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

//! The expression engine over text: comparisons, sets, lengths, slices,
//! transforms, searches, conversions, patterns and digests of native VARCHAR
//! and STRING columns, batch by batch, as a
//! driver evaluates them. `scan` reads the column and tests it for NULL, which
//! is the part of every other case that turns entries into views.
//!
//! `QDB_KERNEL_ISA` picks the instruction set, the CPU's best by default.

#![feature(allocator_api)]

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use questdbr::allocator::{MemTracking, QdbAllocator};
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::program::{Program, MAGIC, VERSION};
use questdbr::kernel::expr::state::State;
use questdbr::kernel::expr::types::SqlType;
use questdbr::kernel::simd::{Isa, Tier};
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Duration;

const ROWS: usize = 1 << 18;
const BATCH_ROWS: usize = 4_096;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);

fn allocator() -> QdbAllocator {
    QdbAllocator::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0)
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Words of 1 to 9 letters, most of which differ in their first characters.
const WORDS: [&str; 10] = [
    "a", "bee", "cedar", "elephant", "fig", "grapes", "hippo", "kangaroo", "zz", "monkey",
];

/// The text of row `row` of column `column`: a word, or a text of about 25
/// letters whose first 22 all rows share.
fn text(is_short: bool, column: u64, row: usize) -> String {
    let random = mix(row as u64 * 2 + column);
    if is_short {
        WORDS[(random % 10) as usize].to_string()
    } else {
        format!("a common prefix of 20 {}", random % 20)
    }
}

/// A column in Java's native layout.
struct Column {
    ty: SqlType,
    aux: Vec<u8>,
    data: Vec<u8>,
}

impl Column {
    fn new(ty: SqlType, texts: impl Iterator<Item = String>) -> Self {
        let mut column = Self {
            ty,
            aux: vec![],
            data: vec![0; 16],
        };
        column.data.clear();
        for text in texts {
            let offset = column.data.len() as u64;
            if ty == SqlType::STRING {
                column.aux.extend(offset.to_le_bytes());
                column.data.extend((text.len() as i32).to_le_bytes());
                column
                    .data
                    .extend(text.encode_utf16().flat_map(u16::to_le_bytes));
                continue;
            }
            let mut entry = [0u8; 16];
            if text.len() <= 9 {
                entry[0] = (text.len() as u8) << 4 | 3;
                entry[1..=text.len()].copy_from_slice(text.as_bytes());
            } else {
                entry[..4].copy_from_slice(&((text.len() as u32) << 4 | 2).to_le_bytes());
                entry[4..10].copy_from_slice(&text.as_bytes()[..6]);
                column.data.extend(text.as_bytes());
            }
            entry[10..].copy_from_slice(&offset.to_le_bytes()[..6]);
            column.aux.extend(entry);
        }
        if ty == SqlType::STRING {
            column.aux.extend((column.data.len() as u64).to_le_bytes());
        }
        column
    }

    fn batch(&self, start: usize) -> ColumnDesc {
        ColumnDesc {
            layout: if self.ty == SqlType::STRING {
                layout::STRING
            } else {
                layout::VARCHAR
            },
            ty: self.ty.code(),
            data: self.data.as_ptr() as u64,
            data_size: self.data.len() as u64,
            aux: self.aux.as_ptr() as u64,
            aux_size: self.aux.len() as u64,
            identity_start: start as i32,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }
}

/// An argument of the one call of a program.
enum Arg {
    Column(i64),
    Text(&'static str),
    Null,
    Int(i32),
    /// The size a text may have, or a position, which is no operand.
    Limit,
}

/// The bytes of a program that calls `name`, whose columns and texts are of
/// the type `ty`.
fn program(name: &str, result: SqlType, ty: SqlType, args: &[Arg]) -> Vec<u8> {
    let names = ["COLUMN", "CONSTANT", name];
    let mut pool: Vec<u8> = vec![];
    let mut instrs: Vec<u8> = vec![];
    let mut declared: Vec<i64> = vec![];
    let mut instr = |name: u16, ty: SqlType, args: &[u16], imms: &[i64]| {
        instrs.extend(name.to_le_bytes());
        instrs.extend(0u16.to_le_bytes());
        instrs.extend(ty.code().to_le_bytes());
        instrs.extend((args.len() as u16).to_le_bytes());
        instrs.extend((imms.len() as u16).to_le_bytes());
        instrs.extend(args.iter().flat_map(|arg| arg.to_le_bytes()));
        instrs.extend(imms.iter().flat_map(|imm| imm.to_le_bytes()));
    };
    let operands = args.iter().filter(|arg| !matches!(arg, Arg::Limit));
    let count = operands.clone().count();
    for arg in operands {
        let mut constant = |ty: SqlType, value: &[u8]| {
            instr(1, ty, &[], &[pool.len() as i64, value.len() as i64]);
            pool.extend(value);
            ty
        };
        let ty = match arg {
            Arg::Column(index) => {
                instr(0, ty, &[], &[*index]);
                ty
            }
            Arg::Text(text) if ty == SqlType::STRING => {
                let units: Vec<u8> = text.encode_utf16().flat_map(u16::to_le_bytes).collect();
                constant(ty, &units)
            }
            Arg::Text(text) => constant(ty, text.as_bytes()),
            Arg::Null => constant(SqlType::NULL, &[0]),
            Arg::Int(value) => constant(SqlType::INT, &value.to_le_bytes()),
            Arg::Limit => unreachable!("no operand"),
        };
        declared.push(ty.code() as i64);
    }
    if count < args.len() {
        declared.push(1 << 20);
    }
    if name == "MATCH" {
        // the position of the pattern in the query
        declared.push(0);
    }
    let call: Vec<u16> = (0..count as u16).collect();
    instr(2, result, &call, &declared);

    let mut out: Vec<u8> = vec![];
    out.extend(MAGIC.to_le_bytes());
    out.extend(VERSION.to_le_bytes());
    out.extend((names.len() as u16).to_le_bytes());
    out.extend((count as u16 + 1).to_le_bytes());
    out.extend(1u16.to_le_bytes());
    out.extend((pool.len() as u32).to_le_bytes());
    for name in names {
        out.push(name.len() as u8);
        out.extend(name.as_bytes());
    }
    out.extend(instrs);
    out.extend((count as u16).to_le_bytes());
    out.extend(pool);
    out
}

fn isa() -> Isa {
    std::env::var("QDB_KERNEL_ISA")
        .ok()
        .map(|name| Isa::from_name(&name).expect("QDB_KERNEL_ISA names no tier"))
        .unwrap_or_else(Isa::detect)
}

/// A LONG and a DOUBLE of a few digits, or of as many as they hold, as text.
fn bench_numbers(c: &mut Criterion) {
    let mut group = c.benchmark_group("numbers");
    group
        .throughput(Throughput::Elements(ROWS as u64))
        .sample_size(20)
        .warm_up_time(Duration::from_millis(200))
        .measurement_time(Duration::from_millis(600));
    for (case, ty, value) in [
        (
            "long of 4 digits",
            SqlType::LONG,
            (|x| x % 10_000) as fn(u64) -> u64,
        ),
        ("long of 19 digits", SqlType::LONG, |x| x >> 1),
        ("double of 5 digits", SqlType::DOUBLE, |x| {
            ((x % 100_000) as f64 / 100.0).to_bits()
        }),
        ("double of 17 digits", SqlType::DOUBLE, |x| {
            ((x >> 11) as f64 / (1u64 << 53) as f64).to_bits()
        }),
    ] {
        let values: Vec<u64> = (0..ROWS).map(|row| value(mix(row as u64))).collect();
        for target in [SqlType::VARCHAR, SqlType::STRING] {
            let program = program("CAST", target, ty, &[Arg::Column(0)]);
            let program = Program::parse(&program, allocator()).expect(case);
            let program = Arc::new_in(program, allocator());
            let tier = Tier::new(isa()).expect("tier");
            let mut state = State::new(program, tier, allocator()).expect("state");
            state.open().expect("open");
            group.bench_function(format!("{case} as {target}"), |b| {
                b.iter(|| {
                    for start in (0..ROWS).step_by(BATCH_ROWS) {
                        let batch = ColumnDesc {
                            layout: layout::FIXED,
                            ty: ty.code(),
                            data: values.as_ptr() as u64,
                            data_size: values.len() as u64 * 8,
                            identity_start: start as i32,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        };
                        // SAFETY: the column outlives the evaluation.
                        unsafe { state.evaluate(&[batch], BATCH_ROWS) }.expect(case);
                        black_box(state.outputs());
                    }
                })
            });
        }
    }
    group.finish();
}

fn bench_text(c: &mut Criterion) {
    use Arg::{Column as C, Int, Limit, Null, Text as T};
    let in_4 = || {
        vec![
            C(0),
            T("bee"),
            T("fig"),
            T("zz"),
            T("a common prefix of 20 7"),
        ]
    };
    let in_40 = || {
        let mut args = in_4();
        args.extend(
            [
                "q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8", "q9", "r1", "r2", "r3", "r4", "r5",
                "r6", "r7", "r8", "r9", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "t1",
                "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9",
            ]
            .map(T),
        );
        args
    };
    for ty in [SqlType::VARCHAR, SqlType::STRING] {
        let is_utf8 = ty == SqlType::VARCHAR;
        let name = |varchar, string| if is_utf8 { varchar } else { string };
        let other = if is_utf8 {
            SqlType::STRING
        } else {
            SqlType::VARCHAR
        };
        let (eq, lt) = (name("EQ_VARCHAR", "EQ_STR"), name("LT_VARCHAR", "LT_STR"));
        let (is_in, length) = (
            name("IN_VARCHAR", "IN_STR"),
            name("LENGTH_VARCHAR", "LENGTH_STR"),
        );
        for is_short in [true, false] {
            let columns = [0, 1].map(|c| Column::new(ty, (0..ROWS).map(|r| text(is_short, c, r))));
            let constant = if is_short {
                "grapes"
            } else {
                "a common prefix of 20 7"
            };
            let mut group =
                c.benchmark_group(format!("{ty}/{}", if is_short { "9" } else { "25" }));
            group
                .throughput(Throughput::Elements(ROWS as u64))
                .sample_size(20)
                .warm_up_time(Duration::from_millis(200))
                .measurement_time(Duration::from_millis(600));
            let boolean = SqlType::BOOLEAN;
            for (case, call, result, args) in [
                ("scan", eq, boolean, vec![C(0), Null]),
                ("eq column", eq, boolean, vec![C(0), C(1)]),
                ("eq constant", eq, boolean, vec![C(0), T(constant)]),
                ("lt column", lt, boolean, vec![C(0), C(1)]),
                ("lt constant", lt, boolean, vec![C(0), T(constant)]),
                ("in 4", is_in, boolean, in_4()),
                ("in 40", is_in, boolean, in_40()),
                ("length", length, SqlType::INT, vec![C(0)]),
                ("left", "LEFT", ty, vec![C(0), Int(3)]),
                ("cast", "CAST", other, vec![C(0)]),
                ("lower", "LOWER", SqlType::STRING, vec![C(0)]),
                ("trim", "TRIM", ty, vec![C(0)]),
                ("quote_ident", "QUOTE_IDENT", ty, vec![C(0)]),
                ("lpad", "LPAD", ty, vec![C(0), Int(30), Limit]),
                ("replace", "REPLACE", ty, vec![C(0), T("e"), T("--"), Limit]),
                ("starts_with", "STARTS_WITH", boolean, vec![C(0), T("a c")]),
                ("strpos", "STRPOS", SqlType::INT, vec![C(0), T("fix")]),
                (
                    "split_part",
                    "SPLIT_PART",
                    ty,
                    vec![C(0), T(" "), Int(2), Limit],
                ),
                ("nullif", "NULLIF", ty, vec![C(0), C(1)]),
                (
                    "concat",
                    "CONCAT",
                    SqlType::STRING,
                    vec![C(0), T(" of "), C(1)],
                ),
                ("parse", "CAST", SqlType::DOUBLE, vec![C(0)]),
                ("like prefix", "LIKE", boolean, vec![C(0), T("a comm%")]),
                ("like inside", "LIKE", boolean, vec![C(0), T("%pp%")]),
                ("like two", "LIKE", boolean, vec![C(0), T("%e%an%")]),
                ("ilike inside", "ILIKE", boolean, vec![C(0), T("%PP%")]),
                (
                    "match",
                    "MATCH",
                    boolean,
                    vec![C(0), T("[a-f]+x 1?[0-5]$|pp")],
                ),
                (
                    "match look",
                    "MATCH",
                    boolean,
                    vec![C(0), T("(?<=of )2|p(?=p)")],
                ),
                ("md5", "MD5", SqlType::VARCHAR, vec![C(0)]),
                ("sha256", "SHA256", SqlType::VARCHAR, vec![C(0)]),
            ] {
                let program = program(call, result, ty, &args);
                let program = Program::parse(&program, allocator()).expect(case);
                let program = Arc::new_in(program, allocator());
                let tier = Tier::new(isa()).expect("tier");
                let mut state = State::new(program, tier, allocator()).expect("state");
                state.open().expect("open");
                group.bench_function(case, |b| {
                    b.iter(|| {
                        for start in (0..ROWS).step_by(BATCH_ROWS) {
                            let batch = columns.each_ref().map(|column| column.batch(start));
                            // SAFETY: the columns outlive the evaluation.
                            unsafe { state.evaluate(&batch, BATCH_ROWS) }.expect(case);
                            black_box(state.outputs());
                        }
                    })
                });
            }
            group.finish();
        }
    }
}

criterion_group!(benches, bench_text, bench_numbers);
criterion_main!(benches);
