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

//! What a row of each operation of the expression engine costs: one program per
//! operation and shape of its operands, evaluated batch by batch as a driver does.
//!
//! `cargo bench --bench expr_ops -- decimal` runs the cases whose name has
//! `decimal` in it and prints the median time per row of each and, on macOS, the
//! instructions and cycles per row, which a busy machine hardly changes.
//! `QDB_KERNEL_ISA` picks the instruction set, the CPU's best by default.
//!
//! `-- --fixed` measures what a program costs apart from its rows, see
//! [`Bench::fixed`].

#![feature(allocator_api)]

use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::program::{flags, Program, MAGIC, VERSION};
use questdbr::kernel::expr::state::State;
use questdbr::kernel::expr::symbols::{SymbolsDesc, FLAG_UNIQUE};
use questdbr::kernel::expr::types::{null_bytes, tag, SqlType};
use questdbr::kernel::lists::{Excess, Renew};
use questdbr::kernel::simd::{Isa, Tier};
use questdbr::kernel::BATCH_ROWS;
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Instant;

const BATCHES: usize = 32;
const ROWS: usize = BATCHES * BATCH_ROWS;
const RUNS: usize = 41;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);
static ACCOUNTS: Accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);

fn allocator() -> QdbAllocator {
    ACCOUNTS.allocator()
}

/// The instructions and cycles the process took so far.
#[cfg(target_os = "macos")]
fn counters() -> [f64; 2] {
    let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
    // SAFETY: the call fills a `rusage_info_v4`, of which zeros are a value too.
    let usage = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            usage.as_mut_ptr().cast(),
        );
        usage.assume_init()
    };
    [usage.ri_instructions as f64, usage.ri_cycles as f64]
}

#[cfg(not(target_os = "macos"))]
fn counters() -> [f64; 2] {
    [0.0; 2]
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

enum ColumnData {
    Bytes(Vec<u8>),
    Words(Vec<u64>),
}

impl ColumnData {
    fn as_ptr(&self) -> *const u8 {
        match self {
            Self::Bytes(v) => v.as_ptr(),
            Self::Words(v) => v.as_ptr() as *const u8,
        }
    }

    fn byte_len(&self) -> usize {
        match self {
            Self::Bytes(v) => v.len(),
            Self::Words(v) => v.len() * size_of::<u64>(),
        }
    }
}

/// A column in the native layout of its type.
struct Column {
    ty: SqlType,
    data: ColumnData,
    /// The entries of a text, whose units are in `data`.
    aux: Vec<u8>,
    symbols: Option<Dictionary>,
}

/// The dictionary of a SYMBOL column.
struct Dictionary {
    _offsets: Vec<u64>,
    _values: Vec<u8>,
    desc: Box<SymbolsDesc>,
}

impl Dictionary {
    /// The dictionary `id`, of `count` short texts.
    fn new(id: i64, count: usize) -> Self {
        let (mut offsets, mut values) = (vec![], vec![]);
        for key in 0..count {
            let text = format!("symbol{key}");
            offsets.push(values.len() as u64);
            values.extend((text.len() as i32).to_le_bytes());
            values.extend(text.encode_utf16().flat_map(u16::to_le_bytes));
        }
        let desc = Box::new(SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            id,
            count: count as i32,
            flags: FLAG_UNIQUE,
            ..SymbolsDesc::default()
        });
        Self {
            _offsets: offsets,
            _values: values,
            desc,
        }
    }
}

impl Column {
    /// A column of a fixed width. `value` returns the value of a row, from a
    /// random number, as the integer or the bits its low bytes hold.
    /// Every `null_every`-th value or so is NULL; none for 0.
    fn new(ty: SqlType, seed: u64, null_every: u64, value: impl Fn(u64) -> i128) -> Self {
        let width = ty.fixed_width().expect("a fixed width");
        let null = null_bytes(ty).expect("a NULL");
        let mut data = Vec::with_capacity(ROWS * width);
        for row in 0..ROWS as u64 {
            let random = mix(row * 16 + seed);
            if null_every > 0 && mix(random).is_multiple_of(null_every) {
                data.extend(&null[..width]);
            } else {
                data.extend(stored(ty, value(random)));
            }
        }
        Self {
            ty,
            data: ColumnData::Bytes(data),
            aux: vec![],
            symbols: None,
        }
    }

    /// A column of the 100 symbols of the dictionary `id`.
    fn of_symbols(seed: u64, id: i64) -> Self {
        const COUNT: usize = 100;
        Self {
            symbols: Some(Dictionary::new(id, COUNT)),
            ..Self::new(SqlType::SYMBOL, seed, 10, |random| {
                (random % COUNT as u64) as i128
            })
        }
    }

    /// A column of texts, `value` that of a row, from a random number. Every
    /// tenth or so is NULL.
    fn of_texts(ty: SqlType, seed: u64, value: impl Fn(u64) -> String) -> Self {
        let mut data = vec![];
        let mut aux = vec![];
        for row in 0..ROWS as u64 {
            let random = mix(row * 16 + seed);
            let text = (!mix(random).is_multiple_of(10)).then(|| value(random));
            let offset = data.len() as u64;
            if ty == SqlType::STRING {
                let units: Vec<u16> = text.iter().flat_map(|text| text.encode_utf16()).collect();
                let length = text.map_or(-1, |_| units.len() as i32);
                aux.extend(offset.to_le_bytes());
                data.extend(length.to_le_bytes());
                data.extend(units.into_iter().flat_map(u16::to_le_bytes));
                continue;
            }
            let mut entry = [0u8; 16];
            let (text, is_ascii) = match &text {
                Some(text) => (text.as_bytes(), text.is_ascii()),
                None => (&[][..], false),
            };
            if text.is_empty() {
                entry[0] = 4;
            } else if text.len() <= 9 {
                entry[0] = (text.len() as u8) << 4 | 1 | (is_ascii as u8) << 1;
                entry[1..=text.len()].copy_from_slice(text);
            } else {
                let header = (text.len() as u32) << 4 | (is_ascii as u32) << 1;
                entry[..4].copy_from_slice(&header.to_le_bytes());
                entry[4..10].copy_from_slice(&text[..6]);
                data.extend(text);
            }
            entry[10..].copy_from_slice(&offset.to_le_bytes()[..6]);
            aux.extend(entry);
        }
        if ty == SqlType::STRING {
            let end = data.len() as u64;
            aux.extend(end.to_le_bytes());
        }
        Self {
            ty,
            data: ColumnData::Bytes(data),
            aux,
            symbols: None,
        }
    }

    /// A column of stored 1D DOUBLE[] arrays of `len` elements per row (every tenth is NULL).
    fn of_arrays_1d(seed: u64, len: usize) -> Self {
        let ty = SqlType::double_array(1);
        let entry_words = 1 + len;
        let entry_size = entry_words * size_of::<u64>();
        let mut data = Vec::<u64>::with_capacity(ROWS * entry_words);
        let mut aux = Vec::with_capacity(ROWS * 16);
        for row in 0..ROWS as u64 {
            let random = mix(row * 16 + seed);
            if mix(random).is_multiple_of(10) {
                aux.extend(0u64.to_le_bytes());
                aux.extend(0u64.to_le_bytes());
                continue;
            }
            let offset = (data.len() * size_of::<u64>()) as u64;
            // 1D shape (4 bytes LE) + 4-byte zero alignment padding packed in one u64 word
            let len_bytes = (len as i32).to_le_bytes();
            data.push(u64::from_ne_bytes([
                len_bytes[0],
                len_bytes[1],
                len_bytes[2],
                len_bytes[3],
                0,
                0,
                0,
                0,
            ]));
            for j in 0..len {
                let v = ((mix(random ^ (j as u64)) % 1_000_000) as f64) / 100.0 - 5_000.0;
                data.push(u64::from_ne_bytes(v.to_le_bytes()));
            }
            aux.extend(offset.to_le_bytes());
            let size_and_ty = (entry_size as u32) as u64;
            aux.extend(size_and_ty.to_le_bytes());
        }
        Self {
            ty,
            data: ColumnData::Words(data),
            aux,
            symbols: None,
        }
    }

    /// A monotonic (sorted) non-NULL timestamp column where each batch stays within ~10 seconds.
    fn of_sorted_timestamps(ty: SqlType, step: i64) -> Self {
        let base = if ty.is_timestamp_nano() {
            YEAR_2024 * 1_000
        } else {
            YEAR_2024
        };
        let mut data = Vec::with_capacity(ROWS * 8);
        for row in 0..ROWS as i64 {
            data.extend((base + row * step).to_le_bytes());
        }
        Self {
            ty,
            data: ColumnData::Bytes(data),
            aux: vec![],
            symbols: None,
        }
    }

    fn batch(&self, start: usize) -> ColumnDesc {
        ColumnDesc {
            layout: match self.ty.tag() {
                tag::STRING => layout::STRING,
                tag::VARCHAR => layout::VARCHAR,
                tag::ARRAY => layout::ARRAY,
                _ => layout::FIXED,
            },
            ty: self.ty.code(),
            data: self.data.as_ptr() as u64,
            data_size: self.data.byte_len() as u64,
            aux: self.aux.as_ptr() as u64,
            aux_size: self.aux.len() as u64,
            identity_start: start as i32,
            identity_step: 1,
            symbols: match &self.symbols {
                Some(dictionary) => &raw const *dictionary.desc as u64,
                None => 0,
            },
            ..ColumnDesc::default()
        }
    }
}

/// `value` as a column of `ty` stores it.
fn stored(ty: SqlType, value: i128) -> Vec<u8> {
    let width = ty.fixed_width().expect("a fixed width");
    match (ty.tag(), width) {
        (tag::DECIMAL128, _) => [(value >> 64) as u64, value as u64]
            .iter()
            .flat_map(|word| word.to_le_bytes())
            .collect(),
        (tag::DECIMAL256, _) => {
            let sign = (value >> 127) as u64;
            [sign, sign, (value >> 64) as u64, value as u64]
                .iter()
                .flat_map(|word| word.to_le_bytes())
                .collect()
        }
        _ => {
            let mut bytes = value.to_le_bytes().to_vec();
            bytes.resize(width, 0);
            bytes
        }
    }
}

/// Writes the wire format of a program.
#[derive(Default)]
struct Writer {
    names: Vec<String>,
    instrs: Vec<u8>,
    types: Vec<SqlType>,
    /// Whether each instruction draws a random number, or reads one that does.
    are_random: Vec<bool>,
    pool: Vec<u8>,
    columns: Vec<Column>,
}

impl Writer {
    fn instr(&mut self, name: &str, flags: u16, ty: SqlType, args: &[u16], imms: &[i64]) -> u16 {
        let is_random =
            name.starts_with("RND_") || args.iter().any(|&arg| self.are_random[arg as usize]);
        self.are_random.push(is_random);
        let flags = if is_random {
            flags | flags::RANDOM
        } else {
            flags
        };
        let name = match self.names.iter().position(|other| other == name) {
            Some(at) => at,
            None => {
                self.names.push(name.to_string());
                self.names.len() - 1
            }
        };
        self.instrs.extend((name as u16).to_le_bytes());
        self.instrs.extend(flags.to_le_bytes());
        self.instrs.extend(ty.code().to_le_bytes());
        self.instrs.extend(0i32.to_le_bytes());
        self.instrs.extend((args.len() as u16).to_le_bytes());
        self.instrs.extend((imms.len() as u16).to_le_bytes());
        self.instrs
            .extend(args.iter().flat_map(|arg| arg.to_le_bytes()));
        self.instrs
            .extend(imms.iter().flat_map(|imm| imm.to_le_bytes()));
        self.types.push(ty);
        self.types.len() as u16 - 1
    }

    fn column(&mut self, column: Column) -> u16 {
        let ty = column.ty;
        self.columns.push(column);
        self.instr("COLUMN", 0, ty, &[], &[self.columns.len() as i64 - 1])
    }

    fn constant(&mut self, ty: SqlType, value: i128) -> u16 {
        let bytes = stored(ty, value);
        let imms = [self.pool.len() as i64, bytes.len() as i64];
        self.pool.extend(bytes);
        self.instr("CONSTANT", flags::CONSTANT, ty, &[], &imms)
    }

    fn text(&mut self, ty: SqlType, text: &str) -> u16 {
        let bytes: Vec<u8> = match ty {
            SqlType::STRING => text.encode_utf16().flat_map(u16::to_le_bytes).collect(),
            _ => text.as_bytes().to_vec(),
        };
        let imms = [self.pool.len() as i64, bytes.len() as i64];
        self.pool.extend(bytes);
        self.instr("CONSTANT", flags::CONSTANT, ty, &[], &imms)
    }

    fn call(&mut self, name: &str, ty: SqlType, args: &[u16]) -> u16 {
        self.call_with(name, 0, ty, args, &[])
    }

    fn call_with(
        &mut self,
        name: &str,
        flags: u16,
        ty: SqlType,
        args: &[u16],
        more: &[i64],
    ) -> u16 {
        let mut imms: Vec<i64> = args
            .iter()
            .map(|&arg| self.types[arg as usize].code() as i64)
            .collect();
        imms.extend(more);
        self.instr(name, flags, ty, args, &imms)
    }

    fn bytes(&self) -> Vec<u8> {
        let mut out: Vec<u8> = vec![];
        out.extend(MAGIC.to_le_bytes());
        out.extend(VERSION.to_le_bytes());
        out.extend((self.names.len() as u16).to_le_bytes());
        out.extend((self.types.len() as u16).to_le_bytes());
        out.extend(1u16.to_le_bytes());
        out.extend((self.pool.len() as u32).to_le_bytes());
        for name in &self.names {
            out.push(name.len() as u8);
            out.extend(name.as_bytes());
        }
        out.extend(&self.instrs);
        out.extend((self.types.len() as u16 - 1).to_le_bytes());
        out.extend(&self.pool);
        out
    }
}

/// An argument of a call.
#[derive(Copy, Clone)]
enum Arg {
    /// A column of the usual values of a type, see [`usual`].
    C(SqlType),
    /// A constant.
    K(SqlType, i128),
    /// A constant text, of the type VARCHAR or STRING.
    T(SqlType, &'static str),
}

use Arg::{C, K, T};

/// A timestamp of 2024 in microseconds.
const YEAR_2024: i64 = 1_704_067_200_000_000;

/// A column of `ty` of values as a table may hold, a tenth of them NULL where
/// the type has one.
fn usual(ty: SqlType, seed: u64) -> Column {
    const YEAR: i64 = 366 * 86_400_000_000;
    let micros = |random: u64| YEAR_2024 - 10 * YEAR + (random % (20 * YEAR as u64)) as i64;
    match ty.tag() {
        tag::VARCHAR | tag::STRING => Column::of_texts(ty, seed, |random| word(random).into()),
        _ => Column::new(ty, seed, 10, |random| match ty.tag() {
            tag::BOOLEAN => (random % 4 == 0) as i128,
            tag::BYTE => (random % 100) as i128,
            tag::SHORT => (random % 20_000) as i128 - 10_000,
            tag::CHAR => (b'a' as u64 + random % 26) as i128,
            tag::INT => (random % 2_000_000) as i128 - 1_000_000,
            tag::LONG => (random % 2_000_000_000) as i128 - 1_000_000_000,
            tag::FLOAT => ((random % 1_000_000) as f32 / 64.0 - 5_000.0).to_bits() as i128,
            tag::DOUBLE => ((random % 1_000_000) as f64 / 100.0 - 5_000.0).to_bits() as i128,
            tag::DATE => (micros(random) / 1_000) as i128,
            tag::TIMESTAMP if ty.is_timestamp_nano() => (micros(random) * 1_000) as i128,
            tag::TIMESTAMP => micros(random) as i128,
            _ => (random as i128) << 64 | mix(random) as i128,
        }),
    }
}

/// Words of 1 to 9 letters, most of which differ in their first characters.
fn word(random: u64) -> &'static str {
    const WORDS: [&str; 10] = [
        "a", "bee", "cedar", "elephant", "fig", "grapes", "hippo", "kangaroo", "zz", "monkey",
    ];
    WORDS[(random % 10) as usize]
}

struct Bench {
    filters: Vec<String>,
    is_fixed: bool,
    tier: Tier,
}

impl Bench {
    /// Measures a call of `op`, named `name`, over `args`.
    fn op(&self, name: &str, op: &str, result: SqlType, args: &[Arg]) {
        self.op_with(name, op, 0, result, args, &[]);
    }

    /// [`Self::op`] with the flags of the call, and the immediates that follow
    /// the types of its arguments.
    fn op_with(
        &self,
        name: &str,
        op: &str,
        flags: u16,
        result: SqlType,
        args: &[Arg],
        imms: &[i64],
    ) {
        self.case(name, |w| {
            let args: Vec<u16> = args
                .iter()
                .enumerate()
                .map(|(index, arg)| match *arg {
                    C(ty) => w.column(usual(ty, index as u64)),
                    K(ty, value) => w.constant(ty, value),
                    T(ty, text) => w.text(ty, text),
                })
                .collect();
            w.call_with(op, flags, result, &args, imms)
        });
    }

    /// Measures the program that `write` writes, whose last instruction is its root.
    fn case(&self, name: &str, write: impl FnOnce(&mut Writer) -> u16) {
        if !self.filters.is_empty()
            && !self
                .filters
                .iter()
                .any(|filter| name.contains(filter.as_str()))
        {
            return;
        }
        let mut writer = Writer::default();
        write(&mut writer);
        let program = match Program::parse(&writer.bytes(), allocator()) {
            Ok(program) => program,
            Err(error) => {
                println!("{name:<44} {}", error.message());
                return;
            }
        };
        let program = Arc::new_in(program, allocator());
        if self.is_fixed {
            self.fixed(name, &program, &writer);
            return;
        }
        let mut state = State::new(program, self.tier, allocator()).expect("state");
        state.open().expect("open");
        let before = counters();
        let mut times: Vec<f64> = (0..RUNS)
            .map(|_| {
                let start = Instant::now();
                for batch in 0..BATCHES {
                    let columns: Vec<ColumnDesc> = writer
                        .columns
                        .iter()
                        .map(|column| column.batch(batch * BATCH_ROWS))
                        .collect();
                    // SAFETY: the columns outlive the evaluation.
                    unsafe { state.evaluate(&columns, BATCH_ROWS) }.expect("evaluate");
                    black_box(state.outputs());
                }
                start.elapsed().as_nanos() as f64 / ROWS as f64
            })
            .collect();
        let after = counters();
        let per_row = |index: usize| (after[index] - before[index]) / (ROWS * RUNS) as f64;
        times.sort_by(f64::total_cmp);
        println!(
            "{name:<44} {:>8.3} ns/row  (min {:.3})  {:>8.2} instructions  {:>7.2} cycles",
            times[RUNS / 2],
            times[0],
            per_row(0),
            per_row(1)
        );
    }

    /// Prints the median nanoseconds that a state takes to make and to drop, that an
    /// execution of one row takes from its open to its end, and that a later batch
    /// of 1, 10 and 100 rows takes.
    fn fixed(&self, name: &str, program: &Arc<Program, QdbAllocator>, writer: &Writer) {
        let new = || State::new(program.clone(), self.tier, allocator()).expect("state");
        let columns: Vec<ColumnDesc> = writer.columns.iter().map(|c| c.batch(0)).collect();
        let evaluate = |state: &mut State, rows: usize| {
            // SAFETY: the columns outlive the evaluation.
            unsafe { state.evaluate(&columns, rows) }.expect("evaluate");
            black_box(state.outputs());
        };
        let mut state = new();
        let mut costs = vec![
            median(|| drop(black_box(new()))),
            median(|| {
                state.renew(&mut Excess::new(0));
                state.open().expect("open");
                evaluate(&mut state, 1);
            }),
        ];
        costs.extend([1, 10, 100].map(|rows| median(|| evaluate(&mut state, rows))));
        print!("{name:<44}");
        for (label, cost) in ["state", "execution", "1", "10", "100"].iter().zip(costs) {
            print!("  {label} {cost:>7.0}");
        }
        println!();
    }
}

/// The median of the nanoseconds that a call of `run` takes.
fn median(mut run: impl FnMut()) -> f64 {
    const CALLS: u32 = 200;
    let mut times: Vec<f64> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            (0..CALLS).for_each(|_| run());
            start.elapsed().as_nanos() as f64 / CALLS as f64
        })
        .collect();
    times.sort_by(f64::total_cmp);
    times[RUNS / 2]
}

fn main() {
    let isa = std::env::var("QDB_KERNEL_ISA")
        .ok()
        .map(|name| Isa::from_name(&name).expect("QDB_KERNEL_ISA names no tier"))
        .unwrap_or_else(Isa::detect);
    let bench = Bench {
        filters: std::env::args()
            .skip(1)
            .filter(|arg| !arg.starts_with("--"))
            .collect(),
        is_fixed: std::env::args().any(|arg| arg == "--fixed"),
        tier: Tier::new(isa).expect("tier"),
    };
    numbers(&bench);
    times(&bench);
    wides(&bench);
    texts(&bench);
    symbols(&bench);
    draws(&bench);
    others(&bench);
    decimals(&bench);
}

fn numbers(bench: &Bench) {
    use SqlType as S;
    let double = |value: f64| K(S::DOUBLE, value.to_bits() as i128);
    for (op, ty, constant) in [
        ("INT", S::INT, K(S::INT, 7)),
        ("LONG", S::LONG, K(S::LONG, 7)),
        ("FLOAT", S::FLOAT, K(S::FLOAT, 7f32.to_bits() as i128)),
        ("DOUBLE", S::DOUBLE, double(7.0)),
    ] {
        for name in ["ADD", "SUB", "MUL", "DIV", "REM"] {
            let op = &format!("{name}_{op}");
            bench.op(&format!("number {op}"), op, ty, &[C(ty), C(ty)]);
            bench.op(&format!("number {op} const"), op, ty, &[C(ty), constant]);
        }
        // SQL compares and folds a FLOAT as a DOUBLE
        let is_float = ty == S::FLOAT;
        for name in ["NEG", "SIGN", "ABS"]
            .into_iter()
            .take(3 - is_float as usize)
        {
            let op = &format!("{name}_{op}");
            bench.op(&format!("number {op}"), op, ty, &[C(ty)]);
        }
        for name in ["EQ", "LT"].into_iter().take(2 * !is_float as usize) {
            let op = &format!("{name}_{op}");
            bench.op(&format!("number {op}"), op, S::BOOLEAN, &[C(ty), C(ty)]);
            bench.op(
                &format!("number {op} const"),
                op,
                S::BOOLEAN,
                &[C(ty), constant],
            );
        }
        let choices = ["GREATEST", "LEAST", "COALESCE", "NULLIF"];
        for name in choices.into_iter().take(4 - is_float as usize) {
            bench.op(&format!("number {name} {op}"), name, ty, &[C(ty), C(ty)]);
            bench.op(
                &format!("number {name} {op} const"),
                name,
                ty,
                &[C(ty), constant],
            );
        }
        let when = [C(S::BOOLEAN), C(ty), C(ty)];
        bench.op(&format!("number CASE {op}"), "CASE", ty, &when);
        bench.op(
            &format!("number CASE {op} const"),
            "CASE",
            ty,
            &[when[0], when[1], constant],
        );
    }
    for name in ["AND", "OR", "XOR"] {
        let types = [("INT", S::INT), ("LONG", S::LONG), ("IPV4", S::IPV4)];
        for (op, ty) in types.into_iter().take(3 - (name == "XOR") as usize) {
            let op = &format!("BITWISE_{name}_{op}");
            bench.op(&format!("number {op}"), op, ty, &[C(ty), C(ty)]);
        }
    }
    for op in ["AND", "OR", "EQ_BOOLEAN"] {
        bench.op(
            &format!("number {op}"),
            op,
            S::BOOLEAN,
            &[C(S::BOOLEAN), C(S::BOOLEAN)],
        );
    }
    bench.op("number NOT", "NOT", S::BOOLEAN, &[C(S::BOOLEAN)]);
    for (op, ty) in [
        ("BYTE", S::BYTE),
        ("SHORT", S::SHORT),
        ("CHAR", S::CHAR),
        ("DATE", S::DATE),
    ] {
        let op = &format!("EQ_{op}");
        bench.op(&format!("number {op}"), op, S::BOOLEAN, &[C(ty), C(ty)]);
    }
    for op in [
        "SQRT",
        "SIN",
        "COS",
        "TAN",
        "ASIN",
        "ACOS",
        "ATAN",
        "COT",
        "EXP",
        "LN",
        "LOG",
        "DEGREES",
        "RADIANS",
        "CEIL_DOUBLE",
        "FLOOR_DOUBLE",
        "ROUND_DOUBLE_ZERO_SCALE",
    ] {
        bench.op(&format!("math {op}"), op, S::DOUBLE, &[C(S::DOUBLE)]);
    }
    for op in ["ATAN2", "POWER"] {
        // most powers of the usual numbers are NaN, 0 or infinite
        bench.case(&format!("math {op}"), |w| {
            let [x, y] = [1, 2].map(|seed| {
                w.column(Column::new(S::DOUBLE, seed, 10, |random| {
                    ((random % 100_000) as f64 / 10_000.0).to_bits() as i128
                }))
            });
            w.call(op, S::DOUBLE, &[x, y])
        });
    }
    for op in [
        "ROUND_DOUBLE",
        "ROUND_HALF_EVEN_DOUBLE",
        "ROUND_DOWN_DOUBLE",
        "ROUND_UP_DOUBLE",
    ] {
        bench.op(
            &format!("math {op}"),
            op,
            S::DOUBLE,
            &[C(S::DOUBLE), K(S::INT, 1)],
        );
    }
    for from in [
        S::BYTE,
        S::SHORT,
        S::INT,
        S::LONG,
        S::FLOAT,
        S::DOUBLE,
        S::DATE,
        S::TIMESTAMP_MICRO,
        S::BOOLEAN,
    ] {
        for to in [
            S::SHORT,
            S::INT,
            S::LONG,
            S::FLOAT,
            S::DOUBLE,
            S::DATE,
            S::TIMESTAMP_MICRO,
            S::TIMESTAMP_NANO,
            S::BOOLEAN,
        ] {
            if from != to {
                bench.op(&format!("cast {from} to {to}"), "CAST", to, &[C(from)]);
            }
        }
    }
    // a letter is no number, and fails
    bench.case("cast CHAR to INT", |w| {
        let digit = |random| (b'0' as u64 + random % 10) as i128;
        let x = w.column(Column::new(S::CHAR, 1, 0, digit));
        w.call("CAST", S::INT, &[x])
    });
    let long = |value| K(S::LONG, value);
    bench.op(
        "set IN_LONG 3",
        "IN_LONG",
        S::BOOLEAN,
        &[C(S::LONG), long(1), long(20), long(300)],
    );
    let many: Vec<Arg> = [C(S::LONG)]
        .into_iter()
        .chain((0..40).map(|x| long(x * 1_000)))
        .collect();
    bench.op("set IN_LONG 40", "IN_LONG", S::BOOLEAN, &many);
    bench.op(
        "set SWITCH_KEY 3",
        "SWITCH_KEY",
        S::INT,
        &[C(S::LONG), long(1), long(20), long(300)],
    );
    bench.op(
        "set IN_DOUBLE 3",
        "IN_DOUBLE",
        S::BOOLEAN,
        &[C(S::DOUBLE), double(1.0), double(2.0), double(3.0)],
    );
    bench.op(
        "set BETWEEN LONG",
        "BETWEEN",
        S::BOOLEAN,
        &[C(S::LONG), long(1), long(1_000_000)],
    );
}

unsafe extern "C" {
    fn qdb_expr_register_date_locale(address: *const u8, size: i64) -> i64;
}

/// Registers the locale of number 0, as Java does before it prints a date: it
/// has the names of the zone UTC, and one name for all months and weekdays.
fn register_locale() {
    let text = |bytes: &mut Vec<u8>, text: &str| {
        bytes.extend((text.len() as i32).to_le_bytes());
        bytes.extend(text.encode_utf16().flat_map(u16::to_le_bytes));
    };
    let mut bytes = vec![];
    for name in ["UTC", "MAY", "MONDAY", "AM", "AD"] {
        bytes.extend(1i32.to_le_bytes());
        bytes.extend((name.as_bytes()[0] as u16).to_le_bytes());
        bytes.extend(0i32.to_le_bytes());
        text(&mut bytes, name);
    }
    for (name, count) in [
        ("May", 12i32),
        ("May", 12),
        ("Monday", 8),
        ("Mon", 8),
        ("AM", 2),
        ("AD", 2),
    ] {
        bytes.extend(count.to_le_bytes());
        for _ in 0..count {
            text(&mut bytes, name);
        }
    }
    // SAFETY: the call reads the bytes and keeps none.
    let number = unsafe { qdb_expr_register_date_locale(bytes.as_ptr(), bytes.len() as i64) };
    assert_eq!(number, 0, "the number of the locale");
}

fn times(bench: &Bench) {
    use SqlType as S;
    register_locale();
    for (kind, ty) in [("micro", S::TIMESTAMP_MICRO), ("nano", S::TIMESTAMP_NANO)] {
        for op in [
            "YEAR",
            "MONTH",
            "DAY",
            "HOUR",
            "MINUTE",
            "SECOND",
            "MILLIS",
            "MICROS",
            "NANOS",
            "DAYS_IN_MONTH",
            "DAY_OF_WEEK",
            "DAY_OF_WEEK_SUNDAY_FIRST",
            "WEEK_OF_YEAR",
        ] {
            bench.op(&format!("time {op} {kind}"), op, S::INT, &[C(ty)]);
        }
        for op in ["IS_LEAP_YEAR", "IS_END_OF_MONTH"] {
            bench.op(&format!("time {op} {kind}"), op, S::BOOLEAN, &[C(ty)]);
        }
        for unit in ["quarter", "epoch", "doy", "century"] {
            let result = if unit == "epoch" { S::LONG } else { S::INT };
            bench.op(
                &format!("time EXTRACT {unit} {kind}"),
                "EXTRACT",
                result,
                &[T(S::STRING, unit), C(ty)],
            );
        }
        for unit in ["hour", "day", "week", "month", "quarter", "year"] {
            bench.op(
                &format!("time DATE_TRUNC {unit} {kind}"),
                "DATE_TRUNC",
                ty,
                &[T(S::STRING, unit), C(ty)],
            );
        }
        for unit in ["15m", "5M"] {
            bench.op(
                &format!("time TIMESTAMP_FLOOR {unit} {kind}"),
                "TIMESTAMP_FLOOR",
                ty,
                &[T(S::STRING, unit), C(ty)],
            );
        }
        bench.op(
            &format!("time TIMESTAMP_CEIL h {kind}"),
            "TIMESTAMP_CEIL",
            ty,
            &[K(S::CHAR, b'h' as i128), C(ty)],
        );
        for unit in *b"hdMy" {
            let name = unit as char;
            let unit = K(S::CHAR, unit as i128);
            bench.op(
                &format!("time DATEADD {name} {kind}"),
                "DATEADD",
                ty,
                &[unit, C(S::INT), C(ty)],
            );
            bench.op(
                &format!("time DATEADD {name} const {kind}"),
                "DATEADD",
                ty,
                &[unit, K(S::INT, 3), C(ty)],
            );
            bench.op(
                &format!("time DATEDIFF {name} {kind}"),
                "DATEDIFF",
                S::LONG,
                &[unit, C(ty), C(ty)],
            );
        }
        bench.op(
            &format!("time EQ_TIMESTAMP {kind}"),
            "EQ_TIMESTAMP",
            S::BOOLEAN,
            &[C(ty), C(ty)],
        );
        bench.op(
            &format!("time LT_TIMESTAMP const {kind}"),
            "LT_TIMESTAMP",
            S::BOOLEAN,
            &[C(ty), K(ty, YEAR_2024 as i128)],
        );
        for text in [S::VARCHAR, S::STRING] {
            bench.op(&format!("time CAST {text} {kind}"), "CAST", text, &[C(ty)]);
        }
        for op in ["TO_TIMEZONE", "TO_UTC"] {
            bench.op_with(
                &format!("time {op} offset {kind}"),
                op,
                0,
                ty,
                &[C(ty), T(S::STRING, "+02:00")],
                &[0, 7],
            );
        }
    }
    bench.op_with(
        "time TO_STR",
        "TO_STR",
        0,
        S::STRING,
        &[C(S::TIMESTAMP_MICRO), T(S::STRING, "yyyy-MM-dd HH:mm:ss")],
        &[0, 2_000, 0],
    );
    bench.case("time CAST VARCHAR to TIMESTAMP", |w| {
        let text = w.column(Column::of_texts(S::VARCHAR, 1, |random| {
            format!(
                "2024-{:02}-{:02}T{:02}:10:11.{:06}Z",
                random % 12 + 1,
                random % 28 + 1,
                random % 24,
                random % 1_000_000
            )
        }));
        w.call("CAST", S::TIMESTAMP_MICRO, &[text])
    });
    // Monotonic designated-timestamp workloads (10 ms step -> ~10 s per 1024-row batch).
    for (kind, ty, step) in [
        ("micro", S::TIMESTAMP_MICRO, 10_000i64),
        ("nano", S::TIMESTAMP_NANO, 10_000_000i64),
    ] {
        for unit in ["hour", "day", "month", "year"] {
            bench.case(&format!("sorted DATE_TRUNC {unit} {kind}"), |w| {
                let ts = w.column(Column::of_sorted_timestamps(ty, step));
                let u = w.text(S::STRING, unit);
                w.call("DATE_TRUNC", ty, &[u, ts])
            });
        }
        for unit in ["15m", "5M"] {
            bench.case(&format!("sorted TIMESTAMP_FLOOR {unit} {kind}"), |w| {
                let ts = w.column(Column::of_sorted_timestamps(ty, step));
                let u = w.text(S::STRING, unit);
                w.call("TIMESTAMP_FLOOR", ty, &[u, ts])
            });
        }
        for op in ["YEAR", "MONTH", "HOUR", "WEEK_OF_YEAR"] {
            bench.case(&format!("sorted {op} {kind}"), |w| {
                let ts = w.column(Column::of_sorted_timestamps(ty, step));
                w.call(op, S::INT, &[ts])
            });
        }
        bench.case(&format!("sorted EXTRACT doy {kind}"), |w| {
            let ts = w.column(Column::of_sorted_timestamps(ty, step));
            let u = w.text(S::STRING, "doy");
            w.call("EXTRACT", S::INT, &[u, ts])
        });
        bench.case(&format!("sorted TO_TIMEZONE offset {kind}"), |w| {
            let ts = w.column(Column::of_sorted_timestamps(ty, step));
            let tz = w.text(S::STRING, "+02:00");
            w.call_with("TO_TIMEZONE", 0, ty, &[ts, tz], &[0, 7])
        });
    }
}

fn wides(bench: &Bench) {
    use SqlType as S;
    for (op, ty) in [
        ("UUID", S::UUID),
        ("LONG128", S::LONG128),
        ("LONG256", S::LONG256),
    ] {
        let eq = &format!("EQ_{op}");
        bench.op(&format!("wide {eq}"), eq, S::BOOLEAN, &[C(ty), C(ty)]);
        bench.op(
            &format!("wide {eq} const"),
            eq,
            S::BOOLEAN,
            &[C(ty), K(ty, 77)],
        );
        bench.op(
            &format!("wide COALESCE {op}"),
            "COALESCE",
            ty,
            &[C(ty), C(ty)],
        );
    }
    bench.op(
        "wide LT_LONG256",
        "LT_LONG256",
        S::BOOLEAN,
        &[C(S::LONG256), C(S::LONG256)],
    );
    bench.op(
        "wide ADD_LONG256",
        "ADD_LONG256",
        S::LONG256,
        &[C(S::LONG256), C(S::LONG256)],
    );
    bench.op(
        "wide TO_UUID",
        "TO_UUID",
        S::UUID,
        &[C(S::LONG), C(S::LONG)],
    );
    for text in [S::VARCHAR, S::STRING] {
        bench.op(
            &format!("wide CAST UUID to {text}"),
            "CAST",
            text,
            &[C(S::UUID)],
        );
        bench.op(
            &format!("wide CAST LONG256 to {text}"),
            "CAST",
            text,
            &[C(S::LONG256)],
        );
        bench.op(
            &format!("wide CAST IPV4 to {text}"),
            "CAST",
            text,
            &[C(S::IPV4)],
        );
    }
    bench.case("wide CAST VARCHAR to UUID", |w| {
        let text = w.column(Column::of_texts(S::VARCHAR, 1, |random| {
            let (a, b) = (random, mix(random));
            format!(
                "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
                a as u32,
                a >> 48,
                a >> 32 & 0xFFFF,
                b >> 48,
                b & 0xFFFF_FFFF_FFFF
            )
        }));
        w.call("CAST", S::UUID, &[text])
    });
    bench.case("wide CAST VARCHAR to IPV4", |w| {
        let text = w.column(Column::of_texts(S::VARCHAR, 1, |random| {
            std::net::Ipv4Addr::from(random as u32 | 1).to_string()
        }));
        w.call("CAST", S::IPV4, &[text])
    });
    for op in ["EQ_IPV4", "LT_IPV4"] {
        bench.op(
            &format!("wide {op}"),
            op,
            S::BOOLEAN,
            &[C(S::IPV4), C(S::IPV4)],
        );
    }
    bench.op(
        "wide IPV4_MINUS_IPV4",
        "IPV4_MINUS_IPV4",
        S::LONG,
        &[C(S::IPV4), C(S::IPV4)],
    );
    bench.op(
        "wide IPV4_PLUS_INT",
        "IPV4_PLUS_INT",
        S::IPV4,
        &[C(S::IPV4), C(S::INT)],
    );
    let d = S::DOUBLE;
    let double = |value: f64| K(d, value.to_bits() as i128);
    bench.op(
        "place WITHIN_BOX",
        "WITHIN_BOX",
        S::BOOLEAN,
        &[
            C(d),
            C(d),
            double(-90.0),
            double(-90.0),
            double(90.0),
            double(90.0),
        ],
    );
    bench.op(
        "place WITHIN_RADIUS",
        "WITHIN_RADIUS",
        S::BOOLEAN,
        &[C(d), C(d), double(0.0), double(0.0), double(900.0)],
    );
    bench.op("finance MID_PRICE", "MID_PRICE", d, &[C(d), C(d)]);
    bench.op("finance SPREAD_BPS", "SPREAD_BPS", d, &[C(d), C(d)]);
    bench.op(
        "finance WEIGHTED_MID_PRICE",
        "WEIGHTED_MID_PRICE",
        d,
        &[C(d), C(d), C(d), C(d)],
    );
    bench.op(
        "finance L2PRICE 2",
        "L2PRICE",
        d,
        &[C(d), C(d), C(d), C(d), C(d)],
    );
}

/// The operations of texts of one encoding, short words or texts of about 25
/// letters, whose first 22 all rows share.
fn texts(bench: &Bench) {
    use SqlType as S;
    let (boolean, int) = (S::BOOLEAN, S::INT);
    for ty in [S::VARCHAR, S::STRING] {
        let is_utf8 = ty == S::VARCHAR;
        let name = |varchar, string| if is_utf8 { varchar } else { string };
        let other = if is_utf8 { S::STRING } else { S::VARCHAR };
        for (length, is_short) in [(9, true), (25, false)] {
            let column = |seed| {
                Column::of_texts(ty, seed, move |random| {
                    if is_short {
                        word(random).to_string()
                    } else {
                        format!("a common prefix of 20 {}", random % 20)
                    }
                })
            };
            // a call of the first `columns` columns and of the texts and numbers
            let call = |label: &str,
                        op: &str,
                        result: SqlType,
                        columns: u64,
                        rest: &[Arg],
                        imms: &[i64]| {
                bench.case(&format!("text {ty}/{length} {label}"), |w| {
                    let mut args: Vec<u16> =
                        (0..columns).map(|seed| w.column(column(seed))).collect();
                    for arg in rest {
                        args.push(match *arg {
                            K(ty, value) => w.constant(ty, value),
                            T(ty, text) => w.text(ty, text),
                            C(_) => unreachable!("a column among the constants"),
                        });
                    }
                    w.call_with(op, 0, result, &args, imms)
                });
            };
            let t = |text| T(ty, text);
            let constant = t(if is_short {
                "grapes"
            } else {
                "a common prefix of 20 7"
            });
            let n = |value| K(int, value);
            let (eq, lt) = (name("EQ_VARCHAR", "EQ_STR"), name("LT_VARCHAR", "LT_STR"));
            const LIMIT: i64 = 1 << 20;
            let some = [t("bee"), t("fig"), t("zz"), t("a common prefix of 20 7")];
            let many: Vec<Arg> = [
                "q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8", "q9", "r1", "r2", "r3", "r4", "r5",
                "r6", "r7", "r8", "r9", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "t1",
                "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9",
            ]
            .map(t)
            .into_iter()
            .chain(some)
            .collect();
            let is_in = name("IN_VARCHAR", "IN_STR");
            call("scan", eq, boolean, 1, &[K(S::NULL, 0)], &[]);
            call("eq column", eq, boolean, 2, &[], &[]);
            call("eq constant", eq, boolean, 1, &[constant], &[]);
            call("lt column", lt, boolean, 2, &[], &[]);
            call("lt constant", lt, boolean, 1, &[constant], &[]);
            call("in 4", is_in, boolean, 1, &some, &[]);
            call("in 40", is_in, boolean, 1, &many, &[]);
            call(
                "length",
                name("LENGTH_VARCHAR", "LENGTH_STR"),
                int,
                1,
                &[],
                &[],
            );
            call("left", "LEFT", ty, 1, &[n(3)], &[]);
            if !is_utf8 {
                call("substring", "SUBSTRING", ty, 1, &[n(2), n(3)], &[]);
            }
            call("cast", "CAST", other, 1, &[], &[]);
            call("lower", "LOWER", S::STRING, 1, &[], &[]);
            call("trim", "TRIM", ty, 1, &[], &[]);
            call("quote_ident", "QUOTE_IDENT", ty, 1, &[], &[]);
            call("lpad", "LPAD", ty, 1, &[n(30)], &[LIMIT]);
            call("replace", "REPLACE", ty, 1, &[t("e"), t("--")], &[LIMIT]);
            call("starts_with", "STARTS_WITH", boolean, 1, &[t("a c")], &[]);
            call("strpos", "STRPOS", int, 1, &[t("fix")], &[]);
            call("split_part", "SPLIT_PART", ty, 1, &[t(" "), n(2)], &[LIMIT]);
            call("nullif", "NULLIF", ty, 2, &[], &[]);
            call("coalesce", "COALESCE", ty, 2, &[], &[]);
            call("concat", "CONCAT", S::STRING, 2, &[t(" of ")], &[LIMIT]);
            call("parse", "CAST", S::DOUBLE, 1, &[], &[]);
            call("like prefix", "LIKE", boolean, 1, &[t("a comm%")], &[]);
            call("like inside", "LIKE", boolean, 1, &[t("%pp%")], &[]);
            call("like two", "LIKE", boolean, 1, &[t("%e%an%")], &[]);
            call("ilike inside", "ILIKE", boolean, 1, &[t("%PP%")], &[]);
            call(
                "match",
                "MATCH",
                boolean,
                1,
                &[t("[a-f]+x 1?[0-5]$|pp")],
                &[0],
            );
            call(
                "match look",
                "MATCH",
                boolean,
                1,
                &[t("(?<=of )2|p(?=p)")],
                &[0],
            );
            call(
                "match literal",
                "MATCH",
                boolean,
                1,
                &[t(".*needle.*")],
                &[0],
            );
            call(
                "match literal ci",
                "MATCH",
                boolean,
                1,
                &[t("(?i).*NEEDLE.*")],
                &[0],
            );
            call("md5", "MD5", S::VARCHAR, 1, &[], &[]);
            call("sha256", "SHA256", S::VARCHAR, 1, &[], &[]);
        }
        for (digits, limit) in [("4", 10_000u64), ("19", u64::MAX)] {
            bench.case(&format!("text {ty} of LONG of {digits} digits"), |w| {
                let x = w.column(Column::new(S::LONG, 1, 10, |random| {
                    ((random % limit) >> 1) as i128
                }));
                w.call("CAST", ty, &[x])
            });
            bench.case(&format!("text {ty} of {digits} digits to LONG"), |w| {
                let x = w.column(Column::of_texts(ty, 1, |random| {
                    ((random % limit) >> 1).to_string()
                }));
                w.call("CAST", S::LONG, &[x])
            });
        }
        for (digits, value) in [
            (
                "5",
                (|random| (random % 100_000) as f64 / 100.0) as fn(u64) -> f64,
            ),
            ("17", |random| (random >> 11) as f64 / (1u64 << 53) as f64),
        ] {
            bench.case(&format!("text {ty} of DOUBLE of {digits} digits"), |w| {
                let x = w.column(Column::new(S::DOUBLE, 1, 10, |random| {
                    value(random).to_bits() as i128
                }));
                w.call("CAST", ty, &[x])
            });
            bench.case(&format!("text {ty} of {digits} digits to DOUBLE"), |w| {
                let x = w.column(Column::of_texts(ty, 1, |random| value(random).to_string()));
                w.call("CAST", S::DOUBLE, &[x])
            });
        }
    }
}

fn symbols(bench: &Bench) {
    use SqlType as S;
    for (label, other) in [("one", 1), ("another", 2)] {
        bench.case(&format!("symbol EQ_SYMBOL {label} dictionary"), |w| {
            let args = [
                w.column(Column::of_symbols(0, 1)),
                w.column(Column::of_symbols(1, other)),
            ];
            w.call("EQ_SYMBOL", S::BOOLEAN, &args)
        });
    }
    for (op, ty) in [
        ("EQ_SYMBOL_STR", S::BOOLEAN),
        ("LENGTH_SYMBOL", S::INT),
        ("CONCAT", S::STRING),
        ("CAST", S::VARCHAR),
    ] {
        bench.case(&format!("symbol {op}"), |w| {
            let symbol = w.column(Column::of_symbols(0, 1));
            let args = match op {
                "LENGTH_SYMBOL" | "CAST" => vec![symbol],
                _ => vec![symbol, w.text(S::STRING, "symbol7")],
            };
            w.call(op, ty, &args)
        });
    }
    bench.case("symbol IS NULL", |w| {
        let symbol = w.column(Column::of_symbols(0, 1));
        let null = w.constant(S::NULL, 0);
        w.call("EQ_SYMBOL_STR", S::BOOLEAN, &[symbol, null])
    });
}

/// Random calls, alone and several in a row, whose order matters.
fn draws(bench: &Bench) {
    use SqlType as S;
    // `rnd_int(0, 9, 0) < limit`
    fn below(w: &mut Writer, limit: i128) -> u16 {
        let args = [
            w.constant(S::LONG, 0),
            w.constant(S::LONG, 9),
            w.constant(S::INT, 0),
        ];
        let args = [
            w.call("RND_RANGE", S::INT, &args),
            w.constant(S::INT, limit),
        ];
        w.call("LT_INT", S::BOOLEAN, &args)
    }
    bench.case("random one call", |w| below(w, 7));
    bench.case("random sum of two calls", |w| {
        let mut number = || w.call("RND_NUMBER", S::INT, &[]);
        let args = [number(), number()];
        w.call("ADD_INT", S::INT, &args)
    });
    bench.case("random AND of two calls", |w| {
        let args = [below(w, 7), below(w, 5)];
        w.call("AND", S::BOOLEAN, &args)
    });
    bench.case("random CASE by a column", |w| {
        let args = [w.column(usual(S::BOOLEAN, 0)), below(w, 7), below(w, 5)];
        w.call("CASE", S::BOOLEAN, &args)
    });
}

/// The operations that queries rarely have, one shape of each.
fn others(bench: &Bench) {
    use SqlType as S;
    let (boolean, int, long, double) = (S::BOOLEAN, S::INT, S::LONG, S::DOUBLE);
    let (varchar, string) = (S::VARCHAR, S::STRING);
    let (micro, ipv4, uuid) = (S::TIMESTAMP_MICRO, S::IPV4, S::UUID);
    let t = |text| T(string, text);
    let n = |value| K(int, value);
    const LIMIT: i64 = 1 << 20;
    let cases: &[(&str, SqlType, &[Arg], &[i64])] = &[
        ("BITWISE_AND_LONG", long, &[C(long), C(long)], &[]),
        ("BITWISE_XOR_INT", int, &[C(int), C(int)], &[]),
        ("BITWISE_NOT_LONG", long, &[C(long)], &[]),
        (
            "GEO_DISTANCE_METERS",
            double,
            &[C(double); 4],
            &[1, 2, 3, 4],
        ),
        (
            "GEO_WITHIN_RADIUS_LATLON",
            boolean,
            &[C(double); 5],
            &[1, 2, 3, 4, 5],
        ),
        ("NETMASK", ipv4, &[T(varchar, "33.1.8.43/24")], &[]),
        (
            "IPV4_CONTAINED_BY",
            boolean,
            &[C(ipv4), t("33.1.8.43/24")],
            &[1, 2],
        ),
        (
            "IN_LONG",
            boolean,
            &[C(long), K(long, 1), K(long, 2), K(long, 3)],
            &[],
        ),
        (
            "IN_CHAR",
            boolean,
            &[C(S::CHAR), K(S::CHAR, 97), K(S::CHAR, 98)],
            &[],
        ),
        ("IN_IPV4", boolean, &[C(ipv4), K(ipv4, 5), K(ipv4, 9)], &[]),
        ("IN_UUID", boolean, &[C(uuid), K(uuid, 5), K(uuid, 9)], &[]),
        (
            "IN_LONG256",
            boolean,
            &[C(S::LONG256), K(S::LONG256, 5)],
            &[],
        ),
        ("EQ_UUID_STR", boolean, &[C(uuid), C(varchar)], &[]),
        ("EQ_LONG_CHAR", boolean, &[C(long), C(S::CHAR)], &[]),
        ("EQ_BOOLEAN_CHAR", boolean, &[C(boolean), C(S::CHAR)], &[]),
        ("LT_CHAR", boolean, &[C(S::CHAR), C(S::CHAR)], &[]),
        (
            "TO_LONG256",
            S::LONG256,
            &[C(long), C(long), C(long), C(long)],
            &[],
        ),
        (
            "MAKE_GEOHASH",
            S::geohash(30),
            &[C(double), C(double), n(30)],
            &[],
        ),
        (
            "EQ_GEOHASH",
            boolean,
            &[C(S::geohash(30)), C(S::geohash(30))],
            &[],
        ),
        (
            "DATEADD_WITH_TIMEZONE",
            micro,
            &[C(micro), n(1), K(S::CHAR, b'M' as i128), t("+02:00")],
            &[0; 4],
        ),
        (
            "TIMESTAMP_FLOOR_OFFSET",
            micro,
            &[t("1d"), C(micro), K(micro, 0), t("00:30"), t("+02:00")],
            &[0; 3],
        ),
        (
            "TIMESTAMP_FLOOR_OFFSET_UTC",
            micro,
            &[t("1h"), C(micro), K(micro, 0), t("00:30"), t("+02:00")],
            &[0; 3],
        ),
        (
            "TIMESTAMP_FLOOR_FROM",
            micro,
            &[t("7d"), C(micro), K(micro, 0)],
            &[0; 3],
        ),
        ("LENGTH_BYTES", int, &[C(varchar)], &[]),
        ("RPAD", varchar, &[C(varchar), n(30)], &[LIMIT]),
        ("UPPER", string, &[C(varchar)], &[]),
        ("GLOB", boolean, &[C(varchar), T(varchar, "*pp*")], &[]),
        ("SHA1", varchar, &[C(varchar)], &[]),
        (
            "NOT_EQ_ALL",
            boolean,
            &[C(varchar), T(varchar, "fig"), T(varchar, "zz")],
            &[],
        ),
        (
            "REGEXP_REPLACE",
            varchar,
            &[C(varchar), t("^(p*)(.*)$"), t("$1")],
            &[1, 2, 3, 4],
        ),
        ("CHOOSE", int, &[n(2), C(int), C(int)], &[]),
    ];
    for (op, result, args, imms) in cases {
        bench.op_with(&format!("other {op}"), op, 0, *result, args, imms);
    }
    // the array of each row holds the values of four columns
    let array = S::double_array(1);
    let cases: &[(&str, SqlType, usize, &[i64])] = &[
        ("ARRAY_LITERAL", array, 0, &[]),
        ("ARRAY_SUM", double, 1, &[]),
        ("ARRAY_AVG", double, 1, &[]),
        ("ARRAY_COUNT", int, 1, &[]),
        ("ARRAY_MAX", double, 1, &[]),
        ("ARRAY_STDDEV_SAMP", double, 1, &[]),
        ("ARRAY_DOT_PRODUCT", double, 2, &[1]),
        ("ARRAY_NEG", array, 1, &[LIMIT]),
        ("ARRAY_ADD", array, 2, &[1, LIMIT]),
        ("ARRAY_CUM_SUM", array, 1, &[LIMIT]),
        ("ARRAY_REVERSE", array, 1, &[LIMIT]),
        ("ARRAY_SORT", array, 1, &[LIMIT]),
        ("ARRAY_EQ", boolean, 2, &[]),
    ];
    for &(op, result, count, extra) in cases {
        bench.case(&format!("other {op} of 4"), |w| {
            let mut arrays = vec![];
            for _ in 0..count.max(1) {
                let values: Vec<u16> = (0..4).map(|seed| w.column(usual(double, seed))).collect();
                arrays.push(w.call_with("ARRAY_LITERAL", 0, array, &values, &[4]));
            }
            match count {
                0 => arrays[0],
                _ => w.call_with(op, 0, result, &arrays, extra),
            }
        });
    }
    // Stored 1D DOUBLE[] columns (without ARRAY_LITERAL construction cost).
    let stored_cases: &[(&str, SqlType, usize, &[i64])] = &[
        ("ARRAY_SUM", double, 1, &[]),
        ("ARRAY_AVG", double, 1, &[]),
        ("ARRAY_COUNT", int, 1, &[]),
        ("ARRAY_MAX", double, 1, &[]),
        ("ARRAY_MIN", double, 1, &[]),
        ("ARRAY_DOT_PRODUCT", double, 2, &[1]),
        ("ARRAY_NEG", array, 1, &[LIMIT]),
        ("ARRAY_ADD", array, 2, &[1, LIMIT]),
        ("ARRAY_CUM_SUM", array, 1, &[LIMIT]),
        ("ARRAY_EQ", boolean, 2, &[]),
    ];
    for &(op, result, count, extra) in stored_cases {
        bench.case(&format!("array1d {op} of 4"), |w| {
            let args: Vec<u16> = (0..count)
                .map(|seed| w.column(Column::of_arrays_1d(seed as u64 + 10, 4)))
                .collect();
            w.call_with(op, 0, result, &args, extra)
        });
    }
    bench.case("array1d ARRAY_SUBSCRIPT of 4", |w| {
        let arr = w.column(Column::of_arrays_1d(10, 4));
        let idx = w.constant(int, 2);
        w.call_with("ARRAY_SUBSCRIPT", 0, double, &[arr, idx], &[1])
    });
}

/// A decimal column of values of up to `digits` digits, a tenth of them NULL.
fn dec(precision: u32, scale: u32, digits: u32, seed: u64) -> Column {
    let limit = 10i128.pow(digits.min(18));
    let factor = 10i128.pow(digits.saturating_sub(18).min(18));
    Column::new(
        SqlType::decimal(precision, scale),
        seed,
        10,
        move |random| (random as i64 as i128 % limit) * factor,
    )
}

fn decimals(bench: &Bench) {
    let ty = SqlType::decimal;
    // the types of the operands; the result in the type SQL gives it, and in that
    // of its digits, as an aggregate reads it
    for (name, a, b) in [
        ("d32*d32", (9, 2), (9, 2)),
        ("d64*d32", (10, 2), (8, 2)),
        ("d64*d64", (15, 2), (16, 2)),
        ("d128*d64", (31, 4), (16, 2)),
        ("d128*d128", (30, 4), (30, 4)),
    ] {
        for kind in ["wide", "narrow"] {
            let read = |w: &mut Writer, product| {
                if kind == "narrow" {
                    w.call("READ", ty(a.0 + b.0, a.1 + b.1), &[product])
                } else {
                    product
                }
            };
            bench.case(&format!("decimal mul {name} {kind}"), |w| {
                let x = w.column(dec(a.0, a.1, a.0, 1));
                let y = w.column(dec(b.0, b.1, b.0, 2));
                let product = w.call("MUL_DECIMAL", ty(76, a.1 + b.1), &[x, y]);
                read(w, product)
            });
            bench.case(&format!("decimal mul {name} const {kind}"), |w| {
                let x = w.column(dec(a.0, a.1, a.0, 1));
                let y = w.constant(ty(b.0, b.1), 105);
                let product = w.call("MUL_DECIMAL", ty(76, a.1 + b.1), &[x, y]);
                read(w, product)
            });
        }
    }
    for (name, a, b) in [
        ("d32+d32", (9, 2), (9, 2)),
        ("d32+d32 scaled", (9, 2), (9, 4)),
        ("d64+d64", (15, 2), (15, 2)),
        ("d64+d64 scaled", (15, 2), (15, 4)),
        ("d128+d128", (30, 4), (30, 4)),
        ("d128+d64 scaled", (30, 4), (15, 2)),
        ("d256+d256", (60, 4), (60, 4)),
    ] {
        let scale = a.1.max(b.1);
        let precision = (a.0 - a.1).max(b.0 - b.1) + scale + 1;
        for op in ["ADD_DECIMAL", "SUB_DECIMAL"] {
            bench.case(&format!("decimal {op} {name}"), |w| {
                let x = w.column(dec(a.0, a.1, a.0, 1));
                let y = w.column(dec(b.0, b.1, b.0, 2));
                w.call(op, ty(precision, scale), &[x, y])
            });
        }
    }
    for kind in ["wide", "narrow"] {
        let read = |w: &mut Writer, value| {
            if kind == "narrow" {
                w.call("READ", ty(32, 4), &[value])
            } else {
                value
            }
        };
        let volume = |w: &mut Writer| {
            let price = w.column(dec(15, 2, 7, 1));
            let one = w.constant(ty(1, 0), 1);
            let disc = w.column(dec(15, 2, 1, 2));
            let rest = w.call("SUB_DECIMAL", ty(16, 2), &[one, disc]);
            w.call("MUL_DECIMAL", ty(76, 4), &[price, rest])
        };
        bench.case(&format!("decimal price*(1-disc) {kind}"), |w| {
            let volume = volume(w);
            read(w, volume)
        });
        bench.case(&format!("decimal price*(1-disc)*(1+tax) {kind}"), |w| {
            let volume = volume(w);
            let one = w.constant(ty(1, 0), 1);
            let tax = w.column(dec(15, 2, 1, 3));
            let rest = w.call("ADD_DECIMAL", ty(16, 2), &[one, tax]);
            let charge = w.call("MUL_DECIMAL", ty(76, 6), &[volume, rest]);
            w.call(
                "READ",
                ty(if kind == "narrow" { 47 } else { 76 }, 6),
                &[charge],
            )
        });
        bench.case(&format!("decimal price*(1-disc)-cost*qty {kind}"), |w| {
            let volume = volume(w);
            let cost = w.column(dec(15, 2, 5, 3));
            let qty = w.column(dec(15, 2, 3, 4));
            let spent = w.call("MUL_DECIMAL", ty(76, 4), &[cost, qty]);
            let profit = w.call("SUB_DECIMAL", ty(76, 4), &[volume, spent]);
            read(w, profit)
        });
        for (often, every) in [("", 4), (" rarely", 64)] {
            bench.case(
                &format!("decimal case when price*(1-disc) else 0{often} {kind}"),
                |w| {
                    let when = w.column(Column::new(SqlType::BOOLEAN, 7, 0, move |random| {
                        (random % every == 0) as i128
                    }));
                    let volume = volume(w);
                    let zero = w.constant(SqlType::INT, 0);
                    let value = w.call("CASE", ty(76, 4), &[when, volume, zero]);
                    read(w, value)
                },
            );
        }
    }
    for (name, precision, scale, digits) in [
        ("d32", 9, 2, 9),
        ("d64", 15, 4, 15),
        ("d64 full", 18, 4, 18),
        ("d128", 31, 4, 12),
        ("d128 full", 38, 4, 36),
        ("d256", 60, 4, 12),
        ("d256 full", 60, 4, 36),
    ] {
        let column = |seed| dec(precision, scale, digits, seed);
        let own = ty(precision, scale);
        for op in ["ABS_DECIMAL", "NEG_DECIMAL", "SIGN_DECIMAL"] {
            bench.case(&format!("decimal {op} {name}"), |w| {
                let x = w.column(column(1));
                w.call(op, if op == "SIGN_DECIMAL" { ty(1, 0) } else { own }, &[x])
            });
        }
        for op in ["EQ_DECIMAL", "LT_DECIMAL"] {
            bench.case(&format!("decimal {op} {name}"), |w| {
                let (x, y) = (w.column(column(1)), w.column(column(2)));
                w.call(op, SqlType::BOOLEAN, &[x, y])
            });
            bench.case(&format!("decimal {op} {name} const"), |w| {
                let (x, y) = (w.column(column(1)), w.constant(own, 1_000));
                w.call(op, SqlType::BOOLEAN, &[x, y])
            });
            bench.case(&format!("decimal {op} {name} const scaled"), |w| {
                let (x, y) = (w.column(column(1)), w.constant(ty(2, 0), 10));
                w.call(op, SqlType::BOOLEAN, &[x, y])
            });
        }
        bench.case(&format!("decimal BETWEEN {name}"), |w| {
            let x = w.column(column(1));
            let (a, b) = (w.constant(ty(2, 0), 5), w.constant(ty(2, 0), 90));
            w.call("BETWEEN_DECIMAL", SqlType::BOOLEAN, &[x, a, b])
        });
        for op in ["GREATEST", "LEAST", "NULLIF", "COALESCE"] {
            bench.case(&format!("decimal {op} {name}"), |w| {
                let (x, y) = (w.column(column(1)), w.column(column(2)));
                w.call(op, own, &[x, y])
            });
        }
        for op in [
            "ROUND_DECIMAL",
            "ROUND_HALF_EVEN_DECIMAL",
            "ROUND_DOWN_DECIMAL",
        ] {
            bench.case(&format!("decimal {op} {name}"), |w| {
                let (x, places) = (w.column(column(1)), w.constant(SqlType::INT, 1));
                let carry = (op != "ROUND_DOWN_DECIMAL") as u32;
                w.call(op, ty(precision - scale + 1 + carry, 1), &[x, places])
            });
        }
        bench.case(&format!("decimal CEIL_DECIMAL {name}"), |w| {
            let x = w.column(column(1));
            w.call("CEIL_DECIMAL", ty(precision - scale + 1, 0), &[x])
        });
        for op in ["DIV_DECIMAL", "REM_DECIMAL"] {
            bench.case(&format!("decimal {op} {name}"), |w| {
                let (x, y) = (w.column(column(1)), w.column(dec(9, 2, 4, 2)));
                let result = if op == "DIV_DECIMAL" {
                    ty(76, scale + 2)
                } else {
                    own
                };
                w.call(op, result, &[x, y])
            });
        }
        for (target, kind) in [
            (SqlType::DOUBLE, "double"),
            (SqlType::LONG, "long"),
            (ty(76, 4), "d256"),
            (ty(38, scale), "d128"),
            (ty(76, 6), "d256 up"),
            (ty(38, 6), "d128 up"),
            (ty(18, 1), "d64 down"),
        ] {
            bench.case(&format!("decimal CAST {name} to {kind}"), |w| {
                // a cast that drops a digit other than zero fails
                let x = w.column(if kind == "d64 down" {
                    Column::new(own, 1, 10, |random| {
                        (random as i32 as i128 % 1_000_000) * 1_000
                    })
                } else {
                    column(1)
                });
                w.call("CAST", target, &[x])
            });
        }
    }
}
