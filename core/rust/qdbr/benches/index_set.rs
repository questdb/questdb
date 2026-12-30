//! The rows of a dictionary-encoded page that a set of its entries has, by the width of the
//! indexes and the kind of the set, without and with NULLs.
//!
//! `QDB_KERNEL_ISA` names the tier to run.

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use parquet2::encoding::Encoding;
use parquet2::metadata::Descriptor;
use parquet2::page::{DataPageHeader, DataPageHeaderV1};
use parquet2::schema::types::{PhysicalType, PrimitiveType};
use questdbr::allocator::{Accounts, MemTracking};
use questdbr::kernel::simd::{Isa, Tier};
use questdbr::parquet_read::decoders::index_set::{test_rows, IndexSet, RowBits, Scratch};
use questdbr::parquet_read::page::DataPage;
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

const ROWS: usize = 504 * 2_048;
/// The indexes of a bit-packed run, as many as writers put in one.
const RUN: usize = 504;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);
static ACCOUNTS: Accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);

/// SplitMix64 finalizer.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// The tier `QDB_KERNEL_ISA` names, or the CPU's best.
fn tier() -> Tier {
    let isa = std::env::var("QDB_KERNEL_ISA")
        .ok()
        .map(|name| Isa::from_name(&name).expect("QDB_KERNEL_ISA names no tier"))
        .unwrap_or_else(Isa::detect);
    Tier::new(isa).expect("the CPU lacks the tier")
}

/// Bit-packed runs of `values`.
fn encode(values: &[u32], width: usize) -> Vec<u8> {
    let mut encoded = Vec::new();
    for run in values.chunks(RUN) {
        let groups = run.len().div_ceil(8);
        encoded.push((groups << 1 | 1) as u8);
        let start = encoded.len();
        encoded.resize(start + groups * width, 0);
        for (at, value) in run.iter().enumerate() {
            for bit in 0..width {
                let to = at * width + bit;
                encoded[start + to / 8] |= ((value >> bit & 1) as u8) << (to % 8);
            }
        }
    }
    encoded
}

/// The page of `ROWS` rows of random indexes below `entries`, of which one in `nulls` is
/// NULL, if any.
fn page(entries: usize, width: usize, nulls: u64) -> Vec<u8> {
    let mut page = Vec::new();
    let is_valued = |row: u64| nulls == 0 || !mix(row + (1 << 40)).is_multiple_of(nulls);
    let mut values = Vec::new();
    for row in 0..ROWS as u64 {
        if is_valued(row) {
            values.push((mix(row) % entries as u64) as u32);
        }
    }
    if nulls > 0 {
        let present: Vec<u32> = (0..ROWS as u64).map(|row| is_valued(row) as u32).collect();
        let levels = encode(&present, 1);
        page.extend_from_slice(&(levels.len() as u32).to_le_bytes());
        page.extend_from_slice(&levels);
    }
    page.push(width as u8);
    page.extend_from_slice(&encode(&values, width));
    page
}

fn bench(c: &mut Criterion) {
    let allocator = ACCOUNTS.allocator();
    let tier = tier();
    let mut group = c.benchmark_group("index_set");
    group
        .throughput(Throughput::Elements(ROWS as u64))
        .sample_size(20)
        .warm_up_time(Duration::from_millis(100))
        .measurement_time(Duration::from_millis(400));
    let widths = [
        (1, 2),
        (3, 7),
        (6, 50),
        (8, 200),
        (9, 500),
        (12, 2_526),
        (16, 60_000),
        (18, 200_000),
        (20, 1_000_000),
    ];
    let header = DataPageHeader::V1(DataPageHeaderV1 {
        num_values: ROWS as i32,
        encoding: Encoding::RleDictionary.into(),
        definition_level_encoding: Encoding::Rle.into(),
        repetition_level_encoding: Encoding::Rle.into(),
        statistics: None,
    });
    for (width, entries) in widths {
        for (kind, nulls) in [("one", 0), ("some", 0), ("some", 10)] {
            let mut set = IndexSet::new(&allocator);
            set.reset(entries);
            for entry in 0..entries {
                if (kind == "one" && entry == entries / 2)
                    || (kind == "some" && mix(entry as u64 + 77).is_multiple_of(3))
                {
                    set.insert(entry).expect("entry");
                }
            }
            let buffer = page(entries, width, nulls);
            let descriptor = Descriptor {
                primitive_type: PrimitiveType::from_physical("v".to_string(), PhysicalType::Int32),
                max_def_level: (nulls > 0) as i16,
                max_rep_level: 0,
            };
            let page = DataPage {
                buffer: &buffer,
                header: &header,
                descriptor: &descriptor,
                position: None,
                delta_resume: None,
            };
            let mut scratch = Scratch::new(&allocator);
            let mut words = vec![0; ROWS / 64];
            let name = format!("{kind}, 1 NULL in {nulls}");
            let name = if nulls == 0 { kind } else { &name };
            group.bench_function(BenchmarkId::new(name, width), |b| {
                b.iter(|| {
                    words.fill(0);
                    let mut out = RowBits::new(&mut words, 0);
                    test_rows(tier, &page, 0, ROWS, &set, false, &mut scratch, &mut out)
                        .expect("page");
                    black_box(&words);
                })
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
