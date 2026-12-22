//! Throughput of the SEMI/ANTI join key set.
//!
//! - `probe_u64`: random 8-byte keys, tables of 1K (L1-resident), 64K
//!   (L2-resident), 1M and 16M (beyond the caches) distinct keys, probed at
//!   hit ratios of 0, 50 and 100%.
//! - `probe_u32`: the same for random 4-byte keys, 1K and 1M.
//! - `probe_dense`: integer keys from a compact range, the shape of primary
//!   keys: 1K and 1M keys `0..N`, probed with keys from `0..2N`. The set
//!   chooses the DENSE representation for them.
//! - `probe_rows`: KEYROWS sets of 1K and 1M keys with 1 or 4 build rows
//!   each (row references), random (UNCHAINED) and compact (DENSE) keys,
//!   probed at 50% hits until every candidate pair is out, 4,096 pairs per
//!   call.
//! - `probe_summary`: SUMMARY sets of 1K and 1M keys with 4 INT values
//!   each, under `<>` and `<`, random and compact keys, at 50% hits.
//! - `build`: collect and finalize 1M keys, random and sequential, as
//!   KEYSET, KEYROWS and SUMMARY.
//!
//! Every set holds integer keys, as Java creates them for INT and LONG
//! columns. Probes run in batches of 4,096 rows. Run with
//! `cargo bench --bench key_set_probe`; pass a filter such as `probe_u64/1k`
//! to run a subset, and set `QDB_KERNEL_ISA` to `sse2`, `avx2`, `avx512` or
//! `neon` to run a SIMD tier other than the CPU's best.

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use questdbr::allocator::{MemTracking, QdbAllocator};
use questdbr::kernel::keys::Keys;
use questdbr::kernel::simd::Isa;
use questdbr::kernel::unchained::{
    CompareOp, Content, KeyKind, KeySet, ProbeMode, RowCursor, SummarySpec,
};
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

const PROBE_ROWS: usize = 1 << 20;
const BATCH_ROWS: usize = 4_096;
const LANES: usize = 4;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);

fn allocator() -> QdbAllocator {
    QdbAllocator::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0)
}

/// SplitMix64 finalizer: a bijection, so distinct inputs give distinct keys.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// How a case lays out its keys: random 8- or 4-byte keys where build keys
/// are odd and misses even, so the two never meet; or integers from a
/// compact range.
#[derive(Clone, Copy)]
enum KeyGen {
    Random64,
    Random32,
    Dense64,
}

impl KeyGen {
    fn width(self) -> u32 {
        match self {
            KeyGen::Random64 | KeyGen::Dense64 => 8,
            KeyGen::Random32 => 4,
        }
    }

    fn build_key(self, i: u64) -> u64 {
        match self {
            KeyGen::Random64 => mix(i) | 1,
            KeyGen::Random32 => (mix(i) as u32 | 1) as u64,
            KeyGen::Dense64 => i,
        }
    }

    /// Probe row `i` of a table of `n` keys: a build key with probability
    /// `hit_percent`, otherwise a key the build lacks.
    fn probe_key(self, i: u64, n: u64, hit_percent: u64) -> u64 {
        let is_hit = mix(i ^ 0x5555) % 100 < hit_percent;
        match self {
            KeyGen::Dense64 => {
                if is_hit {
                    mix(i) % n
                } else {
                    n + mix(i) % n
                }
            }
            _ if is_hit => self.build_key(mix(i) % n),
            KeyGen::Random64 => mix(i + (1 << 40)) & !1,
            KeyGen::Random32 => (mix(i + (1 << 40)) as u32 & !1) as u64,
        }
    }

    fn bytes(self, keys: impl Iterator<Item = u64>) -> Vec<u8> {
        match self.width() {
            8 => keys.flat_map(|k| k.to_le_bytes()).collect(),
            _ => keys.flat_map(|k| (k as u32).to_le_bytes()).collect(),
        }
    }
}

/// The tier `QDB_KERNEL_ISA` names, or the CPU's best.
fn isa() -> Isa {
    std::env::var("QDB_KERNEL_ISA")
        .ok()
        .map(|name| Isa::from_name(&name).expect("QDB_KERNEL_ISA names no tier"))
        .unwrap_or_else(Isa::detect)
}

fn build_set(gen: KeyGen, n: u64) -> KeySet {
    let width = gen.width();
    let set = KeySet::new(
        allocator(),
        Content::Keys,
        width,
        KeyKind::Integer,
        n,
        LANES as u32,
        isa(),
    )
    .expect("key set");
    let bytes = gen.bytes((0..n).map(|i| gen.build_key(i)));
    let mut lanes: Vec<_> = (0..LANES).map(|_| set.new_lane().expect("lane")).collect();
    for (i, batch) in bytes.chunks(BATCH_ROWS * width as usize).enumerate() {
        let batch = Keys::fixed(batch, width).expect("batch");
        lanes[i % LANES].collect(&batch).expect("collect");
    }
    let refs: Vec<_> = lanes.iter().collect();
    for partition in 0..set.partition_count() {
        set.finalize_partition(partition, &refs).expect("finalize");
    }
    set
}

/// The payload of build row `row` for `content`: the row's index as its
/// reference, or a pseudo-random INT value.
fn payload(content: Content, row: u64) -> Vec<u8> {
    match content {
        Content::Keys => Vec::new(),
        Content::Rows => row.to_le_bytes().to_vec(),
        Content::Summary(_) => (mix(row ^ 0xABCD) as i32).to_le_bytes().to_vec(),
    }
}

/// A KEYROWS or SUMMARY set of `n` keys, `dup` build rows each.
fn build_content_set(gen: KeyGen, content: Content, n: u64, dup: u64) -> KeySet {
    let width = gen.width();
    let rows = n * dup;
    let set = KeySet::new(
        allocator(),
        content,
        width,
        KeyKind::Integer,
        rows,
        LANES as u32,
        isa(),
    )
    .expect("key set");
    let keys = gen.bytes((0..rows).map(|row| gen.build_key(row % n)));
    let values: Vec<u8> = (0..rows).flat_map(|row| payload(content, row)).collect();
    let value_width = values.len() / rows as usize;
    let mut lanes: Vec<_> = (0..LANES).map(|_| set.new_lane().expect("lane")).collect();
    for (i, (batch, values)) in keys
        .chunks(BATCH_ROWS * width as usize)
        .zip(values.chunks(BATCH_ROWS * value_width))
        .enumerate()
    {
        let batch = Keys::fixed(batch, width).expect("batch");
        let column = Keys::fixed(values, value_width as u32).expect("column");
        lanes[i % LANES]
            .collect_payload(&batch, &column)
            .expect("collect");
    }
    let refs: Vec<_> = lanes.iter().collect();
    for partition in 0..set.partition_count() {
        set.finalize_partition(partition, &refs).expect("finalize");
    }
    set
}

fn bench_probe_rows(c: &mut Criterion) {
    let mut group = c.benchmark_group("probe_rows");
    group.throughput(Throughput::Elements(PROBE_ROWS as u64));
    group.sample_size(20);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    let mut cursor = RowCursor::default();
    let mut out_rows = vec![0i32; BATCH_ROWS];
    let mut out_refs = vec![0u64; BATCH_ROWS];
    for (gen, gen_name) in [(KeyGen::Random64, "u64"), (KeyGen::Dense64, "dense")] {
        let width = gen.width() as usize;
        for (n, size_name) in [(1u64 << 10, "1k"), (1 << 20, "1m")] {
            for dup in [1, 4] {
                let set = build_content_set(gen, Content::Rows, n, dup);
                let bytes = gen.bytes((0..PROBE_ROWS as u64).map(|i| gen.probe_key(i, n, 50)));
                group.bench_with_input(
                    BenchmarkId::new(format!("{gen_name}/{size_name}/dup_{dup}"), "hit_50"),
                    &bytes,
                    |b, bytes| {
                        b.iter(|| {
                            let mut pairs = 0usize;
                            for batch in bytes.chunks(BATCH_ROWS * width) {
                                let keys = Keys::fixed(batch, width as u32).expect("batch");
                                cursor = RowCursor::default();
                                while (cursor.row as usize) < keys.count() {
                                    pairs += set
                                        .probe_rows(
                                            &keys,
                                            &mut cursor,
                                            None,
                                            &mut out_rows,
                                            &mut out_refs,
                                        )
                                        .expect("probe");
                                }
                            }
                            black_box(pairs)
                        })
                    },
                );
            }
        }
    }
    group.finish();
}

fn bench_probe_summary(c: &mut Criterion) {
    let mut group = c.benchmark_group("probe_summary");
    group.throughput(Throughput::Elements(PROBE_ROWS as u64));
    group.sample_size(20);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    let mut out = vec![0i32; BATCH_ROWS];
    let probe_values: Vec<u8> = (0..PROBE_ROWS as u64)
        .flat_map(|i| (mix(i ^ 0x1234) as i32).to_le_bytes())
        .collect();
    for (gen, gen_name) in [(KeyGen::Random64, "u64"), (KeyGen::Dense64, "dense")] {
        let width = gen.width() as usize;
        for (n, size_name) in [(1u64 << 10, "1k"), (1 << 20, "1m")] {
            for (op, op_name) in [(CompareOp::Ne, "ne"), (CompareOp::Lt, "lt")] {
                let spec = SummarySpec::new(op, 4, true).expect("spec");
                let set = build_content_set(gen, Content::Summary(spec), n, 4);
                let bytes = gen.bytes((0..PROBE_ROWS as u64).map(|i| gen.probe_key(i, n, 50)));
                group.bench_with_input(
                    BenchmarkId::new(format!("{gen_name}/{size_name}/{op_name}"), "hit_50"),
                    &bytes,
                    |b, bytes| {
                        b.iter(|| {
                            let mut rows = 0usize;
                            for (batch, values) in bytes
                                .chunks(BATCH_ROWS * width)
                                .zip(probe_values.chunks(BATCH_ROWS * 4))
                            {
                                let keys = Keys::fixed(batch, width as u32).expect("batch");
                                let values = Keys::fixed(values, 4).expect("values");
                                rows += set
                                    .probe_summary(&keys, &values, ProbeMode::Semi, &mut out)
                                    .expect("probe");
                            }
                            black_box(rows)
                        })
                    },
                );
            }
        }
    }
    group.finish();
}

fn probe_case(
    c: &mut Criterion,
    group_name: &str,
    gen: KeyGen,
    sizes: &[(u64, &str)],
    cases: &[(u64, ProbeMode)],
) {
    let mut group = c.benchmark_group(group_name);
    group.throughput(Throughput::Elements(PROBE_ROWS as u64));
    group.sample_size(20);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    let width = gen.width() as usize;
    let mut out = vec![0i32; BATCH_ROWS];
    for &(n, size_name) in sizes {
        let set = build_set(gen, n);
        for &(hit_percent, mode) in cases {
            let bytes = gen.bytes((0..PROBE_ROWS as u64).map(|i| gen.probe_key(i, n, hit_percent)));
            let name = match mode {
                ProbeMode::Semi => "semi",
                ProbeMode::Anti => "anti",
            };
            group.bench_with_input(
                BenchmarkId::new(format!("{size_name}/{name}"), format!("hit_{hit_percent}")),
                &bytes,
                |b, bytes| {
                    b.iter(|| {
                        let mut rows = 0usize;
                        for batch in bytes.chunks(BATCH_ROWS * width) {
                            let keys = Keys::fixed(batch, width as u32).expect("batch");
                            rows += set.probe(&keys, mode, &mut out).expect("probe");
                        }
                        black_box(rows)
                    })
                },
            );
        }
    }
    group.finish();
}

fn bench_probe(c: &mut Criterion) {
    use ProbeMode::{Anti, Semi};
    let all = [(0, Semi), (50, Semi), (100, Semi), (50, Anti)];
    probe_case(
        c,
        "probe_u64",
        KeyGen::Random64,
        &[
            (1 << 10, "1k"),
            (1 << 16, "64k"),
            (1 << 20, "1m"),
            (1 << 24, "16m"),
        ],
        &all,
    );
    probe_case(
        c,
        "probe_u32",
        KeyGen::Random32,
        &[(1 << 10, "1k"), (1 << 20, "1m")],
        &[(50, Semi)],
    );
    probe_case(
        c,
        "probe_dense",
        KeyGen::Dense64,
        &[(1 << 10, "1k"), (1 << 20, "1m")],
        &[(50, Semi), (50, Anti)],
    );
}

fn bench_build(c: &mut Criterion) {
    const N: u64 = 1 << 20;
    let mut group = c.benchmark_group("build");
    group.throughput(Throughput::Elements(N));
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    for (gen, name) in [
        (KeyGen::Random64, "random_u64"),
        (KeyGen::Dense64, "dense_u64"),
    ] {
        group.bench_function(BenchmarkId::new("1m", name), |b| {
            b.iter(|| black_box(build_set(gen, N).distinct_count()))
        });
    }
    let summary = Content::Summary(SummarySpec::new(CompareOp::Lt, 4, true).expect("spec"));
    for (gen, content, name) in [
        (KeyGen::Random64, Content::Rows, "rows_random_u64"),
        (KeyGen::Dense64, Content::Rows, "rows_dense_u64"),
        (KeyGen::Random64, summary, "summary_random_u64"),
        (KeyGen::Dense64, summary, "summary_dense_u64"),
    ] {
        group.bench_function(BenchmarkId::new("1m", name), |b| {
            b.iter(|| black_box(build_content_set(gen, content, N, 1).distinct_count()))
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_probe,
    bench_probe_rows,
    bench_probe_summary,
    bench_build
);
criterion_main!(benches);
