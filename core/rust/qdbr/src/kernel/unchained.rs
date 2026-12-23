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

//! The key set of SEMI and ANTI joins.
//!
//! A SEMI join (`EXISTS`, `IN (subquery)`) keeps the probe rows whose key
//! the build side has; an ANTI join (`NOT EXISTS`) keeps those it lacks.
//! What [`KeySet`] stores per key depends on the join's ON clause, its
//! [`Content`]:
//!
//! - **KEYSET**: equi-keys only. Membership is all a probe needs, so the
//!   set stores each distinct key once and nothing else, like ClickHouse's
//!   `Set` behind `IN (subquery)` and the set maps of its `ANY` SEMI/ANTI
//!   joins.
//! - **KEYROWS** (module `rows`): equi-keys and a residual only Java can
//!   evaluate. The set keeps every build row's key and an opaque row
//!   reference, and a resumable probe hands Java (probe row, reference)
//!   candidate pairs.
//! - **SUMMARY** (module `summary`): equi-keys and one residual comparison
//!   `build_value OP probe_value`. The set keeps one summary of the values
//!   of each distinct key, and the probe answers in O(1) per row.
//!
//! The three share the build (lanes, partitions, finalize), the hash table
//! and the probe's stages 1 to 3; they differ in what a tuple carries and
//! in what stage 4 does with a found key.
//!
//! A set stores its keys in one of two [`Representation`]s:
//!
//! - **UNCHAINED**, a partitioned hash table, for any key;
//! - **DENSE** (module `dense`), an array over the range of the keys, for integer
//!   keys ([`KeyKind::Integer`]) from a compact range, like DuckDB's perfect
//!   hash join and ClickHouse's `FixedHashMap`: a bitmap, row ranges or
//!   summaries by content. A probe is a subtraction, a bounds check and one
//!   load.
//!
//! # UNCHAINED layout
//!
//! The table follows the unchained hash table of Birler, Schmidt, Fent and
//! Neumann, "Simple, Efficient, and Robust Hash Tables for Join Processing",
//! DaMoN 2024 (<https://db.in.tum.de/~birler/papers/hashtable.pdf>). It is
//! split into `P = 2^p` sub-tables, one per partition; the top `p` hash bits
//! pick the partition. Each sub-table holds:
//!
//! ```text
//! directory: u64[S + 1]       S = nextPow2(ceil(1.125 * distinct keys)), at least 1
//!   dir[0]     = 0            sentinel: slot 0 starts at tuple 0
//!   dir[s + 1] = end(s) << 16 | bloom(s)
//!                             end(s): one past the last tuple of slot s
//!                             bloom(s): OR of the 4-of-16 tags of slot s's keys
//! tuples:                     slot s holds tuples [dir[s] >> 16, dir[s + 1] >> 16)
//!   fixed keys:    [u8; width] per tuple, back to back, then TUPLE_PADDING zeros
//!   variable keys: VarTuple { hash: u64, offset: u64, len: u32 } per tuple,
//!                  bytes in an arena, compared hash first
//! payload:                    tuple t's payload at index t, beside the keys
//!   KEYSET:   none
//!   KEYROWS:  u64 row reference per tuple (one tuple per build row)
//!   SUMMARY:  Summary { value: i64, flags: u64 } per tuple (one per key)
//! ```
//!
//! The payload sits in its own array so that the key scan of stage 4 stays
//! dense: a probe touches a payload only for a key it found.
//!
//! The slot index is the `log2(S)` hash bits below the partition bits. There
//! are no chains and no pointers: a probe reads one directory entry (two
//! adjacent words), rejects most misses by its bloom tag without touching a
//! tuple, and otherwise scans a short contiguous range. The tag plays the
//! part of the salt bits DuckDB keeps in its hash-table entries: it filters
//! before any key comparison.
//!
//! # DENSE layout
//!
//! KEYSET: one bit per value of `[min, min + 64 * words)`: bit `k - min` is
//! set when key `k` is in the set. The type's smallest value, QuestDB's NULL
//! of INT and LONG, stays out of the range: a flag records it, so NULL keys
//! do not stretch the bitmap, and NULL still matches NULL. KEYROWS and
//! SUMMARY give the NULL key its own entry after the range, for the same
//! reason. `dense::dense_entries` states when a set is DENSE: never when
//! the array would outgrow the UNCHAINED table.
//!
//! # Build
//!
//! Java drives the build in two phases and owns every thread.
//!
//! 1. **Collect.** Each Java driver owns a [`Lane`] and feeds it batches.
//!    The lane hashes each row and appends `(hash, key)`, and for KEYROWS
//!    and SUMMARY the row's payload, to its buffer for the row's partition:
//!    the radix-partitioned build of DuckDB's parallel hash join, where
//!    every thread fills per-partition buffers privately. Lanes of integer
//!    keys also track the range of their keys.
//! 2. **Finalize.** After Java's barrier, Java runs
//!    [`KeySet::finalize_partition`] once per partition, any number at a
//!    time on distinct partitions, like ClickHouse merging two-level hash
//!    tables bucket by bucket. The first call chooses the representation
//!    from the lanes' row counts and key ranges (`dense::dense_entries`),
//!    once for all calls. Then:
//!    - UNCHAINED: finalizing a partition deduplicates its keys across all
//!      lanes in a scratch open-addressing set (KEYSET, and SUMMARY, which
//!      folds each row's value into its key's summary there; KEYROWS keeps
//!      every row), sizes the directory by the tuple count, counts tuples
//!      and ORs tags per slot, turns the counts into start offsets with an
//!      exclusive prefix sum, then scatters the keys and payloads. A
//!      partition is sized to stay cache-resident (about 256 KiB), so the
//!      whole finalize of a partition runs in cache. The lanes keep each
//!      key's hash, so finalize never hashes again.
//!    - DENSE: finalizing a partition writes the entries of its keys in the
//!      shared array; keys belong to one partition, so only KEYSET's bitmap
//!      words, which neighbouring keys of distinct partitions share, need
//!      atomic ORs.
//!
//! # Probe
//!
//! [`KeySet::probe`], [`KeySet::probe_rows`] and [`KeySet::probe_summary`]
//! work on chunks of [`CHUNK`] rows in stages, so the cache misses of a
//! chunk overlap instead of following one another, and the per-row work
//! runs on SIMD lanes ([`crate::kernel::simd`]). The stages pass rows to
//! each other as [`RowMask`]s.
//!
//! UNCHAINED:
//!
//! 1. Read every key of the chunk and hash it. Word keys (1, 2, 4 or 8
//!    bytes) hash on SIMD lanes.
//! 2. Compute every directory address.
//! 3. Test every row's bloom tag: the candidate mask. A large table (at
//!    least 2^15 keys) first prefetches the directory entries of the whole
//!    chunk, then tests them, then prefetches the candidates' tuples; a
//!    small one tests each entry as soon as it has its address.
//! 4. Compare each candidate's key with its slot's tuples. 4- and 8-byte
//!    keys compare a 16- or 32-byte window of tuples at once, which covers
//!    a whole slot in one step for nearly every slot. KEYSET only asks
//!    whether a tuple matches (`contains`); SUMMARY finds the matching
//!    tuple (`find`) and tests its summary against the row's probe value;
//!    KEYROWS finds every matching tuple and emits a pair for each.
//! 5. Emit the matching (SEMI) or non-matching (ANTI) row indexes in
//!    ascending order with the tier's compress primitive (KEYSET, SUMMARY).
//!
//! DENSE: read the chunk's keys, read each row's entry, emit as above.
//!
//! Stages 2, 3 and the DENSE bit test load from random addresses. NEON has
//! no gather; AVX2 gathers are microcoded on AMD Zen 2 and 3, and the Gather
//! Data Sampling mitigation slows AVX2 and AVX-512 gathers several times on
//! Intel Skylake to Ice Lake. These stages therefore load with scalar
//! instructions on every tier, branch-free, setting mask bits with shifts.
//! The DENSE test runs as one loop per row: splitting it into an index
//! stage, a load stage and a bit-test stage ran 30% slower on an Apple M4.
//! Stage 4 stops at a slot's first match; comparing every window without
//! a branch ran 10% slower. A probe allocates nothing.
//!
//! # Concurrency
//!
//! - A lane is used by one thread at a time (`&mut`), and moves freely
//!   between threads.
//! - Finalize calls on distinct partitions run concurrently. Each one claims
//!   its partition with a compare-and-swap before writing it, so finalizing a
//!   partition twice is an error, never a data race. While the first call
//!   chooses the representation (a pass over the lanes' totals and, for
//!   DENSE, one zeroed allocation), the other calls wait for its choice.
//! - Probes run concurrently with each other once every partition is
//!   finalized; a probe before that is an error.
//!
//! # SIMD tiers
//!
//! [`KeySet::new`] takes the tier the set runs, the best of the CPU when Java
//! creates it. The set's lanes and probes all run that tier, so every hash of
//! one set comes from the same code.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::hash::{hash_array, hash_fixed, hash_var, partition_of, slot_of, tag_of};
use crate::kernel::keys::{Keys, MAX_KEY_WIDTH};
use crate::kernel::prefetch::prefetch_read;
pub use crate::kernel::simd::CHUNK;
use crate::kernel::simd::{
    dispatch, rows_below, Isa, KeyRange, RowMask, SetBits, Simd, SimdTask, Tier, Words, MASK_WORDS,
    TUPLE_PADDING,
};
use alloc_checked::claim::Claim;
use dense::DenseBitmap;
use rows::DenseRows;
pub use rows::RowCursor;
use std::cell::UnsafeCell;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::OnceLock;
pub use summary::{CompareOp, SummarySpec};
use summary::{DenseSummaries, Summary};

/// At most 2^10 partitions: the partition bits and the slot bits then stay
/// clear of the tag bits (see [`crate::kernel::hash`]), and a lane's
/// per-partition buffers stay few enough to keep their tails in cache.
pub const MAX_PARTITION_BITS: u32 = 10;

/// Lanes one finalize call accepts. The scratch set packs a lane index into
/// 16 bits.
pub const MAX_LANES: usize = 1 << 16;

/// Below this estimate the table is a single partition: finalize is then one
/// task that runs in well under a millisecond.
const SINGLE_PARTITION_MAX_KEYS: u64 = 65_536;

/// Target size of one partition's directory and tuples, so that finalize and
/// the scratch set of one partition stay in L2.
const PARTITION_TARGET_BYTES: u64 = 256 << 10;

/// Directory bytes per key: one `u64` per slot, at 1.125 to 2.25 slots per
/// key.
const DIRECTORY_BYTES_PER_KEY: u64 = 16;

/// The fewest directory bytes per key an UNCHAINED table has: 1.125 slots
/// of 8 bytes, before rounding the slot count up to a power of two.
const DIRECTORY_MIN_BYTES_PER_KEY: u128 = 9;

/// Assumed average length of a variable-width key, for sizing only.
const ASSUMED_VAR_KEY_BYTES: u64 = 16;

/// Probes prefetch directory entries and tuples once the table holds this
/// many keys: its directory alone (at least 9 bytes per key) then outgrows
/// L1 and L2 on common CPUs.
const PREFETCH_MIN_KEYS: u64 = 1 << 15;

/// Directory entries keep the tuple end above the 16 bloom bits.
const DIR_SHIFT: u32 = 16;
const DIR_BLOOM_MASK: u64 = (1 << DIR_SHIFT) - 1;
const DIR_ONE: u64 = 1 << DIR_SHIFT;

/// Initial and maximum initial capacity of the finalize scratch set. It
/// starts at twice the partition's rows but no larger than this, and grows
/// on demand: a partition with many duplicates never pays for its rows,
/// only for its distinct keys.
const DEDUP_MIN_CAPACITY: usize = 16;
const DEDUP_MAX_INITIAL_CAPACITY: usize = 1 << 16;

/// Partition states. A partition goes PENDING -> BUILDING -> DONE, or back
/// to PENDING when its finalize fails, so Java may retry it.
const PENDING: u8 = 0;
const BUILDING: u8 = 1;
const DONE: u8 = 2;

static NEXT_SET_ID: AtomicU64 = AtomicU64::new(1);

/// The directory of a partition that holds no key: one empty slot whose
/// bloom rejects every tag. Unfinalized partitions point here, so even a
/// wrong read lands on valid memory.
static EMPTY_DIRECTORY: [u64; 2] = [0, 0];

/// What a probe keeps: rows whose key is in the set, or rows whose key is
/// not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum ProbeMode {
    /// `EXISTS`, `IN (subquery)`: keep rows with a match.
    Semi = 0,
    /// `NOT EXISTS`: keep rows without a match.
    Anti = 1,
}

impl ProbeMode {
    pub fn from_i32(mode: i32) -> KernelResult<Self> {
        match mode {
            0 => Ok(Self::Semi),
            1 => Ok(Self::Anti),
            _ => Err(KernelError::invalid(format!(
                "invalid probe mode [mode={mode}]"
            ))),
        }
    }
}

/// The keys a set holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyShape {
    /// Fixed-width keys of 1..=64 bytes.
    Fixed(u32),
    /// Variable-width keys.
    Var,
}

impl KeyShape {
    /// Width 0 means variable-width keys.
    pub fn from_width(width: u32) -> KernelResult<Self> {
        match width {
            0 => Ok(Self::Var),
            1..=MAX_KEY_WIDTH => Ok(Self::Fixed(width)),
            _ => Err(KernelError::invalid(format!(
                "invalid key width [width={width}, max={MAX_KEY_WIDTH}]"
            ))),
        }
    }

    /// Fixed key width, or 0 for variable-width keys.
    pub fn width(self) -> usize {
        match self {
            Self::Fixed(width) => width as usize,
            Self::Var => 0,
        }
    }
}

/// What the bytes of a key mean. Equality is byte equality either way; the
/// kind only tells the set whether a DENSE bitmap can hold the keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum KeyKind {
    /// Opaque bytes.
    Bytes = 0,
    /// A little-endian signed integer of 1, 2, 4 or 8 bytes: BYTE, SHORT,
    /// CHAR, INT, LONG, TIMESTAMP and their kin.
    Integer = 1,
}

impl KeyKind {
    pub fn from_i32(kind: i32) -> KernelResult<Self> {
        match kind {
            0 => Ok(Self::Bytes),
            1 => Ok(Self::Integer),
            _ => Err(KernelError::invalid(format!(
                "invalid key kind [kind={kind}]"
            ))),
        }
    }
}

/// How a finalized set stores its keys. See the module documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Representation {
    Unchained = 0,
    Dense = 1,
}

/// What a set keeps of the build rows besides their keys. See the module
/// documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Content {
    /// KEYSET: the distinct keys and nothing else.
    Keys,
    /// KEYROWS: every build row's key and its row reference, an opaque
    /// `u64` the caller chose.
    Rows,
    /// SUMMARY: per distinct key, a summary of the rows' values in one
    /// column under one comparison.
    Summary(SummarySpec),
}

impl Content {
    /// Bytes a tuple holds besides its key.
    fn payload_bytes(self) -> usize {
        match self {
            Content::Keys => 0,
            Content::Rows => size_of::<u64>(),
            Content::Summary(_) => size_of::<Summary>(),
        }
    }

    /// The width of the payload column [`Lane::collect_payload`] takes.
    /// Fails for a set of keys alone, which collects no payload.
    pub fn payload_width(self) -> KernelResult<u32> {
        match self {
            Content::Keys => Err(KernelError::invalid(
                "a key set of keys alone collects no payload",
            )),
            Content::Rows => Ok(size_of::<u64>() as u32),
            Content::Summary(spec) => Ok(spec.value_width()),
        }
    }

    /// The summary specification of a SUMMARY set.
    pub fn summary_spec(self) -> KernelResult<SummarySpec> {
        match self {
            Content::Summary(spec) => Ok(spec),
            Content::Keys | Content::Rows => Err(wrong_content("summaries")),
        }
    }
}

/// The partition count for an expected number of build keys (duplicates
/// included) and of build lanes, as `log2(P)`: 1 partition below 65,536
/// keys; otherwise enough partitions for about 256 KiB each, at least two per
/// lane so that finalize spreads over all of Java's workers, at most 1024.
pub fn partition_bits_for(
    shape: KeyShape,
    content: Content,
    estimated_keys: u64,
    lanes: u32,
) -> u32 {
    if estimated_keys < SINGLE_PARTITION_MAX_KEYS {
        return 0;
    }
    let key_bytes = match shape {
        KeyShape::Fixed(width) => width as u64,
        KeyShape::Var => size_of::<VarTuple>() as u64 + ASSUMED_VAR_KEY_BYTES,
    };
    let tuple_bytes = key_bytes + content.payload_bytes() as u64;
    let bytes = estimated_keys.saturating_mul(tuple_bytes + DIRECTORY_BYTES_PER_KEY);
    let wanted = (bytes / PARTITION_TARGET_BYTES).max(2 * lanes as u64);
    let partitions = wanted
        .checked_next_power_of_two()
        .unwrap_or(u64::MAX)
        .min(1 << MAX_PARTITION_BITS);
    partitions.trailing_zeros()
}

/// The bytes a build of `rows` rows takes at most while `lanes` drivers
/// collect them and then finalize the set as concurrently, for keys whose
/// hashes spread over the partitions: the set and the lanes, which the caller
/// frees after finalize, the tables, and finalize's scratch sets. A set sized
/// for as many rows, of fixed-width keys, whose sizes alone tell their bytes.
pub fn max_build_bytes(content: Content, key_width: u32, rows: u64, lanes: u32) -> u64 {
    let shape = KeyShape::Fixed(key_width);
    let partitions = 1u64 << partition_bits_for(shape, content, rows, lanes);
    let lanes = lanes.max(1) as u64;
    let width = key_width as u64;
    let word = size_of::<u64>() as u64;

    // The set and the lanes themselves, which the caller may box.
    let handle_bytes = size_of::<KeySet>() as u64 + lanes * size_of::<Lane>() as u64;

    // A vector grows to at most twice what it holds, or to its first
    // capacity: 4 words, or 8 bytes or a key.
    let has_payload = content != Content::Keys;
    let lane_row = word + width + if has_payload { word } else { 0 };
    let lane_partition = size_of::<LanePartition>() as u64 + 2 * 4 * word + word + width;
    let lane_bytes = rows
        .saturating_mul(2 * lane_row)
        .saturating_add(lanes.saturating_mul(partitions * lane_partition));

    // `lay_out` rounds 1.125 slots per tuple up to a power of two, below 2.25
    // slots per tuple and 2 more, and adds one. A DENSE array is smaller: see
    // `dense_entries`.
    let tuple = width + content.payload_bytes() as u64 + 9 * word / 4;
    let table = (size_of::<SubTable>() + size_of::<ProbeHeader>() + size_of::<AtomicU8>()) as u64
        + TUPLE_PADDING as u64
        + 3 * word;
    let table_bytes = rows
        .saturating_mul(tuple)
        .saturating_add(partitions * table);

    // A scratch set grows from half full, so it has below 4 entries per key
    // and 4 more, and half as many again in the set it grows from.
    let scratch_entry = match content {
        Content::Keys => size_of::<DedupEntry<()>>(),
        Content::Rows => 0,
        Content::Summary(_) => size_of::<DedupEntry<Summary>>(),
    } as u64;
    let running = lanes.min(partitions);
    let scratch_rows = rows.div_ceil(partitions).saturating_mul(running);
    let scratch_bytes = scratch_rows
        .saturating_mul(6)
        .saturating_add(running * DEDUP_MIN_CAPACITY as u64)
        .saturating_mul(scratch_entry);

    handle_bytes
        .saturating_add(lane_bytes)
        .saturating_add(table_bytes)
        .saturating_add(scratch_bytes)
}

/// The sentinel of `width`-byte integer keys sign-extended to 64 bits: the
/// type's smallest value, QuestDB's NULL of INT and LONG.
fn integer_sentinel(width: usize) -> i64 {
    i64::MIN >> (64 - 8 * width.clamp(1, 8))
}

/// A variable-width tuple: the key's hash, compared before its bytes, and
/// its span in the sub-table's arena.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
struct VarTuple {
    hash: u64,
    offset: u64,
    len: u32,
    _reserved: u32,
}

impl Claim for VarTuple {}

// ---------------------------------------------------------------------------
// Key operations, monomorphised per key shape
// ---------------------------------------------------------------------------

/// One chunk of keys in flight through collect or probe.
struct Chunk<'a> {
    /// Word keys: each row's key, sign-extended.
    words: Words,
    /// Other keys: each row's key bytes.
    slices: [&'a [u8]; CHUNK],
    hashes: [u64; CHUNK],
}

impl Chunk<'_> {
    fn new() -> Self {
        Self {
            words: Words::new(),
            slices: [&[]; CHUNK],
            hashes: [0; CHUNK],
        }
    }
}

/// How the table reads, hashes and compares the keys of one shape. Word
/// keys and the common wide widths get their own instantiation, so their
/// hash and compare compile to straight-line code. Every method is
/// `#[inline(always)]`, so that it compiles with the SIMD tier's features.
trait KeyOps: Copy {
    const IS_VAR: bool;

    /// Fixed width, or 0 for variable-width keys.
    fn width(self) -> usize;

    /// Stage 1: reads the keys of rows `base..base + len` into `chunk` and
    /// hashes them.
    fn load<'a, S: Simd>(
        self,
        simd: S,
        keys: &Keys<'a>,
        base: usize,
        len: usize,
        chunk: &mut Chunk<'a>,
    ) -> KernelResult<()>;

    /// The bytes of chunk row `i`'s key, after [`Self::load`].
    fn chunk_key<'c>(self, chunk: &'c Chunk<'_>, i: usize) -> &'c [u8];

    /// Bytes stage 4 reads per step from a slot's first tuple on.
    fn window<S: Simd>(self) -> usize;

    /// Stage 4 of a membership probe: whether tuples `begin..end` of
    /// `table` hold chunk row `i`'s key.
    fn contains<S: Simd>(
        self,
        simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> bool;

    /// Stage 4: the first of tuples `begin..end` of `table` that holds
    /// chunk row `i`'s key, or `end` when none does (also for an empty or
    /// reversed range).
    fn find<S: Simd>(
        self,
        simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> usize;

    fn eq(self, a: &[u8], b: &[u8]) -> bool;
}

/// Whether the `width`-byte tuples `begin..end` of `data` hold `key`.
#[inline(always)]
fn contains_fixed(data: &[u8], begin: usize, end: usize, width: usize, key: &[u8]) -> bool {
    // The directory only holds ranges inside the tuples; `None` only keeps
    // the code panic-free.
    data.get(begin * width..end * width)
        .is_some_and(|tuples| tuples.chunks_exact(width).any(|tuple| tuple == key))
}

/// The first of the `width`-byte tuples `begin..end` of `data` that equals
/// `key`, or `end`.
#[inline(always)]
fn find_fixed(data: &[u8], begin: usize, end: usize, width: usize, key: &[u8]) -> usize {
    // `None`: an empty or reversed range. The directory only holds ranges
    // inside the tuples.
    data.get(begin * width..end * width)
        .and_then(|tuples| tuples.chunks_exact(width).position(|tuple| tuple == key))
        .map_or(end, |i| begin + i)
}

/// Word keys of `W` = 1, 2, 4 or 8 bytes, hashed on SIMD lanes.
#[derive(Clone, Copy)]
struct Word<const W: usize>;

impl<const W: usize> KeyOps for Word<W> {
    const IS_VAR: bool = false;

    #[inline(always)]
    fn width(self) -> usize {
        W
    }

    #[inline(always)]
    fn load<'a, S: Simd>(
        self,
        simd: S,
        keys: &Keys<'a>,
        base: usize,
        len: usize,
        chunk: &mut Chunk<'a>,
    ) -> KernelResult<()> {
        keys.load_words::<W>(base, len, &mut chunk.words)?;
        simd.hash_words(&chunk.words, &mut chunk.hashes, len);
        Ok(())
    }

    #[inline(always)]
    fn window<S: Simd>(self) -> usize {
        match W {
            8 => S::U64_WINDOW,
            4 => S::U32_WINDOW,
            _ => W,
        }
    }

    #[inline(always)]
    fn chunk_key<'c>(self, chunk: &'c Chunk<'_>, i: usize) -> &'c [u8] {
        // The low `W` bytes of a sign-extended word are the key's bytes.
        let start = (i % CHUNK) * 8;
        &chunk.words.as_bytes()[start..start + W]
    }

    #[inline(always)]
    fn contains<S: Simd>(
        self,
        simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> bool {
        let word = chunk.words.0[i % CHUNK];
        match W {
            8 => simd.contains_u64(&table.data, begin, end, word),
            4 => simd.contains_u32(&table.data, begin, end, word as u32),
            _ => contains_fixed(&table.data, begin, end, W, &word.to_le_bytes()[..W]),
        }
    }

    #[inline(always)]
    fn find<S: Simd>(
        self,
        simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> usize {
        let word = chunk.words.0[i % CHUNK];
        match W {
            8 => simd.find_u64(&table.data, begin, end, word),
            4 => simd.find_u32(&table.data, begin, end, word as u32),
            _ => find_fixed(&table.data, begin, end, W, &word.to_le_bytes()[..W]),
        }
    }

    #[inline(always)]
    fn eq(self, a: &[u8], b: &[u8]) -> bool {
        a == b
    }
}

/// Fixed-width keys of a compile-time width other than a word's.
#[derive(Clone, Copy)]
struct Fixed<const W: usize>;

impl<const W: usize> KeyOps for Fixed<W> {
    const IS_VAR: bool = false;

    #[inline(always)]
    fn width(self) -> usize {
        W
    }

    #[inline(always)]
    fn window<S: Simd>(self) -> usize {
        W
    }

    #[inline(always)]
    fn load<'a, S: Simd>(
        self,
        _simd: S,
        keys: &Keys<'a>,
        base: usize,
        len: usize,
        chunk: &mut Chunk<'a>,
    ) -> KernelResult<()> {
        for (i, (slice, hash)) in chunk.slices[..len]
            .iter_mut()
            .zip(chunk.hashes[..len].iter_mut())
            .enumerate()
        {
            let key = keys.fixed_key(base + i, W)?;
            *slice = key;
            // Every key is W bytes long; the fallback only keeps the code
            // panic-free and computes the same hash.
            *hash = match key.first_chunk::<W>() {
                Some(key) => hash_array(key),
                None => hash_fixed(key),
            };
        }
        Ok(())
    }

    #[inline(always)]
    fn chunk_key<'c>(self, chunk: &'c Chunk<'_>, i: usize) -> &'c [u8] {
        chunk.slices[i % CHUNK]
    }

    #[inline(always)]
    fn contains<S: Simd>(
        self,
        _simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> bool {
        let key = chunk.slices[i % CHUNK];
        let Some(key) = key.first_chunk::<W>() else {
            return false;
        };
        table
            .data
            .get(begin * W..end * W)
            .is_some_and(|tuples| tuples.as_chunks::<W>().0.contains(key))
    }

    #[inline(always)]
    fn find<S: Simd>(
        self,
        _simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> usize {
        let key = chunk.slices[i % CHUNK];
        let Some(key) = key.first_chunk::<W>() else {
            return end;
        };
        table
            .data
            .get(begin * W..end * W)
            .and_then(|tuples| tuples.as_chunks::<W>().0.iter().position(|t| t == key))
            .map_or(end, |i| begin + i)
    }

    #[inline(always)]
    fn eq(self, a: &[u8], b: &[u8]) -> bool {
        debug_assert!(a.len() == W && b.len() == W);
        match (a.first_chunk::<W>(), b.first_chunk::<W>()) {
            (Some(x), Some(y)) => x == y,
            _ => a == b,
        }
    }
}

/// Fixed-width keys of any other width.
#[derive(Clone, Copy)]
struct FixedDyn(usize);

impl KeyOps for FixedDyn {
    const IS_VAR: bool = false;

    #[inline(always)]
    fn width(self) -> usize {
        self.0
    }

    #[inline(always)]
    fn window<S: Simd>(self) -> usize {
        self.0
    }

    #[inline(always)]
    fn load<'a, S: Simd>(
        self,
        _simd: S,
        keys: &Keys<'a>,
        base: usize,
        len: usize,
        chunk: &mut Chunk<'a>,
    ) -> KernelResult<()> {
        for (i, (slice, hash)) in chunk.slices[..len]
            .iter_mut()
            .zip(chunk.hashes[..len].iter_mut())
            .enumerate()
        {
            let key = keys.fixed_key(base + i, self.0)?;
            *slice = key;
            *hash = hash_fixed(key);
        }
        Ok(())
    }

    #[inline(always)]
    fn chunk_key<'c>(self, chunk: &'c Chunk<'_>, i: usize) -> &'c [u8] {
        chunk.slices[i % CHUNK]
    }

    #[inline(always)]
    fn contains<S: Simd>(
        self,
        _simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> bool {
        contains_fixed(&table.data, begin, end, self.0, chunk.slices[i % CHUNK])
    }

    #[inline(always)]
    fn find<S: Simd>(
        self,
        _simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> usize {
        find_fixed(&table.data, begin, end, self.0, chunk.slices[i % CHUNK])
    }

    #[inline(always)]
    fn eq(self, a: &[u8], b: &[u8]) -> bool {
        a == b
    }
}

/// Variable-width keys.
#[derive(Clone, Copy)]
struct Var;

impl KeyOps for Var {
    const IS_VAR: bool = true;

    #[inline(always)]
    fn width(self) -> usize {
        0
    }

    #[inline(always)]
    fn window<S: Simd>(self) -> usize {
        size_of::<VarTuple>()
    }

    #[inline(always)]
    fn load<'a, S: Simd>(
        self,
        _simd: S,
        keys: &Keys<'a>,
        base: usize,
        len: usize,
        chunk: &mut Chunk<'a>,
    ) -> KernelResult<()> {
        for (i, (slice, hash)) in chunk.slices[..len]
            .iter_mut()
            .zip(chunk.hashes[..len].iter_mut())
            .enumerate()
        {
            let key = keys.var_key(base + i)?;
            *slice = key;
            *hash = hash_var(key);
        }
        Ok(())
    }

    #[inline(always)]
    fn chunk_key<'c>(self, chunk: &'c Chunk<'_>, i: usize) -> &'c [u8] {
        chunk.slices[i % CHUNK]
    }

    #[inline(always)]
    fn contains<S: Simd>(
        self,
        _simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> bool {
        let (key, hash) = (chunk.slices[i % CHUNK], chunk.hashes[i % CHUNK]);
        let Some(tuples) = table.var.get(begin..end) else {
            return false;
        };
        tuples.iter().any(|tuple| {
            let start = tuple.offset as usize;
            tuple.hash == hash
                && tuple.len as usize == key.len()
                && table.data.get(start..start + key.len()) == Some(key)
        })
    }

    #[inline(always)]
    fn find<S: Simd>(
        self,
        _simd: S,
        table: &SubTable,
        begin: usize,
        end: usize,
        chunk: &Chunk<'_>,
        i: usize,
    ) -> usize {
        let (key, hash) = (chunk.slices[i % CHUNK], chunk.hashes[i % CHUNK]);
        let Some(tuples) = table.var.get(begin..end) else {
            return end;
        };
        tuples
            .iter()
            .position(|tuple| {
                let start = tuple.offset as usize;
                tuple.hash == hash
                    && tuple.len as usize == key.len()
                    && table.data.get(start..start + key.len()) == Some(key)
            })
            .map_or(end, |i| begin + i)
    }

    #[inline(always)]
    fn eq(self, a: &[u8], b: &[u8]) -> bool {
        a == b
    }
}

/// Runs `$body` with `$ops` bound to the [`KeyOps`] of `$shape`.
macro_rules! with_key_ops {
    ($shape:expr, |$ops:ident| $body:expr) => {
        match $shape {
            $crate::kernel::unchained::KeyShape::Fixed(1) => {
                let $ops = $crate::kernel::unchained::Word::<1>;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(2) => {
                let $ops = $crate::kernel::unchained::Word::<2>;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(4) => {
                let $ops = $crate::kernel::unchained::Word::<4>;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(8) => {
                let $ops = $crate::kernel::unchained::Word::<8>;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(16) => {
                let $ops = $crate::kernel::unchained::Fixed::<16>;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(32) => {
                let $ops = $crate::kernel::unchained::Fixed::<32>;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(width) => {
                let $ops = $crate::kernel::unchained::FixedDyn(width as usize);
                $body
            }
            $crate::kernel::unchained::KeyShape::Var => {
                let $ops = $crate::kernel::unchained::Var;
                $body
            }
        }
    };
}

/// Runs `$body` with the const `$width` bound to the width of word-key
/// shape `$shape`, or evaluates `$other` for other shapes.
macro_rules! with_word_width {
    ($shape:expr, $width:ident => $body:expr, $other:expr) => {
        match $shape {
            $crate::kernel::unchained::KeyShape::Fixed(1) => {
                const $width: usize = 1;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(2) => {
                const $width: usize = 2;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(4) => {
                const $width: usize = 4;
                $body
            }
            $crate::kernel::unchained::KeyShape::Fixed(8) => {
                const $width: usize = 8;
                $body
            }
            _ => $other,
        }
    };
}

// The submodules use the macros above, so they come after them.
mod dense;
#[cfg(feature = "jni-exports")]
mod ffi;
mod rows;
mod summary;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_rows;
#[cfg(test)]
mod tests_summary;

fn check_batch_width(shape: KeyShape, keys: &Keys<'_>) -> KernelResult<()> {
    if keys.width() != shape.width() {
        return Err(KernelError::invalid(format!(
            "key batch width does not match the key set [expected={}, actual={}]",
            shape.width(),
            keys.width()
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Lane: the per-driver build buffer
// ---------------------------------------------------------------------------

/// The keys one Java driver collected, split by partition, with their
/// payload: nothing for KEYSET, the row reference for KEYROWS, the value for
/// SUMMARY. Create one per build driver with [`KeySet::new_lane`], feed it
/// with [`Lane::collect`] or [`Lane::collect_payload`], pass all lanes to
/// [`KeySet::finalize_partition`], which frees each partition of them that it
/// finalized, then drop them.
pub struct Lane {
    set_id: u64,
    shape: KeyShape,
    kind: KeyKind,
    content: Content,
    partition_bits: u32,
    tier: Tier,
    /// Partition `p` belongs to the finalize call that builds the set's
    /// partition `p`: see [`Self::partition`].
    partitions: AcVec<UnsafeCell<LanePartition>>,
    /// Rows collected, duplicates included.
    rows: u64,
    /// Integer keys: the range of the collected keys.
    range: KeyRange,
    allocator: QdbAllocator,
}

// SAFETY: a lane is plain owned data plus allocator handles. The allocator
// only updates atomic counters (memory tracking is shared by all of a
// query's threads by design), so a lane may move to another thread. Shared
// references to it change nothing but the cells of `partitions`, which only
// finalize calls of the lane's set reach through them: each cell belongs to
// the one call that builds its partition (see `unsafe impl Sync for KeySet`),
// and the call that chooses the set's layout reads their sizes while every
// other call waits for it.
unsafe impl Send for Lane {}
unsafe impl Sync for Lane {}

/// One partition of a lane. Every row appends to all of its vectors
/// together, after reserving room in all of them, so the vectors always
/// describe the same rows even when an allocation fails mid-batch.
struct LanePartition {
    hashes: AcVec<u64>,
    /// Fixed keys back to back, or the arena of variable keys.
    data: AcVec<u8>,
    /// Variable keys: the end of each key in `data`. Empty for fixed keys.
    ends: AcVec<u64>,
    /// KEYROWS: each row's reference. SUMMARY: each row's value,
    /// sign-extended. Empty for KEYSET.
    payload: AcVec<u64>,
}

impl LanePartition {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            hashes: AcVec::new_in(allocator.clone()),
            data: AcVec::new_in(allocator.clone()),
            ends: AcVec::new_in(allocator.clone()),
            payload: AcVec::new_in(allocator.clone()),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.hashes.len()
    }

    /// Key `index`, which is below `len()`.
    #[inline(always)]
    fn key<K: KeyOps>(&self, ops: K, index: usize) -> &[u8] {
        if K::IS_VAR {
            let start = if index == 0 {
                0
            } else {
                self.ends[index - 1] as usize
            };
            &self.data[start..self.ends[index] as usize]
        } else {
            let width = ops.width();
            &self.data[index * width..(index + 1) * width]
        }
    }

    /// Row `index`'s payload, or 0 for a lane without payload.
    #[inline(always)]
    fn payload(&self, index: usize) -> u64 {
        self.payload.get(index).copied().unwrap_or(0)
    }

    #[inline(always)]
    fn push<K: KeyOps>(&mut self, hash: u64, key: &[u8], payload: Option<u64>) -> KernelResult<()> {
        self.hashes.reserve(1)?;
        self.data.reserve(key.len())?;
        if K::IS_VAR {
            self.ends.reserve(1)?;
        }
        if payload.is_some() {
            self.payload.reserve(1)?;
        }
        // Cannot fail: the room is reserved.
        self.hashes.push(hash)?;
        self.data.extend_from_slice(key)?;
        if K::IS_VAR {
            self.ends.push(self.data.len() as u64)?;
        }
        if let Some(payload) = payload {
            self.payload.push(payload)?;
        }
        Ok(())
    }

    fn memory_used(&self) -> usize {
        self.hashes.capacity() * size_of::<u64>()
            + self.data.capacity()
            + self.ends.capacity() * size_of::<u64>()
            + self.payload.capacity() * size_of::<u64>()
    }
}

/// [`Lane::collect`] and [`Lane::collect_payload`] as a [`SimdTask`].
struct CollectTask<'l, 'k, 'a> {
    lane: &'l mut Lane,
    keys: &'k Keys<'a>,
    payload: Option<&'k Keys<'a>>,
}

impl SimdTask for CollectTask<'_, '_, '_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Self::Output {
        let Self { lane, keys, payload } = self;
        with_key_ops!(lane.shape, |ops| lane
            .collect_with(simd, ops, keys, payload))
    }
}

impl Lane {
    /// Hashes every row of `keys` and appends it to the buffer of its
    /// partition, for a KEYSET. Allocates only when a buffer grows. After an
    /// error the lane holds a prefix of the batch's rows and the caller
    /// abandons the build.
    pub fn collect(&mut self, keys: &Keys<'_>) -> KernelResult<()> {
        if self.content != Content::Keys {
            return Err(KernelError::invalid(
                "a key set with row references or summaries collects keys with their payload",
            ));
        }
        check_batch_width(self.shape, keys)?;
        dispatch(self.tier, CollectTask { lane: self, keys, payload: None })
    }

    /// [`Self::collect`] for KEYROWS and SUMMARY: `payload` holds the
    /// reference (8 bytes) or value (the summary's value width) of each row
    /// of the batch.
    pub fn collect_payload(&mut self, keys: &Keys<'_>, payload: &Keys<'_>) -> KernelResult<()> {
        let width = self.content.payload_width()? as usize;
        check_batch_width(self.shape, keys)?;
        if payload.width() != width || payload.count() != keys.count() {
            return Err(KernelError::invalid(format!(
                "payload column does not match the key set and batch [width={}, expectedWidth={width}, rows={}, batchRows={}]",
                payload.width(),
                payload.count(),
                keys.count()
            )));
        }
        dispatch(
            self.tier,
            CollectTask { lane: self, keys, payload: Some(payload) },
        )
    }

    #[inline(always)]
    fn collect_with<S: Simd, K: KeyOps>(
        &mut self,
        simd: S,
        ops: K,
        keys: &Keys<'_>,
        payload: Option<&Keys<'_>>,
    ) -> KernelResult<()> {
        let mut chunk = Chunk::new();
        let mut values = Words::new();
        let is_integer = self.kind == KeyKind::Integer;
        let sentinel = integer_sentinel(ops.width());
        let count = keys.count();
        let mut base = 0;
        while base < count {
            let len = (count - base).min(CHUNK);
            // Read and hash the whole chunk first: the hashes compute on
            // SIMD lanes, and a bad row fails before any row of the chunk
            // is appended.
            ops.load(simd, keys, base, len, &mut chunk)?;
            if let Some(payload) = payload {
                payload.load_column_words(base, len, &mut values)?;
            }
            if is_integer {
                simd.fold_range(&chunk.words, len, sentinel, &mut self.range);
            }
            for (i, &hash) in chunk.hashes[..len].iter().enumerate() {
                let partition = partition_of(hash, self.partition_bits);
                let value = payload.map(|_| values.0[i]);
                self.partitions[partition].get_mut().push::<K>(
                    hash,
                    ops.chunk_key(&chunk, i),
                    value,
                )?;
                self.rows += 1;
            }
            base += len;
        }
        Ok(())
    }

    /// Rows collected so far, duplicates included.
    pub fn row_count(&self) -> usize {
        self.rows as usize
    }

    /// Partition `partition` of the lane.
    ///
    /// # Safety
    /// The caller is the finalize call that builds partition `partition` of
    /// the lane's set, or the one that chooses the set's layout, or no
    /// finalize call runs.
    unsafe fn partition(&self, partition: usize) -> &LanePartition {
        // SAFETY: nobody writes the cell meanwhile (caller).
        unsafe { &*self.partitions[partition].get() }
    }

    /// Frees the rows of partition `partition`, which stays empty.
    ///
    /// # Safety
    /// The caller is the finalize call that built partition `partition` of the
    /// lane's set, and holds no reference to the lane's partition.
    unsafe fn free_partition(&self, partition: usize) {
        // SAFETY: nobody else reads or writes the cell (caller).
        unsafe { *self.partitions[partition].get() = LanePartition::new(&self.allocator) };
    }

    /// Bytes this lane holds through its allocator.
    pub fn memory_used(&mut self) -> usize {
        self.partitions.capacity() * size_of::<UnsafeCell<LanePartition>>()
            + self
                .partitions
                .iter_mut()
                .map(|partition| partition.get_mut().memory_used())
                .sum::<usize>()
    }

    /// What the lane's set holds: see [`KeySet::content`].
    pub fn content(&self) -> Content {
        self.content
    }
}

// ---------------------------------------------------------------------------
// Finalize scratch: open-addressing set of (hash, lane row) references
// ---------------------------------------------------------------------------

/// A distinct key found during finalize: its hash, where it lives, as
/// `(lane << 48 | row) + 1`, and what the set keeps for it. Zero marks an
/// empty entry.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
struct DedupEntry<P> {
    hash: u64,
    reference: u64,
    payload: P,
}

impl<P: Claim> Claim for DedupEntry<P> {}

const REF_ROW_BITS: u32 = 48;
const REF_ROW_MASK: u64 = (1 << REF_ROW_BITS) - 1;

#[inline(always)]
fn encode_ref(lane: usize, row: usize) -> u64 {
    (((lane as u64) << REF_ROW_BITS) | row as u64) + 1
}

#[inline(always)]
fn decode_ref(reference: u64) -> (usize, usize) {
    let value = reference - 1;
    (
        (value >> REF_ROW_BITS) as usize,
        (value & REF_ROW_MASK) as usize,
    )
}

/// Linear-probing set used to deduplicate one partition. Its home slot uses
/// the same hash bits as the directory slot, so iterating it visits keys in
/// nearly ascending slot order and the scatter writes nearly sequentially.
struct DedupSet<P> {
    entries: AcVec<DedupEntry<P>>,
    mask: usize,
    shift: u32,
    partition_bits: u32,
    len: usize,
}

impl<P: TuplePayload> DedupSet<P> {
    fn for_rows(rows: usize, partition_bits: u32, allocator: &QdbAllocator) -> KernelResult<Self> {
        let capacity = rows
            .saturating_mul(2)
            .clamp(DEDUP_MIN_CAPACITY, DEDUP_MAX_INITIAL_CAPACITY)
            .next_power_of_two();
        Self::with_capacity(capacity, partition_bits, allocator.clone())
    }

    fn with_capacity(
        capacity: usize,
        partition_bits: u32,
        allocator: QdbAllocator,
    ) -> KernelResult<Self> {
        debug_assert!(capacity.is_power_of_two());
        let mut entries = AcVec::with_capacity_in(capacity, allocator)?;
        entries.resize(capacity, DedupEntry::default())?;
        Ok(Self {
            entries,
            mask: capacity - 1,
            shift: 63 - capacity.trailing_zeros(),
            partition_bits,
            len: 0,
        })
    }

    #[inline(always)]
    fn home(&self, hash: u64) -> usize {
        slot_of(hash, self.partition_bits, self.shift)
    }

    /// Adds the key unless `is_same` finds it among entries of equal hash.
    /// Returns the key's entry and whether it was added.
    #[inline(always)]
    fn insert(
        &mut self,
        hash: u64,
        reference: u64,
        is_same: impl Fn(u64) -> bool,
    ) -> KernelResult<(&mut DedupEntry<P>, bool)> {
        if (self.len + 1) * 2 > self.entries.len() {
            self.grow()?;
        }
        let mut pos = self.home(hash);
        loop {
            let entry = &self.entries[pos];
            if entry.reference == 0 {
                self.entries[pos] = DedupEntry { hash, reference, payload: P::default() };
                self.len += 1;
                return Ok((&mut self.entries[pos], true));
            }
            if entry.hash == hash && is_same(entry.reference) {
                return Ok((&mut self.entries[pos], false));
            }
            pos = (pos + 1) & self.mask;
        }
    }

    #[cold]
    fn grow(&mut self) -> KernelResult<()> {
        let mut bigger = Self::with_capacity(
            self.entries.len() * 2,
            self.partition_bits,
            self.entries.allocator().clone(),
        )?;
        for entry in self.occupied() {
            let mut pos = bigger.home(entry.hash);
            while bigger.entries[pos].reference != 0 {
                pos = (pos + 1) & bigger.mask;
            }
            bigger.entries[pos] = *entry;
        }
        bigger.len = self.len;
        *self = bigger;
        Ok(())
    }

    fn occupied(&self) -> impl Iterator<Item = &DedupEntry<P>> + Clone {
        self.entries.iter().filter(|entry| entry.reference != 0)
    }
}

// ---------------------------------------------------------------------------
// Representation
// ---------------------------------------------------------------------------

/// What the lanes of a build hold, as far as the choice of representation
/// goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Basis {
    lanes: usize,
    rows: u64,
    range: KeyRange,
}

impl Basis {
    fn of(lanes: &[&Lane]) -> Self {
        Self {
            lanes: lanes.len(),
            rows: lanes.iter().map(|lane| lane.rows).sum(),
            range: lanes
                .iter()
                .fold(KeyRange::EMPTY, |range, lane| range.merge(lane.range)),
        }
    }
}

/// How a set stores its keys.
enum Layout {
    Unchained,
    /// DENSE KEYSET.
    Bitmap(DenseBitmap),
    /// DENSE KEYROWS.
    Rows(DenseRows),
    /// DENSE SUMMARY.
    Summaries(DenseSummaries),
}

/// A set's choice of [`Layout`].
struct Decision {
    layout: Layout,
    /// What the lanes of the deciding finalize call held; every finalize
    /// call must pass lanes that hold the same. `None` for byte keys, which
    /// are UNCHAINED from the start.
    basis: Option<Basis>,
}

/// The rows a probe keeps: the matches, or the rows below `len` without one.
#[inline(always)]
fn keep_mask(found: &RowMask, keep_matches: bool, len: usize) -> RowMask {
    if keep_matches {
        *found
    } else {
        let mut keep = rows_below(len);
        for (keep, found) in keep.iter_mut().zip(found) {
            *keep &= !found;
        }
        keep
    }
}

// ---------------------------------------------------------------------------
// UNCHAINED sub-tables
// ---------------------------------------------------------------------------

/// What a probe reads first for a partition: kept apart from the sub-tables
/// so that all partitions' headers share a few cache lines.
#[derive(Clone, Copy)]
struct ProbeHeader {
    /// `S + 1` directory entries.
    dir: *const u64,
    /// First tuple, for prefetching: fixed keys or `VarTuple`s.
    tuples: *const u8,
    /// First payload, for prefetching: row references or summaries; null
    /// for a KEYSET.
    payload: *const u8,
    /// `63 - log2(S)`, see [`slot_of`].
    slot_shift: u32,
}

impl ProbeHeader {
    fn empty() -> Self {
        Self {
            dir: EMPTY_DIRECTORY.as_ptr(),
            tuples: std::ptr::null(),
            payload: std::ptr::null(),
            slot_shift: 63,
        }
    }
}

/// The finished table of one partition.
struct SubTable {
    dir: AcVec<u64>,
    /// Fixed keys back to back and [`TUPLE_PADDING`] zeros, or the arena of
    /// variable keys.
    data: AcVec<u8>,
    /// Variable keys' tuples. Empty for fixed keys.
    var: AcVec<VarTuple>,
    /// KEYROWS: each tuple's row reference. Empty otherwise.
    refs: AcVec<u64>,
    /// SUMMARY: each tuple's summary. Empty otherwise.
    summaries: AcVec<Summary>,
    tuples: usize,
    slot_shift: u32,
}

impl SubTable {
    fn empty(allocator: &QdbAllocator) -> Self {
        Self {
            dir: AcVec::new_in(allocator.clone()),
            data: AcVec::new_in(allocator.clone()),
            var: AcVec::new_in(allocator.clone()),
            refs: AcVec::new_in(allocator.clone()),
            summaries: AcVec::new_in(allocator.clone()),
            tuples: 0,
            slot_shift: 63,
        }
    }

    fn memory_used(&self) -> usize {
        self.dir.capacity() * size_of::<u64>()
            + self.data.capacity()
            + self.var.capacity() * size_of::<VarTuple>()
            + self.refs.capacity() * size_of::<u64>()
            + self.summaries.capacity() * size_of::<Summary>()
    }
}

/// What a tuple of a sub-table carries besides its key, in an array beside
/// the keys: nothing (KEYSET), a row reference (KEYROWS) or a summary
/// (SUMMARY).
trait TuplePayload: Copy + Default + Claim {
    /// Sizes the payload array of `table` for `tuples` tuples.
    fn allocate(table: &mut SubTable, tuples: usize) -> KernelResult<()>;

    /// Stores tuple `pos`'s payload, `pos` below the allocated count.
    fn store(self, table: &mut SubTable, pos: usize);

    /// The first payload, for prefetching.
    fn base(table: &SubTable) -> *const u8;
}

impl TuplePayload for () {
    fn allocate(_table: &mut SubTable, _tuples: usize) -> KernelResult<()> {
        Ok(())
    }

    #[inline(always)]
    fn store(self, _table: &mut SubTable, _pos: usize) {}

    fn base(_table: &SubTable) -> *const u8 {
        std::ptr::null()
    }
}

impl TuplePayload for u64 {
    fn allocate(table: &mut SubTable, tuples: usize) -> KernelResult<()> {
        table.refs.resize(tuples, 0)?;
        Ok(())
    }

    #[inline(always)]
    fn store(self, table: &mut SubTable, pos: usize) {
        table.refs[pos] = self;
    }

    fn base(table: &SubTable) -> *const u8 {
        table.refs.as_ptr() as *const u8
    }
}

impl TuplePayload for Summary {
    fn allocate(table: &mut SubTable, tuples: usize) -> KernelResult<()> {
        table.summaries.resize(tuples, Summary::default())?;
        Ok(())
    }

    #[inline(always)]
    fn store(self, table: &mut SubTable, pos: usize) {
        table.summaries[pos] = self;
    }

    fn base(table: &SubTable) -> *const u8 {
        table.summaries.as_ptr() as *const u8
    }
}

/// Finds the directory entry of a hash: the header of its partition, then
/// its slot.
struct Locator<'a> {
    headers: &'a [UnsafeCell<ProbeHeader>],
    partition_bits: u32,
}

impl Locator<'_> {
    /// The address of the directory entry `dir[slot]` of `hash`'s slot,
    /// whose next entry `dir[slot + 1]` holds the slot's end and bloom, and
    /// `hash`'s partition.
    #[inline(always)]
    fn locate(&self, hash: u64) -> (*const u64, usize) {
        let partition = partition_of(hash, self.partition_bits);
        debug_assert!(partition < self.headers.len());
        // SAFETY: `partition_of` returns fewer than 2^partition_bits values,
        // the length of `headers`; the set is finalized, so no cell is
        // written any more.
        let header = unsafe { &*self.headers.get_unchecked(partition).get() };
        let slot = slot_of(hash, self.partition_bits, header.slot_shift);
        // SAFETY: `slot` is below 2^(63 - slot_shift) = S and the directory
        // has S + 1 entries, so `slot` and `slot + 1` are in bounds.
        (unsafe { header.dir.add(slot) }, partition)
    }
}

/// Whether the bloom of directory entry `entry` admits `hash`'s tag.
#[inline(always)]
fn bloom_admits(entry: u64, hash: u64) -> bool {
    tag_of(hash) as u64 & !entry & DIR_BLOOM_MASK == 0
}

/// Where stage 2 of an UNCHAINED probe found each row of a chunk: the
/// address of its directory entry, and its partition.
type Dirs = [*const u64; CHUNK];
type Partitions = [u16; CHUNK];

/// [`KeySet::probe`] as a [`SimdTask`].
struct ProbeTask<'s, 'k, 'a, 'o> {
    set: &'s KeySet,
    layout: &'s Layout,
    keys: &'k Keys<'a>,
    keep_matches: bool,
    out: &'o mut [i32],
}

impl SimdTask for ProbeTask<'_, '_, '_, '_> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Self::Output {
        let Self { set, layout, keys, keep_matches, out } = self;
        match layout {
            Layout::Unchained => with_key_ops!(set.shape, |ops| set.probe_unchained(
                simd,
                ops,
                keys,
                keep_matches,
                out
            )),
            Layout::Bitmap(bitmap) => with_word_width!(
                set.shape,
                W => bitmap.probe::<S, W>(simd, keys, keep_matches, out),
                Err(KernelError::invalid("dense key set of non-integer keys"))
            ),
            Layout::Rows(_) | Layout::Summaries(_) => Err(wrong_content("keys")),
        }
    }
}

/// The error of a call that needs another content than the set's.
#[cold]
fn wrong_content(needed: &str) -> KernelError {
    KernelError::invalid(format!("the call needs a key set of {needed}"))
}

// ---------------------------------------------------------------------------
// KeySet
// ---------------------------------------------------------------------------

/// A set of join keys, with row references or summaries by its [`Content`],
/// built in parallel from [`Lane`]s and probed concurrently. See the module
/// documentation for the layouts and the threading contract.
pub struct KeySet {
    id: u64,
    shape: KeyShape,
    kind: KeyKind,
    content: Content,
    partition_bits: u32,
    tier: Tier,
    /// Written by the finalize call that claimed the partition; read by
    /// probes after every partition is finalized.
    headers: AcVec<UnsafeCell<ProbeHeader>>,
    /// Same discipline as `headers`.
    tables: AcVec<UnsafeCell<SubTable>>,
    states: AcVec<AtomicU8>,
    /// Byte keys: UNCHAINED from creation. Integer keys: set by the first
    /// finalize call, from its lanes.
    decision: OnceLock<Decision>,
    /// Finalized partitions. A probe that reads `partition_count()` here
    /// (acquire) sees every finalize's writes (each finalize increments with
    /// release after writing its partition).
    finalized: AtomicUsize,
    /// Distinct keys (KEYSET, SUMMARY) or rows (KEYROWS) of the finalized
    /// partitions.
    distinct: AtomicU64,
    allocator: QdbAllocator,
}

// SAFETY: the cells in `headers` and `tables` are the only shared mutable
// state outside atomics and the `OnceLock`. Cell `p` is written only by the
// finalize call that moved `states[p]` from PENDING to BUILDING; a
// compare-and-swap admits exactly one such call at a time, and that call
// publishes its writes with a release increment of `finalized`. Probes read
// the cells only after an acquire load of `finalized` returns the partition
// count, at which point every state is DONE and no write can follow.
// Finalize never reads another partition's cells. The raw pointers in
// `ProbeHeader` point into heap buffers owned by `tables`, which outlive
// every reader and never reallocate after finalize. The DENSE layouts are
// only written through atomics, and their writes reach probes by the same
// release and acquire on `finalized`. The allocator only updates atomic
// counters.
unsafe impl Send for KeySet {}
unsafe impl Sync for KeySet {}

impl KeySet {
    /// A set of `content` for keys of `key_width` bytes (0: variable-width)
    /// of kind `key_kind`, sized for about `estimated_keys` build rows from
    /// `lanes` concurrent drivers, running the SIMD tier `isa`, which the CPU
    /// must support.
    pub fn new(
        allocator: QdbAllocator,
        content: Content,
        key_width: u32,
        key_kind: KeyKind,
        estimated_keys: u64,
        lanes: u32,
        isa: Isa,
    ) -> KernelResult<Self> {
        let shape = KeyShape::from_width(key_width)?;
        let partition_bits = partition_bits_for(shape, content, estimated_keys, lanes);
        Self::with_partition_bits(allocator, content, shape, key_kind, partition_bits, isa)
    }

    /// A set of `content` with exactly `2^partition_bits` partitions.
    pub fn with_partition_bits(
        allocator: QdbAllocator,
        content: Content,
        shape: KeyShape,
        key_kind: KeyKind,
        partition_bits: u32,
        isa: Isa,
    ) -> KernelResult<Self> {
        let tier = Tier::new(isa)?;
        if partition_bits > MAX_PARTITION_BITS {
            return Err(KernelError::invalid(format!(
                "too many partitions [bits={partition_bits}, max={MAX_PARTITION_BITS}]"
            )));
        }
        if key_kind == KeyKind::Integer && !matches!(shape, KeyShape::Fixed(1 | 2 | 4 | 8)) {
            return Err(KernelError::invalid(format!(
                "integer keys must be 1, 2, 4 or 8 bytes wide [width={}]",
                shape.width()
            )));
        }
        let partitions = 1usize << partition_bits;
        let mut headers = AcVec::with_capacity_in(partitions, allocator.clone())?;
        headers.resize_with(partitions, || UnsafeCell::new(ProbeHeader::empty()))?;
        let mut tables = AcVec::with_capacity_in(partitions, allocator.clone())?;
        tables.resize_with(partitions, || UnsafeCell::new(SubTable::empty(&allocator)))?;
        let mut states = AcVec::with_capacity_in(partitions, allocator.clone())?;
        states.resize_with(partitions, || AtomicU8::new(PENDING))?;
        let decision = OnceLock::new();
        if key_kind == KeyKind::Bytes {
            // The cell is new, so the value always lands.
            let _ = decision.set(Decision { layout: Layout::Unchained, basis: None });
        }
        Ok(Self {
            id: NEXT_SET_ID.fetch_add(1, Ordering::Relaxed),
            shape,
            kind: key_kind,
            content,
            partition_bits,
            tier,
            headers,
            tables,
            states,
            decision,
            finalized: AtomicUsize::new(0),
            distinct: AtomicU64::new(0),
            allocator,
        })
    }

    pub fn shape(&self) -> KeyShape {
        self.shape
    }

    pub fn kind(&self) -> KeyKind {
        self.kind
    }

    pub fn content(&self) -> Content {
        self.content
    }

    /// The SIMD tier this set runs.
    pub fn isa(&self) -> Isa {
        self.tier.isa()
    }

    pub fn partition_count(&self) -> usize {
        1 << self.partition_bits
    }

    /// How the set stores its keys, once known: from creation for byte
    /// keys, from the first successful finalize call for integer keys.
    pub fn representation(&self) -> Option<Representation> {
        self.decision.get().map(|decision| match decision.layout {
            Layout::Unchained => Representation::Unchained,
            Layout::Bitmap(_) | Layout::Rows(_) | Layout::Summaries(_) => Representation::Dense,
        })
    }

    /// Whether every partition is finalized, so the set can be probed.
    pub fn is_finalized(&self) -> bool {
        self.finalized.load(Ordering::Acquire) == self.partition_count()
    }

    /// The distinct keys of the finalized partitions for a KEYSET or a
    /// SUMMARY, their rows for KEYROWS: the set's size once
    /// [`Self::is_finalized`].
    pub fn distinct_count(&self) -> u64 {
        self.distinct.load(Ordering::Relaxed)
    }

    /// Bytes this set holds through its allocator, lanes excluded. Counts the
    /// partitions only once the set is finalized.
    pub fn memory_used(&self) -> usize {
        let mut bytes = self.headers.capacity() * size_of::<UnsafeCell<ProbeHeader>>()
            + self.tables.capacity() * size_of::<UnsafeCell<SubTable>>()
            + self.states.capacity() * size_of::<AtomicU8>();
        match self.decision.get().map(|decision| &decision.layout) {
            Some(Layout::Bitmap(bitmap)) => bytes += bitmap.memory_used(),
            Some(Layout::Rows(rows)) => bytes += rows.memory_used(),
            Some(Layout::Summaries(summaries)) => bytes += summaries.memory_used(),
            Some(Layout::Unchained) | None => {}
        }
        if self.is_finalized() {
            for table in self.tables.iter() {
                // SAFETY: finalized, so no cell is written any more.
                bytes += unsafe { &*table.get() }.memory_used();
            }
        }
        bytes
    }

    /// A new, empty lane for one build driver.
    pub fn new_lane(&self) -> KernelResult<Lane> {
        let partitions = self.partition_count();
        let mut lane_partitions = AcVec::with_capacity_in(partitions, self.allocator.clone())?;
        lane_partitions.resize_with(partitions, || {
            UnsafeCell::new(LanePartition::new(&self.allocator))
        })?;
        Ok(Lane {
            set_id: self.id,
            shape: self.shape,
            kind: self.kind,
            content: self.content,
            partition_bits: self.partition_bits,
            tier: self.tier,
            partitions: lane_partitions,
            rows: 0,
            range: KeyRange::EMPTY,
            allocator: self.allocator.clone(),
        })
    }

    /// Builds partition `partition` from the keys every lane collected for
    /// it. Calls for distinct partitions may run concurrently; each
    /// partition is finalized exactly once, and every call receives the
    /// same lanes. The lanes must not change while any finalize reads them.
    /// On error the partition stays unfinalized and may be finalized again.
    pub fn finalize_partition(&self, partition: usize, lanes: &[&Lane]) -> KernelResult<()> {
        let partitions = self.partition_count();
        if partition >= partitions {
            return Err(KernelError::invalid(format!(
                "partition out of range [partition={partition}, partitionCount={partitions}]"
            )));
        }
        if lanes.len() > MAX_LANES {
            return Err(KernelError::invalid(format!(
                "too many lanes [lanes={}, max={MAX_LANES}]",
                lanes.len()
            )));
        }
        if lanes.iter().any(|lane| lane.set_id != self.id) {
            return Err(KernelError::invalid("lane belongs to another key set"));
        }
        let decision = self.decide(lanes)?;
        let state = &self.states[partition];
        if state
            .compare_exchange(PENDING, BUILDING, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(KernelError::invalid(format!(
                "partition is already finalized [partition={partition}]"
            )));
        }
        let built = match &decision.layout {
            Layout::Unchained => self.finalize_unchained(partition, lanes),
            Layout::Bitmap(bitmap) => with_word_width!(
                self.shape,
                W => bitmap.insert::<W>(partition, lanes),
                Err(KernelError::invalid("dense key set of non-integer keys"))
            ),
            Layout::Rows(rows) => with_word_width!(
                self.shape,
                W => rows.insert::<W>(partition, lanes),
                Err(KernelError::invalid("dense key set of non-integer keys"))
            ),
            Layout::Summaries(summaries) => with_word_width!(
                self.shape,
                W => summaries.insert::<W>(partition, lanes),
                Err(KernelError::invalid("dense key set of non-integer keys"))
            ),
        };
        match built {
            Ok(distinct) => {
                for lane in lanes {
                    // SAFETY: this call moved the partition to BUILDING, so it
                    // is the only one that reaches it, and it finished reading.
                    unsafe { lane.free_partition(partition) };
                }
                state.store(DONE, Ordering::Release);
                self.distinct.fetch_add(distinct, Ordering::Relaxed);
                self.finalized.fetch_add(1, Ordering::Release);
                Ok(())
            }
            Err(error) => {
                state.store(PENDING, Ordering::Release);
                Err(error)
            }
        }
    }

    /// The set's [`Decision`]: made by the first call from its lanes, and
    /// checked against the lanes of every later call.
    fn decide(&self, lanes: &[&Lane]) -> KernelResult<&Decision> {
        let basis = (self.kind == KeyKind::Integer).then(|| Basis::of(lanes));
        let decision = self.decision.get_or_try_init(|| {
            // Integer sets only: byte sets hold their decision from creation.
            let basis = basis.unwrap_or(Basis { lanes: 0, rows: 0, range: KeyRange::EMPTY });
            self.choose(basis, lanes)
        })?;
        if decision.basis.is_some() && decision.basis != basis {
            return Err(KernelError::invalid(format!(
                "finalize got other lanes than the first finalize call of the key set [lanes={}, rows={}]",
                lanes.len(),
                basis.map_or(0, |basis| basis.rows)
            )));
        }
        Ok(decision)
    }

    fn choose(&self, basis: Basis, lanes: &[&Lane]) -> KernelResult<Decision> {
        let width = self.shape.width();
        let layout = match dense::dense_entries(&basis, width, self.content) {
            None => Layout::Unchained,
            Some(entries) => match self.content {
                Content::Keys => {
                    let bitmap = DenseBitmap::new(entries, &basis, width, &self.allocator)?;
                    if basis.range.has_sentinel {
                        // The bitmap keeps the sentinel in a flag, which no
                        // finalize call counts.
                        self.distinct.fetch_add(1, Ordering::Relaxed);
                    }
                    Layout::Bitmap(bitmap)
                }
                Content::Rows => Layout::Rows(DenseRows::new(
                    entries,
                    &basis,
                    width,
                    self.partition_count(),
                    lanes,
                    &self.allocator,
                )?),
                Content::Summary(spec) => Layout::Summaries(DenseSummaries::new(
                    entries,
                    &basis,
                    width,
                    spec,
                    &self.allocator,
                )?),
            },
        };
        Ok(Decision { layout, basis: Some(basis) })
    }

    /// Builds and publishes the UNCHAINED sub-table of `partition`, and
    /// returns its tuple count.
    fn finalize_unchained(&self, partition: usize, lanes: &[&Lane]) -> KernelResult<u64> {
        let table = with_key_ops!(self.shape, |ops| match self.content {
            Content::Keys => self.build_distinct::<_, ()>(ops, partition, lanes, |_, _| {}),
            Content::Rows => self.build_rows(ops, partition, lanes),
            Content::Summary(spec) =>
                self.build_distinct::<_, Summary>(ops, partition, lanes, |summary, value| summary
                    .fold(&spec, value as i64),),
        })?;
        let header = ProbeHeader {
            dir: table.dir.as_ptr(),
            tuples: if self.shape == KeyShape::Var {
                table.var.as_ptr() as *const u8
            } else {
                table.data.as_ptr()
            },
            payload: match self.content {
                Content::Keys => <() as TuplePayload>::base(&table),
                Content::Rows => <u64 as TuplePayload>::base(&table),
                Content::Summary(_) => <Summary as TuplePayload>::base(&table),
            },
            slot_shift: table.slot_shift,
        };
        let tuples = table.tuples as u64;
        // SAFETY: the compare-and-swap in `finalize_partition` made this
        // call the only writer of cell `partition`, and no probe reads it
        // before `finalized` counts it (see `unsafe impl Sync`). Moving the
        // table keeps its heap buffers, so `header` stays valid.
        unsafe {
            *self.tables[partition].get() = table;
            *self.headers[partition].get() = header;
        }
        Ok(tuples)
    }

    /// The sub-table of a KEYSET or SUMMARY partition: one tuple per
    /// distinct key, whose payload `fold` accumulates from the payloads of
    /// the key's rows.
    fn build_distinct<K: KeyOps, P: TuplePayload>(
        &self,
        ops: K,
        partition: usize,
        lanes: &[&Lane],
        fold: impl Fn(&mut P, u64),
    ) -> KernelResult<SubTable> {
        let key_of = |reference: u64| {
            let (lane, row) = decode_ref(reference);
            // SAFETY: this call builds `partition`, see `finalize_partition`.
            unsafe { lanes[lane].partition(partition) }.key(ops, row)
        };
        let rows: usize = lanes
            .iter()
            // SAFETY: as above.
            .map(|lane| unsafe { lane.partition(partition) }.len())
            .sum();
        let mut set = DedupSet::<P>::for_rows(rows, self.partition_bits, &self.allocator)?;
        let mut distinct_bytes = 0usize;
        for (lane_index, lane) in lanes.iter().enumerate() {
            // SAFETY: as above.
            let source = unsafe { lane.partition(partition) };
            for (row, &hash) in source.hashes.iter().enumerate() {
                let key = source.key(ops, row);
                let (entry, is_new) = set.insert(hash, encode_ref(lane_index, row), |other| {
                    ops.eq(key, key_of(other))
                })?;
                fold(&mut entry.payload, source.payload(row));
                if K::IS_VAR && is_new {
                    distinct_bytes += key.len();
                }
            }
        }
        let entries = set
            .occupied()
            .map(|entry| (entry.hash, entry.reference, entry.payload));
        self.lay_out(ops, partition, lanes, set.len, distinct_bytes, entries)
    }

    /// The sub-table of a KEYROWS partition: one tuple per row, duplicates
    /// included, whose payload is the row's reference.
    fn build_rows<K: KeyOps>(
        &self,
        ops: K,
        partition: usize,
        lanes: &[&Lane],
    ) -> KernelResult<SubTable> {
        // SAFETY: this call builds `partition`, see `finalize_partition`.
        let sources = lanes
            .iter()
            .map(|lane| unsafe { lane.partition(partition) });
        let rows = sources.clone().map(LanePartition::len).sum();
        let bytes = if K::IS_VAR {
            sources.clone().map(|source| source.data.len()).sum()
        } else {
            0
        };
        let entries = sources.enumerate().flat_map(|(lane, source)| {
            source
                .hashes
                .iter()
                .enumerate()
                .map(move |(row, &hash)| (hash, encode_ref(lane, row), source.payload(row)))
        });
        self.lay_out(ops, partition, lanes, rows, bytes, entries)
    }

    /// Lays out `count` tuples, given as `(hash, lane reference, payload)`,
    /// into a sub-table: sizes the directory by `count`, counts the tuples
    /// and ORs their tags per slot, turns the counts into start offsets with
    /// an exclusive prefix sum, then scatters the keys and payloads.
    /// `var_bytes` is the total length of variable keys.
    fn lay_out<K: KeyOps, P: TuplePayload>(
        &self,
        ops: K,
        partition: usize,
        lanes: &[&Lane],
        count: usize,
        var_bytes: usize,
        entries: impl Iterator<Item = (u64, u64, P)> + Clone,
    ) -> KernelResult<SubTable> {
        let key_of = |reference: u64| {
            let (lane, row) = decode_ref(reference);
            // SAFETY: this call builds `partition`, see `finalize_partition`.
            unsafe { lanes[lane].partition(partition) }.key(ops, row)
        };
        let mut table = SubTable::empty(&self.allocator);

        // 1. Size the directory by the tuple count.
        let slots = count
            .saturating_mul(9)
            .div_ceil(8)
            .next_power_of_two()
            .max(1);
        let slot_shift = 63 - slots.trailing_zeros();
        table.dir = AcVec::with_capacity_in(slots + 1, self.allocator.clone())?;
        table.dir.resize(slots + 1, 0u64)?;
        let dir = &mut table.dir;

        // 2. Count tuples and OR tags per slot.
        for (hash, _, _) in entries.clone() {
            let slot = slot_of(hash, self.partition_bits, slot_shift);
            let cell = &mut dir[slot + 1];
            *cell = (*cell + DIR_ONE) | tag_of(hash) as u64;
        }

        // 3. Exclusive prefix sum: each entry now holds its slot's start.
        let mut start = 0u64;
        for cell in dir[1..].iter_mut() {
            let slot_count = *cell >> DIR_SHIFT;
            *cell = (start << DIR_SHIFT) | (*cell & DIR_BLOOM_MASK);
            start += slot_count;
        }

        // 4. Scatter: each write advances its slot's entry, which ends at
        //    the slot's end, as the directory format wants. Fixed tuples end
        //    in zeros a vector compare may read past the last tuple.
        let width = ops.width();
        if K::IS_VAR {
            table.data.reserve(var_bytes)?;
            table.var.resize(count, VarTuple::default())?;
        } else {
            table.data.resize(count * width + TUPLE_PADDING, 0u8)?;
        }
        P::allocate(&mut table, count)?;
        for (hash, reference, payload) in entries {
            let slot = slot_of(hash, self.partition_bits, slot_shift);
            let cell = &mut table.dir[slot + 1];
            let pos = (*cell >> DIR_SHIFT) as usize;
            *cell += DIR_ONE;
            let key = key_of(reference);
            if K::IS_VAR {
                let offset = table.data.len();
                table.data.extend_from_slice(key)?;
                table.var[pos] = VarTuple {
                    hash,
                    offset: offset as u64,
                    len: key.len() as u32,
                    _reserved: 0,
                };
            } else {
                table.data[pos * width..(pos + 1) * width].copy_from_slice(key);
            }
            payload.store(&mut table, pos);
        }
        debug_assert_eq!(table.dir[slots] >> DIR_SHIFT, count as u64);
        table.tuples = count;
        table.slot_shift = slot_shift;
        Ok(table)
    }

    /// The layout of a finalized set, after checking that it holds
    /// `content`.
    fn finalized_layout(&self, content: &str, is_content: bool) -> KernelResult<&Layout> {
        if !is_content {
            return Err(wrong_content(content));
        }
        if !self.is_finalized() {
            return Err(KernelError::invalid(
                "key set is probed before all its partitions are finalized",
            ));
        }
        // A finalized set has a decision: every finalize call makes or
        // reads one first.
        match self.decision.get() {
            Some(decision) => Ok(&decision.layout),
            None => Err(KernelError::invalid("finalized key set has no layout")),
        }
    }

    /// Writes to `out` the indexes of the batch rows that have a match
    /// ([`ProbeMode::Semi`]) or none ([`ProbeMode::Anti`]), in ascending
    /// order, and returns how many it wrote. `out` must hold at least
    /// `keys.count()` entries; entries after the returned count may change.
    /// Allocates nothing. KEYSET only.
    pub fn probe(&self, keys: &Keys<'_>, mode: ProbeMode, out: &mut [i32]) -> KernelResult<usize> {
        let layout = self.finalized_layout("keys", self.content == Content::Keys)?;
        check_batch_width(self.shape, keys)?;
        check_selection_capacity(keys, out)?;
        dispatch(
            self.tier,
            ProbeTask {
                set: self,
                layout,
                keys,
                keep_matches: mode == ProbeMode::Semi,
                out,
            },
        )
    }

    /// Whether probes prefetch: see [`PREFETCH_MIN_KEYS`].
    fn is_prefetching(&self) -> bool {
        self.distinct_count() >= PREFETCH_MIN_KEYS
    }

    /// Stages 1 to 3 of an UNCHAINED probe of rows `base..base + len`:
    /// reads and hashes their keys into `chunk`, locates each row's
    /// directory entry into `slots`, and returns the rows whose slot's bloom
    /// admits their tag: the candidates.
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    fn locate<'a, S: Simd, K: KeyOps>(
        &self,
        simd: S,
        ops: K,
        keys: &Keys<'a>,
        base: usize,
        len: usize,
        is_prefetching: bool,
        chunk: &mut Chunk<'a>,
        dirs: &mut Dirs,
        partitions: &mut Partitions,
    ) -> KernelResult<RowMask> {
        let locator = Locator {
            headers: self.headers.as_slice(),
            partition_bits: self.partition_bits,
        };
        // Stage 1: read and hash every key of the chunk.
        ops.load(simd, keys, base, len, chunk)?;

        // Stages 2 and 3: locate each row's directory entry, then test its
        // bloom tag into the candidate mask. A large table first starts the
        // loads of the whole chunk; a small one is in cache and tests each
        // entry right away.
        let mut candidates = [0u64; MASK_WORDS];
        if is_prefetching {
            for i in 0..len {
                let (dir, partition) = locator.locate(chunk.hashes[i]);
                prefetch_read(dir);
                dirs[i] = dir;
                partitions[i] = partition as u16;
            }
        }
        for (block, candidate) in candidates.iter_mut().enumerate() {
            let start = block * 64;
            let end = len.min(start + 64);
            let mut bits = 0u64;
            for i in start..end {
                let hash = chunk.hashes[i];
                if !is_prefetching {
                    let (dir, partition) = locator.locate(hash);
                    dirs[i] = dir;
                    partitions[i] = partition as u16;
                }
                // SAFETY: `locate` returns the address of an entry
                // followed by another one.
                let entry = unsafe { *dirs[i].add(1) };
                bits |= (bloom_admits(entry, hash) as u64) << (i - start);
            }
            *candidate = bits;
        }
        Ok(candidates)
    }

    /// Prefetches, for a large table, what stage 4 reads first for each
    /// candidate: the window at its slot's first tuple and, when
    /// `payload_size` is not 0, the first tuple's payload.
    #[inline(always)]
    fn prefetch_slots<S: Simd, K: KeyOps>(
        &self,
        ops: K,
        dirs: &Dirs,
        partitions: &Partitions,
        candidates: &RowMask,
        payload_size: usize,
    ) {
        let tuple_size = if K::IS_VAR {
            size_of::<VarTuple>()
        } else {
            ops.width()
        };
        // The last byte stage 4's first step reads, after the first one.
        let window_end = ops.window::<S>() - 1;
        for i in SetBits::new(candidates) {
            let i = i % CHUNK;
            // SAFETY: `locate` returns the address of an entry followed by
            // another one.
            let begin = (unsafe { *dirs[i] } >> DIR_SHIFT) as usize;
            // SAFETY: as in `Locator::locate`.
            let header = unsafe { &*self.headers.get_unchecked(partitions[i] as usize).get() };
            // Stage 4 reads the window at the slot's first tuple, which spans
            // two cache lines for a third of the slots of 8-byte keys:
            // prefetch both. Without the second prefetch, probes of 16M keys
            // ran up to 25% slower on an Apple M4.
            let first = header.tuples.wrapping_add(begin * tuple_size);
            prefetch_read(first);
            prefetch_read(first.wrapping_add(window_end));
            if payload_size != 0 {
                prefetch_read(header.payload.wrapping_add(begin * payload_size));
            }
        }
    }

    /// Stage 4's view of candidate row `i`: its slot's tuples `begin..end`
    /// and the sub-table that holds them.
    #[inline(always)]
    fn slot(&self, dirs: &Dirs, partitions: &Partitions, i: usize) -> (usize, usize, &SubTable) {
        let i = i % CHUNK;
        // SAFETY: `locate` returns the address of an entry followed by
        // another one.
        let (begin, end) = unsafe { (*dirs[i] >> DIR_SHIFT, *dirs[i].add(1) >> DIR_SHIFT) };
        // SAFETY: as for `headers` in `Locator::locate`.
        let table = unsafe { &*self.tables.get_unchecked(partitions[i] as usize).get() };
        (begin as usize, end as usize, table)
    }

    #[inline(always)]
    fn probe_unchained<S: Simd, K: KeyOps>(
        &self,
        simd: S,
        ops: K,
        keys: &Keys<'_>,
        keep_matches: bool,
        out: &mut [i32],
    ) -> KernelResult<usize> {
        let is_prefetching = self.is_prefetching();
        let mut chunk = Chunk::new();
        let mut dirs = [std::ptr::null(); CHUNK];
        let mut partitions = [0u16; CHUNK];
        let count = keys.count();
        let mut written = 0usize;
        let mut base = 0usize;
        while base < count {
            let len = (count - base).min(CHUNK);
            let candidates = self.locate(
                simd,
                ops,
                keys,
                base,
                len,
                is_prefetching,
                &mut chunk,
                &mut dirs,
                &mut partitions,
            )?;
            if is_prefetching {
                self.prefetch_slots::<S, K>(ops, &dirs, &partitions, &candidates, 0);
            }

            // Stage 4: compare the candidates' keys with their slot's tuples.
            let mut found = [0u64; MASK_WORDS];
            for i in SetBits::new(&candidates) {
                let i = i % CHUNK;
                let (begin, end, table) = self.slot(&dirs, &partitions, i);
                let is_hit = ops.contains(simd, table, begin, end, &chunk, i);
                found[i / 64] |= (is_hit as u64) << (i % 64);
            }

            // Stage 5: emit the kept rows' indexes in order.
            written = simd.compress(&keep_mask(&found, keep_matches, len), base, out, written);
            base += len;
        }
        Ok(written)
    }
}

/// Checks that `out` has room for a selection of every row of `keys`.
fn check_selection_capacity(keys: &Keys<'_>, out: &[i32]) -> KernelResult<()> {
    if out.len() < keys.count() {
        return Err(KernelError::invalid(format!(
            "probe output is shorter than the batch [rows={}, capacity={}]",
            keys.count(),
            out.len()
        )));
    }
    Ok(())
}
