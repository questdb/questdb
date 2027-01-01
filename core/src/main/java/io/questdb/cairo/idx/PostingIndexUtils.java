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

package io.questdb.cairo.idx;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.std.FiberLocal;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FindVisitor;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * Constants and encoding/decoding utilities for the Posting index sealed format.
 *
 * <h2>Sealed stride encoding</h2>
 * <p>
 * At seal time the writer groups keys into strides of {@link #DENSE_STRIDE} (256)
 * consecutive keys and independently encodes each stride using the smaller of two
 * modes:
 *
 * <h3>Delta mode ({@link #STRIDE_MODE_DELTA}, 0x00) — per-key delta + FoR</h3>
 * <p>
 * Each key's sorted row-ID list is encoded independently:
 * <ol>
 *   <li>Delta-encode: compute successive differences.</li>
 *   <li>Split deltas into blocks of {@link #BLOCK_CAPACITY} (64).</li>
 *   <li>Per block: subtract min-delta (Frame of Reference), bitpack the residuals.</li>
 * </ol>
 * This exploits per-key regularity. Round-robin or periodic distributions produce
 * constant deltas (bitWidth=0), so delta mode compresses them to near zero.
 * The cost is per-key metadata: ~20 B of block headers per key regardless of how
 * few values the key holds.
 * <p>
 * <b>Wins when values/key is high</b> (≥ ~10) — the per-key overhead is amortised
 * and tight per-key delta distributions keep bitwidths low.
 *
 * <h3>Flat mode ({@link #STRIDE_MODE_FLAT}, 0x01) — stride-wide FoR</h3>
 * <p>
 * All values across all 256 keys in the stride are packed into a single contiguous
 * bitpacked array with one shared base value and one bitwidth:
 * <pre>
 *   packed_value[i] = (row_id[i] - baseValue)   // bitWidth bits each
 * </pre>
 * A prefix-count array maps each key to its slice of the flat array, enabling O(1)
 * random access per key. No delta encoding step — just raw FoR.
 * <p>
 * <b>Wins when values/key is low</b> (≤ ~8) — avoids the per-key metadata overhead
 * that dominates delta mode at low cardinality. The bitwidth is determined by the
 * full row-ID range within the stride, which is typically wider than per-key delta
 * ranges, so each value takes more bits. But eliminating per-key headers more than
 * compensates.
 * <p>
 * When a flat-mode bitwidth happens to land on 8, 16, or 32, the reader decodes via
 * native AVX2 ({@link BitpackUtils#unpackValuesFrom}), which provides ~5–10× higher
 * throughput than the Java scalar path. This is opportunistic — the writer never
 * inflates the bitwidth to reach an aligned boundary.
 *
 * <h3>Mode selection</h3>
 * <p>
 * The seal path trial-encodes both modes and picks whichever produces fewer bytes.
 * The threshold is purely size-based; there is no speed-vs-size trade-off knob.
 *
 * <h2>Per-key delta-encoded data layout</h2>
 * <pre>
 * blockCount           : 4B
 * valueCounts[]        : blockCount × 1B  (1–64 per block)
 * firstValues[]        : blockCount × 8B  (first absolute value per block)
 * minDeltas[]          : blockCount × 8B  (FoR reference per block)
 * bitWidths[]          : blockCount × 1B
 * packedOffsets[]      : blockCount × 8B  (byte offset from packed data start per block)
 * packedBlock[0..n-1]  : variable size bitpacked residuals
 * </pre>
 *
 * <h2>Key file layout (.pk) — double-buffered 4 KB metadata pages</h2>
 * <pre>
 * Page A: [0, 4096)    Page B: [4096, 8192)
 *
 * Each page:
 *   [0-7]       sequence_start (8B)
 *   [8-15]      valueMemSize (8B)
 *   [16-19]     blockCapacity (4B)
 *   [20-23]     keyCount (4B)
 *   [24-31]     maxValue (8B)
 *   [32-35]     genCount (4B)
 *   [36-39]     formatVersion (4B)
 *   [40-47]     valueFileTxn (8B) — txn suffix of the .pv file after seal
 *   [48-63]     reserved (16B)
 *   [64-4087]   gen dir: up to 143 entries × 28B
 *   [4088-4095] sequence_end (8B) — must equal sequence_start for valid page
 * </pre>
 *
 * <h2>Dense generation (sealed) — stride-indexed</h2>
 * <pre>
 * [stride_index: (strideCount + 1) × 8B — byte offset per stride block]
 * [stride block 0]   (delta or flat mode, chosen per stride)
 * [stride block 1]
 * ...
 * </pre>
 *
 * <h3>Delta mode stride layout</h3>
 * <pre>
 *   [mode: 1B = 0x00]
 *   [reserved: 1B]
 *   [padding: 2B]
 *   [counts:  ks × 4B — value count per key]
 *   [offsets: (ks + 1) × 8B — byte-offset per key into stride data, sentinel at end]
 *   [delta-encoded data for each key]
 * </pre>
 *
 * <h3>Flat mode stride layout</h3>
 * <pre>
 *   [mode: 1B = 0x01]
 *   [bitWidth: 1B]
 *   [padding: 2B]
 *   [baseValue: 8B]
 *   [prefixCounts: (ks + 1) × 4B — cumulative value count]
 *   [packed data: totalValues × bitWidth bits, contiguous]
 * </pre>
 *
 * <h2>Sparse generation (commit-time)</h2>
 * <pre>
 * [keyIds:  activeKeyCount × 4B — sorted ascending]
 * [counts:  activeKeyCount × 4B]
 * [offsets: activeKeyCount × 8B — byte-offset per key into delta data]
 * [delta-encoded data per key]
 * </pre>
 */
public final class PostingIndexUtils {

    public static final int BLOCK_CAPACITY = 64;
    // Per-cover-column footer entry size in chain entries: one long that
    // publishes the authoritative valid byte extent of the .pc{c}.{...}.{sealTxn}
    // file as of this chain entry. Readers size their sidecar mappings from
    // this published value rather than ff.length(fd) so the upper bound is
    // tied to the same seqlock that publishes VALUE_MEM_SIZE for .pv.
    public static final int COVER_END_OFFSET_ENTRY_SIZE = Long.BYTES;
    // .pci layout: magic(4B) + count(4B) + writerIndex[count](4B each, -1 = tombstoned).
    public static final int COVER_INFO_MAGIC = 0x50434931; // "PCI1"
    public static final int DENSE_STRIDE = 256;
    // Elias-Fano encoding: if the first 4 bytes of an encoded key blob equal this sentinel,
    // the blob uses Elias-Fano format. Otherwise, it is the legacy delta-FoR format.
    // Safe because delta-FoR's leading blockCount is always a small positive integer.
    public static final int EF_FORMAT_SENTINEL = Integer.MIN_VALUE; // 0x80000000
    public static final byte ENCODING_ADAPTIVE = 0;
    public static final byte ENCODING_DELTA = 1;
    public static final byte ENCODING_EF = 2;
    @TestOnly
    public static boolean isEfRankTrailerEnabled = true;
    public static final int GEN_DIR_ENTRY_SIZE = 44;
    public static final int GEN_DIR_OFFSET_FILE_OFFSET = 0;
    public static final int GEN_DIR_OFFSET_KEY_COUNT = 16;
    public static final int GEN_DIR_OFFSET_MAX_KEY = 24;
    // Cumulative max row id covered by this gen (the entry-level MAX_VALUE
    // at the moment the writer published this gen). Lets recovery restore
    // the entry header's MAX_VALUE after trimming in-flight gens off the
    // tail without rescanning the gen's encoded row ids.
    public static final int GEN_DIR_OFFSET_MAX_VALUE = 36;
    public static final int GEN_DIR_OFFSET_MIN_KEY = 20;
    public static final int GEN_DIR_OFFSET_SIZE = 8;
    // Table _txn the gen anticipated when extendHead/appendNewEntry wrote
    // it. The writer-open recovery walk trims trailing slots with
    // txnAtSeal > committedTxn before loading head state, so a commit that
    // bumped GEN_COUNT but never had its txWriter.commit run gets evicted
    // instead of surfacing as ghost (key, rowId) pairs to readers. Must be
    // written LAST in publishToChain (after all the other slot fields,
    // under a storeFence) so a torn write cannot leave a slot with new
    // metadata but stale txnAtSeal.
    public static final int GEN_DIR_OFFSET_TXN_AT_SEAL = 28;
    public static final int KEY_FILE_RESERVED = 8192;
    public static final int LONG_OFFSETS_FLAG = 0x4000_0000;
    public static final int MAX_BLOCK_COUNT = 1_000_000; // corruption guard: 64M values at BLOCK_CAPACITY=64
    // Maximum number of generations a single chain entry can carry before
    // the writer force-seals. Soft cap: trades seal frequency (lower with
    // a larger cap, better write throughput) against entry size (gen-dir
    // grows linearly, inflating reader snapshot cost). PC_HEADER_SIZE is
    // sized off this constant (one long per gen).
    public static final int MAX_GEN_COUNT = 128;
    public static final int PACKED_BATCH_SIZE = BLOCK_CAPACITY;
    public static final long PAGE_A_OFFSET = 0;
    public static final long PAGE_B_OFFSET = 4096;
    // Vestigial v1 page-offset constants. Production code no longer reads
    // these — every value listed here either has a v2 equivalent in the
    // V2_HEADER_OFFSET_* / V2_ENTRY_OFFSET_* set or is meaningless under
    // v2's chain layout. They survive only as raw byte offsets used by a
    // handful of legacy stress / concurrency tests that probe specific
    // bytes of the .pk file to simulate corruption (the offsets happen
    // to match v2 header bytes for the seqlock fields, and bytes for
    // the v1-only fields are arbitrary "some byte in the header" probes
    // in tests that no longer assert v1 semantics).
    public static final int PAGE_OFFSET_GEN_COUNT = 32;
    public static final int PAGE_OFFSET_SEAL_TXN = 40;
    public static final int PAGE_OFFSET_SEQUENCE_END = 4088;
    public static final int PAGE_OFFSET_SEQUENCE_START = 0;
    public static final int PAGE_OFFSET_VALUE_MEM_SIZE = 8;
    public static final int PAGE_SIZE = 4096;
    public static final int PC_HEADER_SIZE = MAX_GEN_COUNT * Long.BYTES;
    public static final byte SIGNATURE = (byte) 0xfb;
    public static final double SPARSE_SBBF_DEFAULT_FPP = 0.01;
    public static final int SPARSE_SBBF_NUM_BLOCKS_FOOTER_SIZE = Integer.BYTES;
    public static final int STRIDE_IDX_BYTES = Long.BYTES;
    // Stride block mode constants - see class javadoc for when each mode wins
    public static final byte STRIDE_MODE_DELTA = 0;
    public static final byte STRIDE_MODE_FLAT = 1;
    public static final int STRIDE_MODE_PREFIX_SIZE = 4; // mode(1B) + bitWidth/reserved(1B) + padding(2B)
    public static final int STRIDE_FLAT_BASE_OFFSET = STRIDE_MODE_PREFIX_SIZE; // baseValue(8B) follows mode prefix
    public static final int STRIDE_FLAT_PREFIX_COUNTS_OFFSET = STRIDE_MODE_PREFIX_SIZE + Long.BYTES; // = 12
    // v2 chain layout — append-only chain of immutable seal entries.
    // The two header pages (A/B) at offsets 0 and 4096 are seqlock-protected
    // and contain only the chain head pointer and counters. Each entry lives
    // in the entry region starting at V2_ENTRY_REGION_BASE.
    //
    // Header page (per page, 4096 bytes):
    //   [0..7]      V2_HEADER_OFFSET_SEQUENCE_START
    //   [8..15]     V2_HEADER_OFFSET_FORMAT_VERSION  (= V2_FORMAT_VERSION)
    //   [16..23]    V2_HEADER_OFFSET_HEAD_ENTRY_OFFSET
    //                 byte offset of the most recently appended entry,
    //                 or V2_NO_HEAD if the chain is empty.
    //   [24..31]    V2_HEADER_OFFSET_ENTRY_COUNT
    //   [32..39]    V2_HEADER_OFFSET_REGION_BASE
    //                 byte offset of the oldest live entry; advances
    //                 forward as the writer GCs older entries.
    //   [40..47]    V2_HEADER_OFFSET_REGION_LIMIT
    //                 high-water byte offset past the last written entry.
    //   [48..55]    V2_HEADER_OFFSET_GEN_COUNTER
    //                 monotonic per-.pk counter. Each new entry advances it
    //                 by 1 and uses the new value as its sealTxn.
    //   [56..4087]  reserved
    //   [4088..4095] V2_HEADER_OFFSET_SEQUENCE_END
    //
    // Entry header (V2_ENTRY_HEADER_SIZE = 56 bytes; gen dir follows):
    //   [0..7]      V2_ENTRY_OFFSET_LEN
    //                 total entry size in bytes (header + gen dir).
    //   [8..15]     V2_ENTRY_OFFSET_SEAL_TXN  (>= 1, monotonic per .pk).
    //                 The entry-level "table _txn this entry takes effect at"
    //                 lives in slot[0]'s TXN_AT_SEAL field. Fast-path multi-
    //                 commit shares an entry, so visibility / recovery is
    //                 per-gen; entry-level uses slot[0] (the earliest gen)
    //                 as the picker's coarse filter.
    //   [16..23]    V2_ENTRY_OFFSET_VALUE_MEM_SIZE  (.pv.{sealTxn} bytes).
    //   [24..31]    V2_ENTRY_OFFSET_MAX_VALUE        (highest row id).
    //   [32..35]    V2_ENTRY_OFFSET_KEY_COUNT
    //   [36..39]    V2_ENTRY_OFFSET_GEN_COUNT
    //   [40..43]    V2_ENTRY_OFFSET_BLOCK_CAPACITY
    //   [44..47]    V2_ENTRY_OFFSET_COVERING_FORMAT (reserved; 0 for now).
    //   [48..55]    V2_ENTRY_OFFSET_PREV_ENTRY_OFFSET
    //                 byte offset of the previous entry, or V2_NO_HEAD if
    //                 this is the oldest entry. Lets readers walk backwards
    //                 from head without scanning the whole region.
    //   [56..]      gen dir, GEN_COUNT * GEN_DIR_ENTRY_SIZE bytes.
    //   [56 + GEN_COUNT * GEN_DIR_ENTRY_SIZE ..]
    //               cover end-offset footer, COVER_COUNT * COVER_END_OFFSET_ENTRY_SIZE
    //               bytes. The c-th long is the writer's append offset in
    //               .pc{c}.<...>.<SEAL_TXN> at the moment this entry was
    //               (re)published. COVER_COUNT is fixed for the .pk file's
    //               posting column instance and lives in the .pci sidecar
    //               header (not the chain entry), so it is constant across
    //               every entry in this .pk file. The footer is empty when
    //               COVER_COUNT == 0. The whole entry is then 8-byte aligned
    //               via PostingIndexChainEntry.entrySize.
    // COVERING_FORMAT discriminator values stored at V2_ENTRY_OFFSET_COVERING_FORMAT.
    //   0 (LEGACY) = the cover end-offset footer trails the gen-dir at
    //       entry+56 + GEN_COUNT*GEN_DIR_ENTRY_SIZE, which ALIASES gen-dir slot
    //       GEN_COUNT. Shipped in 9.4.0; read-only compat.
    //   1 (DEALIASED) = the footer sits at a FIXED offset entry+56 and the
    //       gen-dir is shifted to entry+56 + COVER_COUNT*8. Appending a gen never
    //       touches the footer, so a concurrent covered reader cannot read a
    //       clobbered footer. Non-covering entries (COVER_COUNT==0) are identical
    //       in both formats.
    public static final int COVERING_FORMAT_DEALIASED = 1;
    public static final int COVERING_FORMAT_LEGACY = 0;
    public static final int V2_ENTRY_HEADER_SIZE = 56;
    public static final int V2_ENTRY_OFFSET_BLOCK_CAPACITY = 40;
    public static final int V2_ENTRY_OFFSET_COVERING_FORMAT = 44;
    public static final int V2_ENTRY_OFFSET_GEN_COUNT = 36;
    public static final int V2_ENTRY_OFFSET_KEY_COUNT = 32;
    public static final int V2_ENTRY_OFFSET_LEN = 0;
    public static final int V2_ENTRY_OFFSET_MAX_VALUE = 24;
    public static final int V2_ENTRY_OFFSET_PREV_ENTRY_OFFSET = 48;
    public static final int V2_ENTRY_OFFSET_SEAL_TXN = 8;
    public static final int V2_ENTRY_OFFSET_VALUE_MEM_SIZE = 16;
    public static final long V2_ENTRY_REGION_BASE = 8192L;
    public static final int V2_FORMAT_VERSION = 2;
    public static final int V2_HEADER_OFFSET_ENTRY_COUNT = 24;
    public static final int V2_HEADER_OFFSET_FORMAT_VERSION = 8;
    public static final int V2_HEADER_OFFSET_GEN_COUNTER = 48;
    public static final int V2_HEADER_OFFSET_HEAD_ENTRY_OFFSET = 16;
    public static final int V2_HEADER_OFFSET_REGION_BASE = 32;
    public static final int V2_HEADER_OFFSET_REGION_LIMIT = 40;
    public static final int V2_HEADER_OFFSET_SEQUENCE_END = 4088;
    public static final int V2_HEADER_OFFSET_SEQUENCE_START = 0;
    public static final long V2_NO_HEAD = -1L;
    // Written to V2_HEADER_OFFSET_FORMAT_VERSION as soon as the .pk file
    // contains a COVERING_FORMAT_DEALIASED entry that actually carries covers.
    // Such an entry shifts its gen-dir past the fixed footer reserve, so a build
    // that predates the de-alias resolves slot 0 at entry+56 and reads the
    // footer as a gen-dir slot -- garbage txnAtSeal / file offsets with no error
    // anywhere. Rejecting the file by version turns that silent misread into a
    // loud "Unsupported Posting index version" on the older build. Once raised it
    // never goes back down for that file, because a superseded format-1 entry
    // stays reachable through the head prev pointer. Non-covering files stay at
    // V2_FORMAT_VERSION because their format-0 and format-1 .pk chain entries
    // are byte-identical.
    //
    // That byte identity applies only to the .pk chain layout. Ranked EF writers
    // append an EFR2 trailer to each selected .pv key blob: a 16-byte header plus
    // one 8-byte rank-and-integrity checkpoint for each of
    // ceil(highWordCount / 8) + 1 positions. Pre-EFR2 readers derive the EF
    // prefix extent from its 17-byte header and ignore the trailer; current
    // readers still decode old unranked EF blobs and use ranked metadata only
    // after validating the trailer shape, exact blob extent, and checkpoint
    // integrity. This establishes old/new reader read compatibility, but .pv
    // blobs are not byte-identical and this does not provide a general downgrade
    // guarantee.
    public static final int V3_FORMAT_VERSION = 3;
    // EF header: sentinel(4B) + count(4B) + L(1B) + universe(8B) = 17B.
    // Ranked writers append a trailer after the legacy-decodable prefix. Older readers derive
    // the prefix extent from this header and ignore the trailer, preserving downgrade reads.
    static final int EF_HEADER_SIZE = 17;
    private static final int EF_RANK_CHECKPOINT_ENTRY_SIZE = 2 * Integer.BYTES;
    static final int EF_RANK_CHECKPOINT_SHIFT = 3;
    private static final int EF_RANK_CHECKPOINT_WORDS = 1 << EF_RANK_CHECKPOINT_SHIFT;
    private static final int EF_RANK_TRAILER_HEADER_SIZE = 16;
    private static final int EF_RANK_TRAILER_MAGIC = 0x32465245; // "EFR2" in little-endian bytes
    private static final int EF_RANK_TRAILER_VERSION = 2;
    /**
     * Returned by {@link #sealedFileColumnNameTxn} for a name that is not a sealed posting file name.
     */
    public static final long PARSE_FAIL = Long.MIN_VALUE;
    /**
     * Tri-state sentinel returned by {@link #readSealTxnFromKeyFdTriState} to
     * mark a read-or-corruption failure. Distinct from {@link #V2_NO_HEAD},
     * which signals a well-formed file with an explicitly empty chain.
     */
    static final long READ_FAILURE = Long.MIN_VALUE;
    // Bounded retry budget for the seqlock loop in readSealTxnFromKeyFd. The
    // writer always leaves one of the two pages stable across a write, so a
    // consistent snapshot is normally found within one or two iterations.
    // Eight attempts gives ample slack under heavy seal contention before the
    // function gives up and returns -1.
    private static final int SEAL_TXN_READ_ATTEMPTS = 8;
    // scanSealedFiles() lists partition directories on the ingestion path, so it reuses one visitor per thread
    private static final FiberLocal<SealedDirScanner> tlSealedDirScanner = new FiberLocal<>(SealedDirScanner::new);

    private PostingIndexUtils() {
    }

    /**
     * Binary search for a key ID in a sorted keyIds array stored at native memory.
     *
     * @return index if found (>= 0), or -(insertionPoint + 1) if not found
     */
    public static int binarySearchKeyId(long keyIdsAddr, int activeKeyCount, int key) {
        int lo = 0, hi = activeKeyCount - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int midKey = Unsafe.getInt(keyIdsAddr + (long) mid * Integer.BYTES);
            if (midKey < key) {
                lo = mid + 1;
            } else if (midKey > key) {
                hi = mid - 1;
            } else {
                return mid;
            }
        }
        return -(lo + 1);
    }

    /**
     * Computes worst-case encoded size for a key with {@code count} values.
     * Used to pre-allocate encode buffers.
     */
    public static long computeMaxEncodedSize(int count) {
        // EF worst case: header + 8-byte-aligned low bits (L=63) + high bits + ranked trailer.
        // One checkpoint per 64 values is a conservative bound: the actual directory uses one
        // checkpoint per eight high words (normally fewer than three high words per 64 values).
        long efMax = EF_HEADER_SIZE
                + efLowBytesAligned(count, 63)
                + (long) ((count + 63) / 64) * Long.BYTES
                + EF_RANK_TRAILER_HEADER_SIZE
                + (long) (((count + 63) / 64) + 1) * EF_RANK_CHECKPOINT_ENTRY_SIZE;
        // Delta-FoR worst case (for reading old data):
        int blockCount = (count + BLOCK_CAPACITY - 1) / BLOCK_CAPACITY;
        long totalDeltas = count - blockCount;
        long packedOffsetsSize = blockCount > 1 ? (long) blockCount * Long.BYTES : 0;
        long deltaMax = 4 + (long) blockCount * 18 + packedOffsetsSize + totalDeltas * 8;
        return Math.max(efMax, deltaMax);
    }

    public static LPSZ coverDataFileName(
            Path path,
            CharSequence name,
            int includeIdx,
            long postingColumnNameTxn,
            long coveredColumnNameTxn,
            long sealTxn
    ) {
        path.concat(name).put(".pc").put(includeIdx);
        path.put('.').put(coverFileHostTxn(postingColumnNameTxn));
        if (coveredColumnNameTxn > COLUMN_NAME_TXN_NONE) {
            path.put('.').put(coveredColumnNameTxn);
        }
        path.put('.').put(sealTxn);
        return path.$();
    }

    /**
     * The posting column name txn segment of a {@code .pc} file name. The segment is always present,
     * so that the optional covered column name txn segment after it parses unambiguously, which
     * makes {@code COLUMN_NAME_TXN_NONE} and txn 0 share the token 0.
     */
    public static long coverFileHostTxn(long postingColumnNameTxn) {
        return postingColumnNameTxn == COLUMN_NAME_TXN_NONE ? 0 : postingColumnNameTxn;
    }

    public static LPSZ coverInfoFileName(Path path, CharSequence name, long postingColumnNameTxn) {
        path.concat(name).put(".pci");
        if (postingColumnNameTxn > COLUMN_NAME_TXN_NONE) {
            path.put('.').put(postingColumnNameTxn);
        }
        return path.$();
    }

    /**
     * The column top a covering index uses for a covered column: every row below it reads as NULL.
     * {@code columnTop} is the column's top in the partition as
     * {@link io.questdb.cairo.ColumnVersionReader#getColumnTop(long, int)} returns it, -1 for a column the
     * partition holds no rows of. Such a column is NULL in every row, whatever files the partition directory
     * holds under its name: a checkpoint copy taken during an in-place write can hold the file that write
     * created there, which the restored column versions know nothing of. The returned top lies above every
     * row, so the index never reads that file.
     */
    public static long coveredColumnTop(long columnTop) {
        return columnTop > -1 ? columnTop : Long.MAX_VALUE;
    }

    /**
     * Decodes all values for a key from delta-encoded data.
     * Allocates temporary arrays per call — use the overload with DecodeContext
     * on hot paths to avoid allocations.
     *
     * @param srcAddr address of the encoded data for this key
     * @param dest    destination array (must have room for totalCount values)
     */
    public static void decodeKey(long srcAddr, long[] dest) {
        int firstWord = Unsafe.getInt(srcAddr);
        if (firstWord == EF_FORMAT_SENTINEL) {
            decodeKeyEF(srcAddr, dest);
            return;
        }
        if (firstWord < 0 || firstWord > MAX_BLOCK_COUNT) {
            throw CairoException.critical(0).put("corrupt posting index: invalid blockCount [blockCount=").put(firstWord).put(']');
        }

        // Per-block metadata is read directly from the encoded blob via the
        // pre-computed offsets below; no scratch arrays needed. blockDeltas
        // stays native because BitpackUtils.unpackAllValues writes there.
        long valueCountsAddr = srcAddr + 4;
        long firstValuesAddr = valueCountsAddr + firstWord;
        long minDeltasAddr = firstValuesAddr + (long) firstWord * Long.BYTES;
        long bitWidthsAddr = minDeltasAddr + (long) firstWord * Long.BYTES;
        long packedDataAddr = bitWidthsAddr + firstWord
                + (firstWord > 1 ? (long) firstWord * Long.BYTES : 0);

        long blockDeltasAddr = Unsafe.malloc((long) BLOCK_CAPACITY * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
        try {
            int destIdx = 0;
            long pos = packedDataAddr;
            for (int b = 0; b < firstWord; b++) {
                int count = Unsafe.getByte(valueCountsAddr + b) & 0xFF;
                // A valid block holds at most BLOCK_CAPACITY values; the unpack below writes its
                // count-1 deltas into the fixed BLOCK_CAPACITY-long blockDeltasAddr scratch, so a
                // corrupt count above BLOCK_CAPACITY would overrun it (the decodeKeyToNative twin
                // guards the same invariant). Reject before any write.
                if (count > BLOCK_CAPACITY) {
                    throw CairoException.critical(0)
                            .put("corrupt posting index: block value count exceeds capacity [block=").put(b)
                            .put(", count=").put(count).put(", max=").put(BLOCK_CAPACITY).put(']');
                }
                int bitWidth = Unsafe.getByte(bitWidthsAddr + b) & 0xFF;
                int numDeltas = count - 1;
                long firstValue = Unsafe.getLong(firstValuesAddr + (long) b * Long.BYTES);

                if (numDeltas > 0) {
                    long minD = Unsafe.getLong(minDeltasAddr + (long) b * Long.BYTES);
                    if (bitWidth == 0) {
                        for (int i = 0; i < numDeltas; i++) {
                            Unsafe.putLong(blockDeltasAddr + (long) i * Long.BYTES, minD);
                        }
                    } else {
                        BitpackUtils.unpackAllValues(pos, numDeltas, bitWidth, minD, blockDeltasAddr);
                    }
                }
                pos += BitpackUtils.packedDataSize(numDeltas, bitWidth);

                long cumulative = firstValue;
                dest[destIdx++] = cumulative;
                for (int i = 0; i < numDeltas; i++) {
                    cumulative += Unsafe.getLong(blockDeltasAddr + (long) i * Long.BYTES);
                    dest[destIdx++] = cumulative;
                }
            }
        } finally {
            Unsafe.free(blockDeltasAddr, (long) BLOCK_CAPACITY * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
        }
    }

    /**
     * Returns the byte extent of the legacy-decodable Elias-Fano prefix. Ranked metadata, when
     * present, starts exactly at this offset. The caller must supply a valid EF header.
     */
    public static int efPrefixSize(long srcAddr) {
        final int count = Unsafe.getInt(srcAddr + Integer.BYTES);
        final int bitsL = Unsafe.getByte(srcAddr + 2L * Integer.BYTES) & 0xFF;
        final long universe = Unsafe.getLong(srcAddr + 2L * Integer.BYTES + Byte.BYTES);
        final long highWords = (count + (universe >>> bitsL) + 63) / 64;
        final long size = EF_HEADER_SIZE + efLowBytesAligned(count, bitsL) + highWords * Long.BYTES;
        if (size > Integer.MAX_VALUE) {
            throw CairoException.critical(0).put("EF prefix too large");
        }
        return (int) size;
    }

    /**
     * Returns the first EF ordinal whose value is at least {@code target}, or {@code -1} when
     * {@code encodedSize} describes a legacy unranked blob (including a malformed/truncated
     * trailer). Checkpoint lookup plus each high-vector seek scans at most eight words.
     */
    public static int efLowerBound(long srcAddr, int encodedSize, long target) {
        final long trailer = efRankTrailerAddress(srcAddr, encodedSize);
        if (trailer == 0) {
            return -1;
        }
        final int count = Unsafe.getInt(srcAddr + Integer.BYTES);
        final int bitsL = Unsafe.getByte(srcAddr + 2L * Integer.BYTES) & 0xFF;
        final long universe = Unsafe.getLong(srcAddr + 2L * Integer.BYTES + Byte.BYTES);
        if (target >= universe) {
            return count;
        }
        final long high = target >>> bitsL;
        final int start = efFirstOrdinalForHigh(srcAddr, trailer, bitsL, high);
        final int end = efFirstOrdinalForHigh(srcAddr, trailer, bitsL, high + 1);
        if (start < 0 || end < 0) {
            return -1;
        }
        if (start >= end || bitsL == 0) {
            return start;
        }
        final long lowMask = (1L << bitsL) - 1;
        final long targetLow = target & lowMask;
        final long lowStart = srcAddr + EF_HEADER_SIZE;
        int lo = start;
        int hi = end;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final long low = readBitsWord(lowStart, (long) mid * bitsL, bitsL) & lowMask;
            if (low < targetLow) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /**
     * Selects a ranked EF ordinal with a checkpoint seek and at most eight high-word reads.
     * Returns {@link Numbers#LONG_NULL} for legacy, malformed, truncated, or out-of-range input.
     */
    public static long efSelectRanked(long srcAddr, int encodedSize, int ordinal) {
        final long trailer = efRankTrailerAddress(srcAddr, encodedSize);
        if (trailer == 0) {
            return Numbers.LONG_NULL;
        }
        final int count = Unsafe.getInt(srcAddr + Integer.BYTES);
        if (ordinal < 0 || ordinal >= count) {
            return Numbers.LONG_NULL;
        }
        final int bitsL = Unsafe.getByte(srcAddr + 2L * Integer.BYTES) & 0xFF;
        final int highWordCount = Unsafe.getInt(trailer + 8);
        final int checkpointCount = Unsafe.getInt(trailer + 12);
        final long checkpoints = trailer + EF_RANK_TRAILER_HEADER_SIZE;
        int lo = 0;
        int hi = checkpointCount;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final int midRank = efValidatedCheckpointRank(srcAddr, trailer, bitsL, mid);
            if (midRank < 0) {
                return Numbers.LONG_NULL;
            }
            if (midRank <= ordinal) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int checkpoint = lo - 1;
        if (checkpoint < 0 || checkpoint >= checkpointCount - 1) {
            return Numbers.LONG_NULL;
        }
        int rank = efValidatedCheckpointRank(srcAddr, trailer, bitsL, checkpoint);
        if (rank < 0) {
            return Numbers.LONG_NULL;
        }
        final long highStart = srcAddr + EF_HEADER_SIZE + efLowBytesAligned(count, bitsL);
        final int wordHi = Math.min(highWordCount, (checkpoint + 1) << EF_RANK_CHECKPOINT_SHIFT);
        for (int wordIndex = checkpoint << EF_RANK_CHECKPOINT_SHIFT; wordIndex < wordHi; wordIndex++) {
            long word = Unsafe.getLong(highStart + (long) wordIndex * Long.BYTES);
            final int wordRank = Long.bitCount(word);
            if (rank + wordRank <= ordinal) {
                rank += wordRank;
                continue;
            }
            int within = ordinal - rank;
            while (within-- > 0) {
                word &= word - 1;
            }
            final int bit = Long.numberOfTrailingZeros(word);
            final long high = (long) wordIndex * 64 + bit - ordinal;
            final long low = readBitsWord(srcAddr + EF_HEADER_SIZE, (long) ordinal * bitsL, bitsL)
                    & ((1L << bitsL) - 1);
            return (high << bitsL) | low;
        }
        return Numbers.LONG_NULL;
    }

    /**
     * Returns the number of one bits before {@code highWordIndex} from a ranked trailer, or
     * {@code -1} for legacy/unusable metadata. Used by reverse iteration without a lazy rank scan.
     */
    public static int efRankBeforeHighWord(long srcAddr, int encodedSize, int highWordIndex) {
        final long trailer = efRankTrailerAddress(srcAddr, encodedSize);
        if (trailer == 0) {
            return -1;
        }
        final int highWordCount = Unsafe.getInt(trailer + 8);
        if (highWordIndex < 0 || highWordIndex >= highWordCount) {
            return -1;
        }
        final int checkpoint = highWordIndex >>> EF_RANK_CHECKPOINT_SHIFT;
        final int count = Unsafe.getInt(srcAddr + Integer.BYTES);
        final int bitsL = Unsafe.getByte(srcAddr + 2L * Integer.BYTES) & 0xFF;
        int rank = efValidatedCheckpointRank(srcAddr, trailer, bitsL, checkpoint);
        if (rank < 0) {
            return -1;
        }
        final long highStart = srcAddr + EF_HEADER_SIZE + efLowBytesAligned(count, bitsL);
        for (int w = checkpoint << EF_RANK_CHECKPOINT_SHIFT; w < highWordIndex; w++) {
            rank += Long.bitCount(Unsafe.getLong(highStart + (long) w * Long.BYTES));
        }
        return rank;
    }

    public static boolean hasEfRankTrailer(long srcAddr, int encodedSize) {
        return efRankTrailerAddress(srcAddr, encodedSize) != 0;
    }

    /**
     * Decodes an Elias-Fano encoded key into a Java array.
     */
    public static void decodeKeyEF(long srcAddr, long[] dest) {
        long pos = srcAddr + 4; // skip sentinel
        int n = Unsafe.getInt(pos);
        pos += 4;
        int L = Unsafe.getByte(pos) & 0xFF;
        pos += 1;
        long u = Unsafe.getLong(pos);
        pos += 8;

        long lowMask = (L < 64) ? (1L << L) - 1 : -1L;
        long lowStart = pos;
        int lowBytes = efLowBytesAligned(n, L);
        long highStart = pos + lowBytes;
        long numHighWordsL = (n + (u >>> L) + 63) / 64;
        if (numHighWordsL > Integer.MAX_VALUE) {
            throw CairoException.critical(0).put("EF index too large");
        }
        int numHighWords = (int) numHighWordsL;

        int outputIdx = 0;
        for (int w = 0; w < numHighWords && outputIdx < n; w++) {
            long word = Unsafe.getLong(highStart + (long) w * 8);
            if (word == 0) continue;
            long base = (long) w * 64 - outputIdx;
            while (word != 0 && outputIdx < n) {
                int trail = Long.numberOfTrailingZeros(word);
                long low = readBitsWord(lowStart, (long) outputIdx * L, L) & lowMask;
                dest[outputIdx++] = ((base + trail) << L) | low;
                base--;
                word &= word - 1;
            }
        }
    }

    /**
     * Decodes an Elias-Fano encoded key directly to native memory.
     * Two-pass: (1) SIMD bulk-unpack low bits, (2) scan high bits and merge.
     */
    public static void decodeKeyEFToNative(long srcAddr, long destAddr) {
        decodeKeyEFToNative(srcAddr, destAddr, Integer.MAX_VALUE);
    }

    /**
     * Bounded variant: {@code maxValues} caps the values written to
     * {@code destAddr}. The encoded count is read from the block itself, so a
     * corrupt block could otherwise overflow a buffer the caller sized to the
     * gen-dir count; validate it before any write.
     */
    public static void decodeKeyEFToNative(long srcAddr, long destAddr, int maxValues) {
        long pos = srcAddr + 4; // skip sentinel
        int n = Unsafe.getInt(pos);
        if (n < 0 || n > maxValues) {
            throw CairoException.critical(0)
                    .put("corrupt posting index: EF value count out of range [count=").put(n)
                    .put(", capacity=").put(maxValues).put(']');
        }
        pos += 4;
        int L = Unsafe.getByte(pos) & 0xFF;
        pos += 1;
        long u = Unsafe.getLong(pos);
        pos += 8;

        long lowStart = pos;
        int lowBytes = efLowBytesAligned(n, L);
        long highStart = pos + lowBytes;
        long numHighWordsL = (n + (u >>> L) + 63) / 64;
        if (numHighWordsL > Integer.MAX_VALUE) {
            throw CairoException.critical(0).put("EF index too large");
        }
        int numHighWords = (int) numHighWordsL;

        // Pass 1: SIMD bulk-unpack all low bits into destAddr
        if (L > 0) {
            BitpackUtils.unpackAllValues(lowStart, n, L, 0, destAddr);
        } else {
            Unsafe.setMemory(destAddr, (long) n * Long.BYTES, (byte) 0);
        }

        // Pass 2: scan high bits, merge into destAddr via read-modify-write
        int outputIdx = 0;
        for (int w = 0; w < numHighWords && outputIdx < n; w++) {
            long word = Unsafe.getLong(highStart + (long) w * 8);
            if (word == 0) continue;
            long base = (long) w * 64 - outputIdx;
            while (word != 0 && outputIdx < n) {
                int trail = Long.numberOfTrailingZeros(word);
                long addr = destAddr + (long) outputIdx * 8;
                Unsafe.putLong(addr, Unsafe.getLong(addr) | ((base + trail) << L));
                outputIdx++;
                base--;
                word &= word - 1;
            }
        }
    }

    /**
     * Decodes all values for a key from delta-encoded data directly into native
     * memory, using pre-allocated workspace arrays from the provided context.
     * <p>
     * {@code maxValues} caps the number of longs written to {@code destAddr}.
     * Each block carries its own value count, so a corrupt or mismatched gen
     * whose block-internal counts exceed the gen-dir count the caller sized its
     * buffer to would otherwise overflow {@code destAddr}. This sums the
     * block-internal counts and throws before any value is written when the
     * total exceeds {@code maxValues}.
     *
     * @param srcAddr   address of the encoded data for this key
     * @param destAddr  native memory destination address (must have room for maxValues longs)
     * @param ctx       reusable decode context (call ensureCapacity first)
     * @param maxValues cap on the number of longs written to destAddr
     */
    public static void decodeKeyToNative(long srcAddr, long destAddr, DecodeContext ctx, int maxValues) {
        int firstWord = Unsafe.getInt(srcAddr);
        if (firstWord == EF_FORMAT_SENTINEL) {
            decodeKeyEFToNative(srcAddr, destAddr, maxValues);
            return;
        }
        if (firstWord < 0 || firstWord > MAX_BLOCK_COUNT) {
            throw CairoException.critical(0).put("corrupt posting index: invalid blockCount [blockCount=").put(firstWord).put(']');
        }
        long pos = srcAddr + 4;

        ctx.ensureCapacity(firstWord);
        long valueCountsAddr = ctx.valueCountsAddr;
        long firstValuesAddr = ctx.firstValuesAddr;
        long minDeltasAddr = ctx.minDeltasAddr;
        long bitWidthsAddr = ctx.bitWidthsAddr;
        long blockDeltasAddr = ctx.blockDeltasAddr;

        long blockInternalTotal = 0;
        for (int b = 0; b < firstWord; b++) {
            int c = Unsafe.getByte(pos + b) & 0xFF;
            // A valid block always holds at least its first value, so the encoder never emits a
            // zero-count block. The decode loop below writes that first value unconditionally
            // (firstValues[b]) regardless of count, so a crafted/corrupt block of zero-count
            // entries would write one long per block while contributing 0 to blockInternalTotal,
            // defeating the bound and overrunning a destination sized to blockInternalTotal. Reject
            // it here so the checked total equals the number of longs actually written.
            if (c == 0) {
                throw CairoException.critical(0)
                        .put("corrupt posting index: zero-count block [block=").put(b).put(']');
            }
            // The encoder splits a key into blocks of at most BLOCK_CAPACITY values, and the decode
            // loop below unpacks each block's count-1 deltas into blockDeltasAddr -- a fixed
            // BLOCK_CAPACITY-long scratch buffer that DecodeContext never grows (a valid block can
            // never need more). The blockInternalTotal <= maxValues check below bounds destAddr but
            // NOT that scratch, so a corrupt count above BLOCK_CAPACITY would overrun blockDeltasAddr
            // (the bitWidth==0 arm writes count-1 longs unconditionally). Reject it here too.
            if (c > BLOCK_CAPACITY) {
                throw CairoException.critical(0)
                        .put("corrupt posting index: block value count exceeds capacity [block=").put(b)
                        .put(", count=").put(c).put(", max=").put(BLOCK_CAPACITY).put(']');
            }
            Unsafe.putInt(valueCountsAddr + (long) b * Integer.BYTES, c);
            blockInternalTotal += c;
        }
        if (blockInternalTotal > maxValues) {
            throw CairoException.critical(0)
                    .put("corrupt posting index: decoded value count exceeds buffer [decoded=").put(blockInternalTotal)
                    .put(", capacity=").put(maxValues).put(']');
        }
        pos += firstWord;

        for (int b = 0; b < firstWord; b++) {
            Unsafe.putLong(firstValuesAddr + (long) b * Long.BYTES,
                    Unsafe.getLong(pos + (long) b * Long.BYTES));
        }
        pos += (long) firstWord * Long.BYTES;

        for (int b = 0; b < firstWord; b++) {
            Unsafe.putLong(minDeltasAddr + (long) b * Long.BYTES,
                    Unsafe.getLong(pos + (long) b * Long.BYTES));
        }
        pos += (long) firstWord * Long.BYTES;

        for (int b = 0; b < firstWord; b++) {
            Unsafe.putInt(bitWidthsAddr + (long) b * Integer.BYTES, Unsafe.getByte(pos + b) & 0xFF);
        }
        pos += firstWord;

        // Skip packedOffsets (only present for multi-block keys)
        if (firstWord > 1) {
            pos += (long) firstWord * Long.BYTES;
        }

        int destIdx = 0;
        for (int b = 0; b < firstWord; b++) {
            int count = Unsafe.getInt(valueCountsAddr + (long) b * Integer.BYTES);
            int bitWidth = Unsafe.getInt(bitWidthsAddr + (long) b * Integer.BYTES);
            int numDeltas = count - 1;

            if (numDeltas > 0) {
                long minD = Unsafe.getLong(minDeltasAddr + (long) b * Long.BYTES);
                if (bitWidth == 0) {
                    for (int i = 0; i < numDeltas; i++) {
                        Unsafe.putLong(blockDeltasAddr + (long) i * Long.BYTES, minD);
                    }
                } else {
                    BitpackUtils.unpackAllValues(pos, numDeltas, bitWidth, minD, blockDeltasAddr);
                }
            }
            pos += BitpackUtils.packedDataSize(numDeltas, bitWidth);

            long cumulative = Unsafe.getLong(firstValuesAddr + (long) b * Long.BYTES);
            Unsafe.putLong(destAddr + (long) destIdx * Long.BYTES, cumulative);
            destIdx++;
            for (int i = 0; i < numDeltas; i++) {
                cumulative += Unsafe.getLong(blockDeltasAddr + (long) i * Long.BYTES);
                Unsafe.putLong(destAddr + (long) destIdx * Long.BYTES, cumulative);
                destIdx++;
            }
        }
    }

    /**
     * Encodes sorted values for a single key using delta + FoR64 bitpacking.
     * Uses pre-allocated workspace arrays from the provided context.
     *
     * @param values   array of sorted values
     * @param count    number of values
     * @param destAddr destination memory address
     * @param ctx      reusable encode context (call ensureCapacity first)
     * @return number of bytes written
     */
    public static int encodeKey(long[] values, int count, long destAddr, EncodeContext ctx) {
        return encodeKey(values, count, destAddr, ctx, true);
    }

    public static int encodeKey(long[] values, int count, long destAddr, EncodeContext ctx, boolean useEliasFano) {
        if (count == 0) {
            Unsafe.putInt(destAddr, 0);
            return 4;
        }
        if (useEliasFano) {
            // Copy values to deltasAddr for the EF trial encode, then use the
            // Java array for delta-FoR (encodeKeyDeltaFoR reads from the array,
            // not deltasAddr, avoiding aliasing issues).
            long srcAddr = ctx.deltasAddr;
            for (int i = 0; i < count; i++) {
                Unsafe.putLong(srcAddr + (long) i * Long.BYTES, values[i]);
            }
            int efSize = encodeKeyEF(srcAddr, count, ctx.efTrialAddr, ctx);
            int deltaSize = encodeKeyDeltaFoR(values, count, destAddr, ctx);
            if (efSize < deltaSize) {
                Unsafe.copyMemory(ctx.efTrialAddr, destAddr, efSize);
                return efSize;
            }
            return deltaSize;
        }
        return encodeKeyDeltaFoR(values, count, destAddr, ctx);
    }

    /**
     * Legacy: encodes sorted values using delta + FoR64 bitpacking.
     * Retained for reading old-format data; new writes use Elias-Fano.
     */
    public static int encodeKeyDeltaFoR(long[] values, int count, long destAddr, EncodeContext ctx) {
        if (count == 0) {
            Unsafe.putInt(destAddr, 0);
            return 4;
        }

        int blockCount = (count + BLOCK_CAPACITY - 1) / BLOCK_CAPACITY;
        long deltasAddr = ctx.deltasAddr;
        long valueCountsAddr = ctx.blockValueCountsAddr;
        long blockFirstValuesAddr = ctx.blockFirstValuesAddr;
        long blockMinDeltasAddr = ctx.blockMinDeltasAddr;
        long bitWidthsAddr = ctx.blockBitWidthsAddr;
        long residualsAddr = ctx.residualsAddr;

        // Compute deltas
        Unsafe.putLong(deltasAddr, values[0]);
        for (int i = 1; i < count; i++) {
            Unsafe.putLong(deltasAddr + (long) i * Long.BYTES, values[i] - values[i - 1]);
        }

        // Per-block metadata
        for (int b = 0; b < blockCount; b++) {
            int blockStart = b * BLOCK_CAPACITY;
            int blockEnd = Math.min(blockStart + BLOCK_CAPACITY, count);
            int blockSize = blockEnd - blockStart;

            Unsafe.putInt(valueCountsAddr + (long) b * Integer.BYTES, blockSize);
            Unsafe.putLong(blockFirstValuesAddr + (long) b * Long.BYTES, values[blockStart]);

            // Compute min/max delta for deltas[blockStart+1..blockEnd-1] only.
            // delta[blockStart] is redundant — firstValues[b] already stores the absolute value.
            int numDeltas = blockSize - 1;
            long minD, maxD;
            if (numDeltas == 0) {
                minD = 0;
                maxD = 0;
            } else {
                minD = Unsafe.getLong(deltasAddr + (long) (blockStart + 1) * Long.BYTES);
                maxD = minD;
                for (int i = blockStart + 2; i < blockEnd; i++) {
                    long d = Unsafe.getLong(deltasAddr + (long) i * Long.BYTES);
                    if (d < minD) minD = d;
                    if (d > maxD) maxD = d;
                }
            }

            Unsafe.putLong(blockMinDeltasAddr + (long) b * Long.BYTES, minD);
            long range = maxD - minD;
            Unsafe.putInt(bitWidthsAddr + (long) b * Integer.BYTES, range == 0 ? 0 : BitpackUtils.bitsNeeded(range));
        }

        // Write encoded data
        long pos = destAddr;

        // blockCount (4B)
        Unsafe.putInt(pos, blockCount);
        pos += 4;

        // valueCounts[] (blockCount × 1B)
        for (int b = 0; b < blockCount; b++) {
            Unsafe.putByte(pos + b, (byte) Unsafe.getInt(valueCountsAddr + (long) b * Integer.BYTES));
        }
        pos += blockCount;

        // firstValues[] (blockCount × 8B)
        for (int b = 0; b < blockCount; b++) {
            Unsafe.putLong(pos + (long) b * Long.BYTES,
                    Unsafe.getLong(blockFirstValuesAddr + (long) b * Long.BYTES));
        }
        pos += (long) blockCount * Long.BYTES;

        // minDeltas[] (blockCount × 8B)
        for (int b = 0; b < blockCount; b++) {
            Unsafe.putLong(pos + (long) b * Long.BYTES,
                    Unsafe.getLong(blockMinDeltasAddr + (long) b * Long.BYTES));
        }
        pos += (long) blockCount * Long.BYTES;

        // bitWidths[] (blockCount × 1B)
        for (int b = 0; b < blockCount; b++) {
            Unsafe.putByte(pos + b, (byte) Unsafe.getInt(bitWidthsAddr + (long) b * Integer.BYTES));
        }
        pos += blockCount;

        // packedOffsets[] (only for multi-block keys)
        long packedOffsetsAddr = 0;
        if (blockCount > 1) {
            packedOffsetsAddr = pos;
            pos += (long) blockCount * Long.BYTES;
        }

        // Packed blocks — only pack the numDeltas=blockSize-1 inter-value deltas
        long packedDataStart = pos;
        for (int b = 0; b < blockCount; b++) {
            if (packedOffsetsAddr != 0) {
                Unsafe.putLong(packedOffsetsAddr + (long) b * Long.BYTES, pos - packedDataStart);
            }

            int blockStart = b * BLOCK_CAPACITY;
            int blockEnd = Math.min(blockStart + BLOCK_CAPACITY, count);
            int blockSize = blockEnd - blockStart;
            int numDeltas = blockSize - 1;
            int bitWidth = Unsafe.getInt(bitWidthsAddr + (long) b * Integer.BYTES);

            if (bitWidth > 0 && numDeltas > 0) {
                long minD = Unsafe.getLong(blockMinDeltasAddr + (long) b * Long.BYTES);
                if (ctx.nativeResidualsAddr != 0) {
                    long nrAddr = ctx.nativeResidualsAddr;
                    for (int i = 0; i < numDeltas; i++) {
                        Unsafe.putLong(nrAddr + (long) i * Long.BYTES,
                                Unsafe.getLong(deltasAddr + (long) (blockStart + 1 + i) * Long.BYTES) - minD);
                    }
                    PostingIndexNative.packValuesNative(nrAddr, numDeltas, 0, bitWidth, pos);
                } else {
                    for (int i = 0; i < numDeltas; i++) {
                        Unsafe.putLong(residualsAddr + (long) i * Long.BYTES,
                                Unsafe.getLong(deltasAddr + (long) (blockStart + 1 + i) * Long.BYTES) - minD);
                    }
                    PostingIndexNative.packValuesNativeFallback(residualsAddr, numDeltas, 0, bitWidth, pos);
                }
            }
            pos += BitpackUtils.packedDataSize(numDeltas, bitWidth);
        }

        return (int) (pos - destAddr);
    }

    /**
     * Encodes sorted long values using Elias-Fano encoding directly from native memory.
     * Format: [sentinel:4B][count:4B][L:1B][universe:8B][lowBits][highBits]
     */
    public static int encodeKeyEF(long srcAddr, int count, long destAddr, EncodeContext ctx) {
        if (count == 0) {
            Unsafe.putInt(destAddr, 0);
            return 4;
        }
        long lastValue = Unsafe.getLong(srcAddr + (long) (count - 1) * Long.BYTES);
        long u = lastValue + 1;
        int L = Math.max(0, 63 - Long.numberOfLeadingZeros(u / count));
        long lowMask = (1L << L) - 1;

        long pos = destAddr;
        Unsafe.putInt(pos, EF_FORMAT_SENTINEL);
        pos += 4;
        Unsafe.putInt(pos, count);
        pos += 4;
        Unsafe.putByte(pos, (byte) L);
        pos += 1;
        Unsafe.putLong(pos, u);
        pos += 8;

        long lowStart = pos;
        int lowBytes = efLowBytesAligned(count, L);
        Unsafe.setMemory(lowStart, lowBytes, (byte) 0);
        if (L > 0) {
            long scratch = ctx.efLowMaskedAddr;
            for (int i = 0; i < count; i++) {
                long val = Unsafe.getLong(srcAddr + (long) i * Long.BYTES);
                Unsafe.putLong(scratch + (long) i * Long.BYTES, val & lowMask);
            }
            PostingIndexNative.packValuesNative(scratch, count, 0, L, lowStart);
        }
        pos += lowBytes;

        long highStart = pos;
        long totalHighBits = count + (u >>> L);
        long numHighWordsL = (totalHighBits + 63) / 64;
        if (numHighWordsL > Integer.MAX_VALUE) {
            throw CairoException.critical(0).put("EF index too large");
        }
        int numHighWords = (int) numHighWordsL;
        int highBytes = numHighWords * 8;
        Unsafe.setMemory(highStart, highBytes, (byte) 0);
        // Batch set-bits per word: bitPos is monotonically increasing, so we
        // OR all set bits that share a word into an accumulator and write
        // it once on the word-boundary crossing. The setMemory zero-fill
        // above lets us write straight without a read-modify-write.
        long bitPos = 0;
        long prevHigh = 0;
        long currentWordIdx = -1;
        long accumulator = 0;
        for (int i = 0; i < count; i++) {
            long val = Unsafe.getLong(srcAddr + (long) i * Long.BYTES);
            long high = val >>> L;
            bitPos += (high - prevHigh);
            long wordIdx = bitPos >>> 6;
            if (wordIdx != currentWordIdx) {
                if (currentWordIdx >= 0) {
                    Unsafe.putLong(highStart + (currentWordIdx << 3), accumulator);
                }
                currentWordIdx = wordIdx;
                accumulator = 0;
            }
            accumulator |= 1L << (bitPos & 63);
            bitPos++;
            prevHigh = high;
        }
        if (currentWordIdx >= 0) {
            Unsafe.putLong(highStart + (currentWordIdx << 3), accumulator);
        }
        pos += highBytes;
        if (!isEfRankTrailerEnabled) {
            return (int) (pos - destAddr);
        }

        // Append cumulative one-bit ranks at a fixed high-word stride. The sentinel and every
        // byte through the high vector remain byte-identical to legacy EF, so old readers stop
        // at the same derived prefix extent and safely ignore this independently validated trailer.
        final int checkpointCount = ((numHighWords + EF_RANK_CHECKPOINT_WORDS - 1) >>> EF_RANK_CHECKPOINT_SHIFT) + 1;
        Unsafe.putInt(pos, EF_RANK_TRAILER_MAGIC);
        Unsafe.putByte(pos + 4, (byte) EF_RANK_TRAILER_VERSION);
        Unsafe.putByte(pos + 5, (byte) EF_RANK_CHECKPOINT_SHIFT);
        Unsafe.putShort(pos + 6, (short) 0);
        Unsafe.putInt(pos + 8, numHighWords);
        Unsafe.putInt(pos + 12, checkpointCount);
        final long checkpoints = pos + EF_RANK_TRAILER_HEADER_SIZE;
        int rank = 0;
        int word = 0;
        for (int checkpoint = 0; checkpoint < checkpointCount; checkpoint++) {
            final int wordLimit = Math.min(numHighWords, checkpoint << EF_RANK_CHECKPOINT_SHIFT);
            while (word < wordLimit) {
                rank += Long.bitCount(Unsafe.getLong(highStart + (long) word++ * Long.BYTES));
            }
            final long checkpointAddress = checkpoints + (long) checkpoint * EF_RANK_CHECKPOINT_ENTRY_SIZE;
            Unsafe.putInt(checkpointAddress, rank);
            Unsafe.putInt(checkpointAddress + Integer.BYTES,
                    efCheckpointIntegrity(highStart, numHighWords, checkpoint, rank));
        }
        pos = checkpoints + (long) checkpointCount * EF_RANK_CHECKPOINT_ENTRY_SIZE;

        return (int) (pos - destAddr);
    }

    public static int encodeKeyNative(long srcAddr, int count, long destAddr, EncodeContext ctx, byte encoding) {
        if (count == 0) {
            Unsafe.putInt(destAddr, 0);
            return 4;
        }
        return switch (encoding) {
            case ENCODING_EF -> encodeKeyEF(srcAddr, count, destAddr, ctx);
            case ENCODING_DELTA -> encodeKeyNativeDeltaFoR(srcAddr, count, destAddr, ctx);
            default -> encodeKeyNativeAdaptive(srcAddr, count, destAddr, ctx);
        };
    }

    /**
     * Legacy: encodes sorted values using delta + FoR64 bitpacking from native memory.
     */
    public static int encodeKeyNativeDeltaFoR(long srcAddr, int count, long destAddr, EncodeContext ctx) {
        if (count == 0) {
            Unsafe.putInt(destAddr, 0);
            return 4;
        }
        assert count <= ctx.deltaCapacity : "encodeKeyNativeDeltaFoR: count=" + count + " exceeds ctx.deltaCapacity=" + ctx.deltaCapacity;

        // Fast path: single block (count <= BLOCK_CAPACITY) — avoid per-block loops
        if (count <= BLOCK_CAPACITY) {
            return encodeKeyNativeSingleBlock(srcAddr, count, destAddr, ctx);
        }

        int blockCount = (count + BLOCK_CAPACITY - 1) / BLOCK_CAPACITY;
        long deltasAddr = ctx.deltasAddr;
        long valueCountsAddr = ctx.blockValueCountsAddr;
        long blockFirstValuesAddr = ctx.blockFirstValuesAddr;
        long blockMinDeltasAddr = ctx.blockMinDeltasAddr;
        long bitWidthsAddr = ctx.blockBitWidthsAddr;
        long residualsAddr = ctx.residualsAddr;

        // Compute deltas — reading directly from native memory
        long prev = Unsafe.getLong(srcAddr);
        Unsafe.putLong(deltasAddr, prev);
        for (int i = 1; i < count; i++) {
            long val = Unsafe.getLong(srcAddr + (long) i * Long.BYTES);
            Unsafe.putLong(deltasAddr + (long) i * Long.BYTES, val - prev);
            prev = val;
        }

        // Per-block metadata
        for (int b = 0; b < blockCount; b++) {
            int blockStart = b * BLOCK_CAPACITY;
            int blockEnd = Math.min(blockStart + BLOCK_CAPACITY, count);
            int blockSize = blockEnd - blockStart;

            Unsafe.putInt(valueCountsAddr + (long) b * Integer.BYTES, blockSize);
            Unsafe.putLong(blockFirstValuesAddr + (long) b * Long.BYTES,
                    Unsafe.getLong(srcAddr + (long) blockStart * Long.BYTES));

            int numDeltas = blockSize - 1;
            long minD, maxD;
            if (numDeltas == 0) {
                minD = 0;
                maxD = 0;
            } else {
                minD = Unsafe.getLong(deltasAddr + (long) (blockStart + 1) * Long.BYTES);
                maxD = minD;
                for (int i = blockStart + 2; i < blockEnd; i++) {
                    long d = Unsafe.getLong(deltasAddr + (long) i * Long.BYTES);
                    if (d < minD) minD = d;
                    if (d > maxD) maxD = d;
                }
            }

            Unsafe.putLong(blockMinDeltasAddr + (long) b * Long.BYTES, minD);
            long range = maxD - minD;
            Unsafe.putInt(bitWidthsAddr + (long) b * Integer.BYTES, range == 0 ? 0 : BitpackUtils.bitsNeeded(range));
        }

        // Write encoded data
        long pos = destAddr;

        Unsafe.putInt(pos, blockCount);
        pos += 4;

        for (int b = 0; b < blockCount; b++) {
            Unsafe.putByte(pos + b, (byte) Unsafe.getInt(valueCountsAddr + (long) b * Integer.BYTES));
        }
        pos += blockCount;

        for (int b = 0; b < blockCount; b++) {
            Unsafe.putLong(pos + (long) b * Long.BYTES,
                    Unsafe.getLong(blockFirstValuesAddr + (long) b * Long.BYTES));
        }
        pos += (long) blockCount * Long.BYTES;

        for (int b = 0; b < blockCount; b++) {
            Unsafe.putLong(pos + (long) b * Long.BYTES,
                    Unsafe.getLong(blockMinDeltasAddr + (long) b * Long.BYTES));
        }
        pos += (long) blockCount * Long.BYTES;

        for (int b = 0; b < blockCount; b++) {
            Unsafe.putByte(pos + b, (byte) Unsafe.getInt(bitWidthsAddr + (long) b * Integer.BYTES));
        }
        pos += blockCount;

        // Packed data offsets: byte offset from packed data start to each block's packed data.
        // Enables O(1) random access to any block without forward scanning.
        long packedOffsetsAddr = pos;
        pos += (long) blockCount * Long.BYTES;

        long packedDataStart = pos;
        for (int b = 0; b < blockCount; b++) {
            Unsafe.putLong(packedOffsetsAddr + (long) b * Long.BYTES, pos - packedDataStart);

            int blockStart = b * BLOCK_CAPACITY;
            int blockEnd = Math.min(blockStart + BLOCK_CAPACITY, count);
            int blockSize = blockEnd - blockStart;
            int numDeltas = blockSize - 1;
            int bitWidth = Unsafe.getInt(bitWidthsAddr + (long) b * Integer.BYTES);

            if (bitWidth > 0 && numDeltas > 0) {
                long minD = Unsafe.getLong(blockMinDeltasAddr + (long) b * Long.BYTES);
                if (ctx.nativeResidualsAddr != 0) {
                    long nrAddr = ctx.nativeResidualsAddr;
                    for (int i = 0; i < numDeltas; i++) {
                        Unsafe.putLong(nrAddr + (long) i * Long.BYTES,
                                Unsafe.getLong(deltasAddr + (long) (blockStart + 1 + i) * Long.BYTES) - minD);
                    }
                    PostingIndexNative.packValuesNative(nrAddr, numDeltas, 0, bitWidth, pos);
                } else {
                    for (int i = 0; i < numDeltas; i++) {
                        Unsafe.putLong(residualsAddr + (long) i * Long.BYTES,
                                Unsafe.getLong(deltasAddr + (long) (blockStart + 1 + i) * Long.BYTES) - minD);
                    }
                    PostingIndexNative.packValuesNativeFallback(residualsAddr, numDeltas, 0, bitWidth, pos);
                }
            }
            pos += BitpackUtils.packedDataSize(numDeltas, bitWidth);
        }

        return (int) (pos - destAddr);
    }

    /**
     * Size of the per-generation sparse header: keyIds + counts + offsets for active keys only.
     * keyIds and counts stay at 4B per entry; offsets are 8B so per-key data offsets into
     * the sparse gen's delta region can address >2 GB without int truncation.
     */
    public static int genHeaderSizeSparse(int activeKeyCount) {
        return activeKeyCount * (Integer.BYTES + Integer.BYTES + Long.BYTES);
    }

    /**
     * Returns true when the file at {@code keyFilePath} exists and at least
     * one of its two seqlock header pages is in the published, stable state
     * that {@code PostingIndexWriter.initKeyMemory} leaves behind on a
     * successful init. Returns false for missing files, files shorter than
     * {@link #KEY_FILE_RESERVED} (truncated mid-init), and files whose
     * Page A and Page B both have zeroed/torn seqlocks (the shape we observe
     * when an earlier writer mapped the file but never wrote a complete
     * header before failing).
     * <p>
     * Used by {@code TableWriter.createIndexFiles} to decide whether to
     * preserve an existing .pk (so its chain history survives a writer
     * reopen) or wipe it as garbage from a previous failed init. Does not
     * validate entry-region pointers, which can legitimately be empty on a
     * freshly initialised chain.
     */
    public static boolean hasInitialisedKeyFileHeader(FilesFacade ff, LPSZ keyFilePath) {
        if (!ff.exists(keyFilePath) || ff.length(keyFilePath) < KEY_FILE_RESERVED) {
            return false;
        }
        long fd = ff.openRO(keyFilePath);
        if (fd < 0) {
            return false;
        }
        try {
            long seqStartA = ff.readNonNegativeLong(fd, PAGE_A_OFFSET + V2_HEADER_OFFSET_SEQUENCE_START);
            long seqEndA = ff.readNonNegativeLong(fd, PAGE_A_OFFSET + V2_HEADER_OFFSET_SEQUENCE_END);
            long seqStartB = ff.readNonNegativeLong(fd, PAGE_B_OFFSET + V2_HEADER_OFFSET_SEQUENCE_START);
            long seqEndB = ff.readNonNegativeLong(fd, PAGE_B_OFFSET + V2_HEADER_OFFSET_SEQUENCE_END);
            boolean aStable = seqStartA != 0L && seqStartA == seqEndA && (seqStartA & 1L) == 0L;
            boolean bStable = seqStartB != 0L && seqStartB == seqEndB && (seqStartB & 1L) == 0L;
            return aStable || bStable;
        } finally {
            ff.close(fd);
        }
    }

    /**
     * The .pk chain-header FORMAT_VERSION values this build can read. Every
     * version gate goes through here so a new version reaches the pread reader,
     * the mapped reader and the writer together. {@link #V2_FORMAT_VERSION} is
     * the 9.4.0 layout; {@link #V3_FORMAT_VERSION} additionally allows
     * {@link #COVERING_FORMAT_DEALIASED} entries, which a 9.4.x build would
     * misread.
     */
    public static boolean isSupportedFormatVersion(long formatVersion) {
        return formatVersion == V2_FORMAT_VERSION || formatVersion == V3_FORMAT_VERSION;
    }

    /**
     * Builds the full path to the key file (.pk).
     * <p>
     * Filename format: <code>&lt;name&gt;.pk.&lt;postingColumnNameTxn&gt;</code>.
     * The .pk file is per-column-instance and never seal-versioned; it stores the
     * current {@code sealTxn} as a metadata field so readers can locate the live
     * .pv and .pc&lt;N&gt; files.
     */
    /**
     * Stamps every generation-directory entry's {@code txnAtSeal} in the staging partition's
     * {@code .pk} chain to {@code targetTxnAtSeal} when it exceeds {@code targetTxnAtSeal},
     * ensuring readers on the destination table observe the attached posting index at its commit txn.
     */
    public static void rebaseTxnAtSeal(
            FilesFacade ff,
            Path partitionDir,
            int dirPlen,
            CharSequence columnName,
            long columnNameTxn,
            long targetTxnAtSeal,
            boolean isSync
    ) {
        partitionDir.trimTo(dirPlen);
        final LPSZ pkPath = keyFileName(partitionDir, columnName, columnNameTxn);
        if (!ff.exists(pkPath)) {
            partitionDir.trimTo(dirPlen);
            return;
        }
        final long keyFileSize = ff.length(pkPath);
        if (keyFileSize < KEY_FILE_RESERVED) {
            partitionDir.trimTo(dirPlen);
            return;
        }
        final MemoryMARW keyMem = Vm.getCMARWInstance(
                ff,
                pkPath,
                Math.max(ff.getPageSize(), KEY_FILE_RESERVED),
                keyFileSize,
                MemoryTag.MMAP_INDEX_WRITER,
                CairoConfiguration.O_NONE
        );
        try {
            keyMem.jumpTo(keyFileSize);
            final PostingIndexChainWriter chain = new PostingIndexChainWriter();
            final long regionLimit = chain.peekRegionLimit(keyMem);
            if (regionLimit > keyFileSize) {
                keyMem.jumpTo(regionLimit);
            }
            chain.openExisting(keyMem);
            long entryOffset = chain.getHeadEntryOffset();
            final long regionBase = chain.getRegionBase();
            final long maxSteps = Math.max(1L, chain.getEntryCount());
            final PostingIndexChainEntry.Snapshot snap = new PostingIndexChainEntry.Snapshot();
            long steps = 0;
            while (entryOffset != V2_NO_HEAD
                    && entryOffset >= regionBase
                    && entryOffset < regionLimit
                    && steps < maxSteps) {
                PostingIndexChainEntry.read(keyMem, entryOffset, 0, snap);
                for (int g = 0; g < snap.genCount; g++) {
                    final long slotOff = snap.genDirOffset + (long) g * GEN_DIR_ENTRY_SIZE;
                    if (keyMem.getLong(slotOff + GEN_DIR_OFFSET_TXN_AT_SEAL) > targetTxnAtSeal) {
                        keyMem.putLong(slotOff + GEN_DIR_OFFSET_TXN_AT_SEAL, targetTxnAtSeal);
                    }
                }
                entryOffset = snap.prevEntryOffset;
                steps++;
            }
            if (isSync) {
                keyMem.sync(false);
            }
        } finally {
            // Close without truncation so a read/parse error never shrinks the .pk file.
            keyMem.close(false, Vm.TRUNCATE_TO_PAGE);
            partitionDir.trimTo(dirPlen);
        }
    }

    public static LPSZ keyFileName(Path path, CharSequence name, long postingColumnNameTxn) {
        path.concat(name).put(".pk");
        if (postingColumnNameTxn > COLUMN_NAME_TXN_NONE) {
            path.put('.').put(postingColumnNameTxn);
        }
        return path.$();
    }

    /**
     * Number of keys in a given stride block.
     */
    public static int keysInStride(int keyCount, int stride) {
        int sc = strideCount(keyCount);
        if (stride < sc - 1) return DENSE_STRIDE;
        int rem = keyCount % DENSE_STRIDE;
        return rem == 0 ? DENSE_STRIDE : rem;
    }

    /**
     * The sealTxn a new chain of the posting column instance starts at. A seal purge may still be queued for a file
     * of an earlier chain, so the new chain starts past every sealTxn its key file counted and every sealed file of
     * the instance. A file at sealTxn 0 does not count: only a new chain starts there, and a seal past it counts a
     * later sealTxn or leaves a later file. Collects the sealTxns of the sealed files below the returned one into
     * {@code earlierSealTxns}, ascending and once each.
     */
    public static long newChainSealTxn(
            FilesFacade ff,
            Path path,
            int pathTrimTo,
            CharSequence columnName,
            long postingColumnNameTxn,
            SealedFileTxns earlierSealTxns
    ) {
        try {
            earlierSealTxns.clear();
            scanSealedFiles(ff, path, pathTrimTo, columnName, postingColumnNameTxn, earlierSealTxns);
            earlierSealTxns.sort();
            final long highestFileSealTxn = earlierSealTxns.size() > 0 ? earlierSealTxns.get(earlierSealTxns.size() - 1) : 0;
            final long sealTxn = Math.max(
                    readKeyFileGenCounter(ff, path, pathTrimTo, columnName, postingColumnNameTxn, false) + 1,
                    highestFileSealTxn > 0 ? highestFileSealTxn + 1 : 0
            );
            if (sealTxn == 0) {
                earlierSealTxns.clear();
            }
            return sealTxn;
        } finally {
            path.trimTo(pathTrimTo);
        }
    }

    /**
     * The highest sealTxn that a stable header page of the instance's key file counted, or -1.
     */
    private static long readKeyFileGenCounter(
            FilesFacade ff,
            Path path,
            int pathTrimTo,
            CharSequence columnName,
            long postingColumnNameTxn,
            boolean failOnOpenError
    ) {
        long genCounter = -1;
        final LPSZ keyFile = keyFileName(path.trimTo(pathTrimTo), columnName, postingColumnNameTxn);
        final long fd = ff.openRO(keyFile);
        if (fd > -1) {
            try {
                for (long page = PAGE_A_OFFSET; page <= PAGE_B_OFFSET; page += PAGE_SIZE) {
                    final long sequence = ff.readNonNegativeLong(fd, page + V2_HEADER_OFFSET_SEQUENCE_START);
                    if (sequence > 0 && (sequence & 1L) == 0
                            && sequence == ff.readNonNegativeLong(fd, page + V2_HEADER_OFFSET_SEQUENCE_END)) {
                        genCounter = Math.max(genCounter, ff.readNonNegativeLong(fd, page + V2_HEADER_OFFSET_GEN_COUNTER));
                    }
                }
            } finally {
                ff.close(fd);
            }
        } else if (failOnOpenError) {
            final int errno = ff.errno();
            if (ff.exists(keyFile)) {
                throw CairoException.critical(errno).put("could not read posting index key file [path=").put(keyFile).put(']');
            }
        }
        return genCounter;
    }

    /**
     * Walks the v2 chain via fd-based reads and returns the head entry's
     * {@code SEAL_TXN}. Useful when the caller has just opened the .pk file
     * (e.g. snapshot restore, seal-purge job) and would otherwise pay an
     * extra openRO/close pair.
     * <p>
     * Reads both header pages under the seqlock, picks the consistent page,
     * extracts the head entry's offset, then reads SEAL_TXN from the entry
     * header. Re-reads the chosen page's seqlock pair after the entry read
     * to detect a concurrent publish that would have invalidated the
     * snapshot. The two-page seqlock guarantees one of A or B is always
     * stable across a single write, so a consistent snapshot is normally
     * found within one or two iterations.
     * <p>
     * Returns {@code -1} if the file is too short, the format version is
     * not v2, the chain is empty, both header pages fail seqlock
     * validation, or every retry observes a torn read. Writer-locked
     * callers that must distinguish "empty chain" from "read failure"
     * should call {@link #readSealTxnFromKeyFdTriState} instead.
     */
    public static long readSealTxnFromKeyFd(FilesFacade ff, long keyFd) {
        long result = readSealTxnFromKeyFdTriState(ff, keyFd);
        return result == READ_FAILURE ? -1 : result;
    }

    /**
     * Reads the current {@code sealTxn} from a .pk file. Returns -1 if the file
     * cannot be opened or both metadata pages fail the seq-lock validation.
     * <p>
     * Callers use this when they need to construct the path of the live .pv or
     * .pc&lt;N&gt; files but only have the {@code postingColumnNameTxn}.
     */
    public static long readSealTxnFromKeyFile(FilesFacade ff, LPSZ keyFilePath) {
        long fd = ff.openRO(keyFilePath);
        if (fd < 0) {
            return -1;
        }
        try {
            return readSealTxnFromKeyFd(ff, fd);
        } finally {
            ff.close(fd);
        }
    }

    /**
     * Tri-state companion of {@link #readSealTxnFromKeyFd}. Returns:
     * <ul>
     *   <li>{@code >= 0} the live sealTxn for the head chain entry.</li>
     *   <li>{@link #V2_NO_HEAD} (-1) when the file is well-formed and the
     *       chain is explicitly empty. Distinguished from a read failure by
     *       a clean format version read and a stable seqlock pair around
     *       the head-pointer observation.</li>
     *   <li>{@link #READ_FAILURE} when the .pk file is too short, the
     *       format version mismatches, the head pointer lies outside the
     *       entry region, the region descriptors look unreadable, or every
     *       retry observes a torn seqlock.</li>
     * </ul>
     * {@link #readSealTxnFromKeyFd} collapses the last two into {@code -1},
     * which is sufficient for read-mostly callers; only the strict
     * writer-side caller needs the distinction to avoid throwing on a
     * legitimately empty chain.
     */
    static long readSealTxnFromKeyFdTriState(FilesFacade ff, long keyFd) {
        long fileSize = ff.length(keyFd);
        if (fileSize < KEY_FILE_RESERVED) {
            return READ_FAILURE;
        }
        for (int attempt = 0; attempt < SEAL_TXN_READ_ATTEMPTS; attempt++) {
            long seqA = ff.readNonNegativeLong(keyFd, PAGE_A_OFFSET + V2_HEADER_OFFSET_SEQUENCE_START);
            long seqEndA = ff.readNonNegativeLong(keyFd, PAGE_A_OFFSET + V2_HEADER_OFFSET_SEQUENCE_END);
            long seqB = ff.readNonNegativeLong(keyFd, PAGE_B_OFFSET + V2_HEADER_OFFSET_SEQUENCE_START);
            long seqEndB = ff.readNonNegativeLong(keyFd, PAGE_B_OFFSET + V2_HEADER_OFFSET_SEQUENCE_END);

            // Pages are stable when seqStart == seqEnd, even, and non-zero
            // (zero indicates the inactive page that has never been
            // published). Pick the higher seq among the stable ones.
            boolean aStable = seqA == seqEndA && (seqA & 1L) == 0L && seqA != 0L;
            boolean bStable = seqB == seqEndB && (seqB & 1L) == 0L && seqB != 0L;
            long pageOffset;
            long expectedSeq;
            if (aStable && bStable) {
                if (seqA >= seqB) {
                    pageOffset = PAGE_A_OFFSET;
                    expectedSeq = seqA;
                } else {
                    pageOffset = PAGE_B_OFFSET;
                    expectedSeq = seqB;
                }
            } else if (aStable) {
                pageOffset = PAGE_A_OFFSET;
                expectedSeq = seqA;
            } else if (bStable) {
                pageOffset = PAGE_B_OFFSET;
                expectedSeq = seqB;
            } else {
                continue;
            }

            // Verify format and head-entry pointer, then read the head
            // entry's sealTxn. ff.readNonNegativeLong returns -1 on
            // negative or unreadable values, so V2_NO_HEAD (-1) and any
            // I/O error fold into the same -1 -- the post-seqlock check
            // plus the region-descriptor sanity below disambiguates them.
            long formatVersion = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_FORMAT_VERSION);
            if (!isSupportedFormatVersion(formatVersion)) {
                return READ_FAILURE;
            }
            long headEntryOffset = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_HEAD_ENTRY_OFFSET);
            long regionBase = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_REGION_BASE);
            long regionLimit = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_REGION_LIMIT);

            // Region descriptors must be sensible -- base sits past the
            // reserved header pages and limit is at least equal to base
            // (limit == base is the legitimate empty-region shape that a
            // freshly initialised .pk publishes before its first seal).
            // An unreadable descriptor (folded to -1) or an inverted pair
            // flunks here and is treated as a read failure.
            if (regionBase < KEY_FILE_RESERVED || regionLimit < regionBase) {
                long postSeqStart = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_START);
                long postSeqEnd = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_END);
                if (postSeqStart != expectedSeq || postSeqEnd != expectedSeq) {
                    continue;
                }
                return READ_FAILURE;
            }

            if (headEntryOffset < 0) {
                // V2_NO_HEAD: explicit empty chain. The format and region
                // descriptors all read cleanly, so the -1 we see for the
                // head pointer cannot be a read error -- the only way to
                // get a negative head pointer here is the on-disk
                // V2_NO_HEAD sentinel.
                long postSeqStart = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_START);
                long postSeqEnd = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_END);
                if (postSeqStart != expectedSeq || postSeqEnd != expectedSeq) {
                    continue;
                }
                return V2_NO_HEAD;
            }
            if (headEntryOffset < regionBase || headEntryOffset >= regionLimit) {
                // Out-of-region head pointer: torn read or corruption.
                long postSeqStart = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_START);
                long postSeqEnd = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_END);
                if (postSeqStart != expectedSeq || postSeqEnd != expectedSeq) {
                    continue;
                }
                return READ_FAILURE;
            }

            long sealTxn = ff.readNonNegativeLong(keyFd, headEntryOffset + V2_ENTRY_OFFSET_SEAL_TXN);

            // Post-check the seqlock pair on the chosen page. If a concurrent
            // publish landed between our header read and our entry read,
            // sealTxn may be from a state we never observed atomically.
            long postSeqStart = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_START);
            long postSeqEnd = ff.readNonNegativeLong(keyFd, pageOffset + V2_HEADER_OFFSET_SEQUENCE_END);
            if (postSeqStart == expectedSeq && postSeqEnd == expectedSeq) {
                return sealTxn;
            }
        }
        return READ_FAILURE;
    }

    /**
     * Tri-state companion of {@link #readSealTxnFromKeyFile}. See
     * {@link #readSealTxnFromKeyFdTriState} for return semantics.
     */
    static long readSealTxnFromKeyFileTriState(FilesFacade ff, LPSZ keyFilePath) {
        long fd = ff.openRO(keyFilePath);
        if (fd < 0) {
            return READ_FAILURE;
        }
        try {
            return readSealTxnFromKeyFdTriState(ff, fd);
        } finally {
            ff.close(fd);
        }
    }

    /**
     * Strict variant of {@link #readSealTxnFromKeyFile} for writer-locked contexts
     * (column rename, parquet conversion) where a silent -1 from the
     * non-strict reader would let the caller hard-link {@code .d} and
     * {@code .pk} files without their referenced {@code .pv} sidecar,
     * corrupting the renamed column. Returns the live sealTxn on success and
     * {@code -1} when the chain is truly empty; throws
     * {@link CairoException#critical} only when the .pk file is persistently
     * unreadable AND a .pv file matching {@code postingColumnNameTxn} exists
     * in the partition directory.
     * <p>
     * Disambiguation walks the tri-state reader
     * ({@link #readSealTxnFromKeyFileTriState}):
     * <ul>
     *   <li>If either attempt returns a non-negative sealTxn, the chain has
     *       data and that value wins. A one-shot transient read failure
     *       (FilesFacade fault injection, pread EINTR, etc.) clears between
     *       opens, so the second read sees the true file state.</li>
     *   <li>If the first attempt returns {@link #V2_NO_HEAD}, the chain is
     *       confirmed empty and we short-circuit. V2_NO_HEAD is only
     *       returned after a clean format-version read, a stable seqlock
     *       pair across the head-pointer observation, and sane region
     *       descriptors -- under the writer lock that answer is
     *       authoritative and a second read cannot legitimately disagree.</li>
     *   <li>If the first attempt returns {@link #READ_FAILURE}, retry once.
     *       If the retry returns {@link #V2_NO_HEAD}, the chain is empty.
     *       If the retry also returns {@link #READ_FAILURE}, the failure is
     *       persistent (file corrupt, hardware error). Only then does the
     *       .pv-existence check gate the throw: with .pv files present,
     *       dropping the link would lose sealed data.</li>
     * </ul>
     */
    public static long readLiveSealTxnFromKeyFileOrThrow(
            FilesFacade ff,
            Path path,
            int pathTrimTo,
            CharSequence columnName,
            long postingColumnNameTxn,
            LPSZ keyFilePath
    ) {
        long firstAttempt = readSealTxnFromKeyFileTriState(ff, keyFilePath);
        if (firstAttempt >= 0) {
            return firstAttempt;
        }
        if (firstAttempt == V2_NO_HEAD) {
            // Authoritative empty-chain answer: the tri-state reader only
            // returns V2_NO_HEAD when format version, region descriptors
            // and the seqlock pair around the head-pointer read all check
            // out. Under the writer lock no concurrent writer can publish
            // a head, so a retry cannot produce a different answer. Falling
            // through to a second attempt would risk a spurious throw if
            // an injected one-shot read failure trips the retry while a
            // pre-seal .pv.<colTxn>.0 sidecar exists in the partition.
            return -1;
        }
        // firstAttempt == READ_FAILURE: retry once. A one-shot read failure
        // (FF injection, pread EINTR) clears on a second open of the .pk
        // file. The second read reveals whether the chain truly has data,
        // is genuinely empty, or the .pk file is persistently unreadable.
        long secondAttempt = readSealTxnFromKeyFileTriState(ff, keyFilePath);
        if (secondAttempt >= 0) {
            return secondAttempt;
        }
        if (secondAttempt == V2_NO_HEAD) {
            return -1;
        }
        // secondAttempt == READ_FAILURE: persistent failure. Capture errno
        // before ff.exists() and scanSealedFiles()'s iterateDir() overwrite
        // the thread-local errno set by the failing .pk read.
        final int savedErrno = ff.errno();
        if (!ff.exists(keyFilePath)) {
            return -1;
        }
        // The .pk file exists but the reader cannot produce a stable
        // header snapshot. Distinguish "file is initialised but the read
        // path is genuinely failing" from "file is mid-init or leftover
        // garbage from a failed earlier init" -- the latter has no chain
        // and no on-disk sealTxn to lose, so no .pv link is required.
        if (!hasInitialisedKeyFileHeader(ff, keyFilePath)) {
            return -1;
        }
        final boolean[] hasPv = {false};
        scanSealedFiles(ff, path, pathTrimTo, columnName, postingColumnNameTxn, new SealedFileVisitor() {
            @Override
            public void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long fileSealTxn) {
            }

            @Override
            public void onValueFile(long fileSealTxn) {
                hasPv[0] = true;
            }
        });
        if (hasPv[0]) {
            // scanSealedFiles trimmed path back to the partition dir, so the
            // keyFilePath LPSZ now points at the partition dir rather than at
            // the .pk.<txn> file. Rebuild the full path for the diagnostic.
            throw CairoException.critical(savedErrno)
                    .put("could not read live sealTxn from posting key file but .pv files exist; ")
                    .put("file is unreadable or corrupt, refusing to drop sealed data [path=")
                    .put(keyFileName(path.trimTo(pathTrimTo), columnName, postingColumnNameTxn)).put(']');
        }
        return -1;
    }

    /**
     * Removes the .pci file plus every sealed .pv.* and .pc&lt;N&gt;.*.* file that
     * belongs to the given posting-column-name txn. For {@code COLUMN_NAME_TXN_NONE} it keeps the
     * {@code .pc} files when the directory holds {@code <columnName>.d.0}: they belong to instance 0,
     * which shares their host token 0, see {@link #coverFileHostTxn(long)}.
     *
     * @return {@code true} when at least one file failed to remove and is
     * still on disk afterwards. The caller must treat this as "purge could
     * not complete" and retry — otherwise the surviving sidecar files leak
     * permanently.
     */
    public static boolean removeAllSealedFiles(
            FilesFacade ff,
            Path path,
            int pathTrimTo,
            CharSequence columnName,
            long postingColumnNameTxn
    ) {
        return new SealedFileRemover().remove(ff, path, pathTrimTo, columnName, postingColumnNameTxn);
    }

    /**
     * Resets the posting index of one column instance in a partition directory to an empty chain, for an index that is
     * not committed: ADD INDEX does it before it builds the index, and checkpoint restore for every chain the restored
     * metadata does not commit. Nothing reads what an earlier attempt left in the directory, and a crash or a copy can
     * leave its chain torn, so the chain is never opened: the key file and every sealed file of the instance go. The
     * new chain starts past every sealTxn the old one counted or left a file for, so a seal purge queued for one of
     * those files cannot reach a file of the new chain. One listing of the directory finds the sealed files and the
     * highest sealTxn they carry.
     *
     * @return {@code false} when the directory holds no key file of the instance, so there was nothing to reset
     */
    public static boolean resetIndex(
            FilesFacade ff,
            Path path,
            int pathTrimTo,
            CharSequence columnName,
            long postingColumnNameTxn,
            MemoryMA keyMem
    ) {
        try {
            if (!ff.exists(keyFileName(path.trimTo(pathTrimTo), columnName, postingColumnNameTxn))) {
                return false;
            }
            final long keyFileGenCounter = readKeyFileGenCounter(ff, path, pathTrimTo, columnName, postingColumnNameTxn, false);
            final SealedFileRemover remover = new SealedFileRemover();
            if (remover.remove(ff, path, pathTrimTo, columnName, postingColumnNameTxn)) {
                throw CairoException.critical(ff.errno()).put("could not remove posting index files [path=")
                        .put(path.trimTo(pathTrimTo)).put(", column=").put(columnName).put(']');
            }
            // A new key file rather than a rewrite: an older partition version may share the old one through a hard link.
            final LPSZ keyFile = keyFileName(path.trimTo(pathTrimTo), columnName, postingColumnNameTxn);
            if (!ff.removeQuiet(keyFile) && ff.exists(keyFile)) {
                throw CairoException.critical(ff.errno()).put("could not remove posting index key file [path=")
                        .put(keyFile).put(']');
            }
            keyMem.smallFile(ff, keyFile, MemoryTag.MMAP_INDEX_WRITER);
            try {
                // The new chain starts past both the key file's counter and the highest sealTxn of the files the
                // remover visited.
                PostingIndexWriter.initKeyMemory(keyMem, Math.max(keyFileGenCounter, remover.getLastSealTxn()) + 1);
            } finally {
                keyMem.close();
            }
            return true;
        } finally {
            path.trimTo(pathTrimTo);
        }
    }

    /**
     * Reports to {@code visitor} every sealed {@code .pv} and {@code .pc} file of the posting column
     * instance {@code columnName} with column name txn {@code postingColumnNameTxn} in the directory
     * {@code path}, trimmed to {@code pathTrimTo}. Files of other instances of the same column name
     * are not reported.
     */
    public static void scanSealedFiles(
            FilesFacade ff,
            Path path,
            int pathTrimTo,
            CharSequence columnName,
            long postingColumnNameTxn,
            SealedFileVisitor visitor
    ) {
        path.trimTo(pathTrimTo);
        tlSealedDirScanner.get().scan(ff, path.$(), columnName, postingColumnNameTxn, visitor);
        path.trimTo(pathTrimTo);
    }

    /**
     * The posting column name txn segment of a sealed posting file name, given the index {@code lo} of
     * the first character after {@code <columnName>.}:
     * <ul>
     *   <li>{@code pv.<sealTxn>} gives {@code COLUMN_NAME_TXN_NONE}</li>
     *   <li>{@code pv.<postingColumnNameTxn>.<sealTxn>} gives the posting column name txn</li>
     *   <li>{@code pc<includeIdx>.<coverFileHostTxn>[.<coveredColumnNameTxn>].<sealTxn>} gives the
     *   {@link #coverFileHostTxn(long)} token, 0 for both {@code COLUMN_NAME_TXN_NONE} and txn 0</li>
     * </ul>
     * Any other name, including {@code .pk} and {@code .pci}, gives {@link #PARSE_FAIL}.
     */
    public static long sealedFileColumnNameTxn(CharSequence fileName, int lo) {
        final int fileLen = fileName.length();
        if (lo + 2 >= fileLen || fileName.charAt(lo) != 'p') {
            return PARSE_FAIL;
        }
        final char kind = fileName.charAt(lo + 1);
        int pos = lo + 2;
        if (kind == 'v') {
            if (fileName.charAt(pos) != '.') {
                return PARSE_FAIL;
            }
            pos++;
            final int dot = nextDot(fileName, pos, fileLen);
            if (dot < 0) {
                return parseTxnSegment(fileName, pos, fileLen) == PARSE_FAIL ? PARSE_FAIL : COLUMN_NAME_TXN_NONE;
            }
            final long columnNameTxn = parseTxnSegment(fileName, pos, dot);
            return parseTxnSegment(fileName, dot + 1, fileLen) == PARSE_FAIL ? PARSE_FAIL : columnNameTxn;
        }
        if (kind != 'c') {
            return PARSE_FAIL;
        }
        final int includeIdxLo = pos;
        while (pos < fileLen && fileName.charAt(pos) >= '0' && fileName.charAt(pos) <= '9') {
            pos++;
        }
        if (pos == includeIdxLo || pos == fileLen || fileName.charAt(pos) != '.') {
            return PARSE_FAIL;
        }
        pos++;
        final int hostDot = nextDot(fileName, pos, fileLen);
        if (hostDot < 0) {
            return PARSE_FAIL;
        }
        final long hostTxn = parseTxnSegment(fileName, pos, hostDot);
        final int secondDot = nextDot(fileName, hostDot + 1, fileLen);
        final boolean isTailValid = secondDot < 0
                ? parseTxnSegment(fileName, hostDot + 1, fileLen) != PARSE_FAIL
                : parseTxnSegment(fileName, hostDot + 1, secondDot) != PARSE_FAIL
                  && parseTxnSegment(fileName, secondDot + 1, fileLen) != PARSE_FAIL;
        return isTailValid ? hostTxn : PARSE_FAIL;
    }

    /**
     * Returns the preferred FLAT width, or zero for DELTA. FLAT uses int-sized
     * counts and buffers; DELTA has long stride offsets and can exceed that limit.
     */
    public static int selectFlatBitWidth(long valueCount, int naturalBitWidth, int alignedBitWidth, int flatHeaderSize, long deltaSize) {
        if (valueCount > Integer.MAX_VALUE) {
            return 0;
        }
        // Prefer aligned FLAT when it fits and beats DELTA, even if natural
        // FLAT is smaller. Include the header before checking the int limit.
        long alignedFlatSize = flatHeaderSize + (valueCount * alignedBitWidth + 7) / 8;
        if (alignedFlatSize <= Integer.MAX_VALUE && alignedFlatSize < deltaSize) {
            return alignedBitWidth;
        }
        long naturalFlatSize = flatHeaderSize + (valueCount * naturalBitWidth + 7) / 8;
        return naturalFlatSize <= Integer.MAX_VALUE && naturalFlatSize < deltaSize ? naturalBitWidth : 0;
    }

    /**
     * Number of stride blocks for the given key count.
     */
    public static int strideCount(int keyCount) {
        return (int) (((long) keyCount + DENSE_STRIDE - 1) / DENSE_STRIDE);
    }

    /**
     * Size of a delta-mode stride block header: mode prefix + counts + prefix-sum offsets.
     */
    public static int strideDeltaHeaderSize(int keysInStride) {
        // 4B mode prefix + counts[ks] x 4B + offsets[ks+1] x 8B.
        // offsets are 8B so total stride_data (sum of 256 per-key blobs) can
        // exceed 2 GB without int truncation; counts stay at 4B since each is
        // a single-key value count.
        return STRIDE_MODE_PREFIX_SIZE + keysInStride * Integer.BYTES + (keysInStride + 1) * Long.BYTES;
    }

    /**
     * Size of a flat-mode stride block header: mode prefix + baseValue(8B) + prefixCounts.
     */
    public static int strideFlatHeaderSize(int keysInStride) {
        return STRIDE_FLAT_PREFIX_COUNTS_OFFSET + (keysInStride + 1) * Integer.BYTES;
    }

    /**
     * Size of the stride index: (strideCount + 1) x STRIDE_IDX_BYTES.
     * The extra entry is a sentinel holding the total size of all stride blocks.
     * Entries are 8B so offsets survive sealed segments &gt;= 2 GB.
     */
    public static int strideIndexSize(int keyCount) {
        return (strideCount(keyCount) + 1) * STRIDE_IDX_BYTES;
    }

    /**
     * Builds the full path to a sealed value file (.pv).
     * <p>
     * Filename: <code>&lt;name&gt;.pv.&lt;postingColumnNameTxn&gt;.&lt;sealTxn&gt;</code>,
     * with {@code postingColumnNameTxn} omitted when it is
     * {@code COLUMN_NAME_TXN_NONE}. {@code sealTxn} is a monotonic counter:
     * 0 in the pre-seal initial state, N after N seals.
     */
    public static LPSZ valueFileName(Path path, CharSequence name, long postingColumnNameTxn, long sealTxn) {
        path.concat(name).put(".pv");
        // Match .pk / .pci / BITMAP convention: skip the column-name txn when
        // it is COLUMN_NAME_TXN_NONE. sealTxn is always present so two seals
        // of the same column produce distinct filenames.
        if (postingColumnNameTxn > COLUMN_NAME_TXN_NONE) {
            path.put('.').put(postingColumnNameTxn);
        }
        path.put('.').put(sealTxn);
        return path.$();
    }

    /**
     * Encodes a key using the smaller of EF and delta-FoR.
     * Trial-encodes with both codecs and picks the winner. The format sentinel
     * (EF_FORMAT_SENTINEL for EF, positive blockCount for delta-FoR) allows the
     * decoder to auto-detect the format, so mixed keys within a stride work
     * transparently.
     */
    private static int encodeKeyNativeAdaptive(long srcAddr, int count, long destAddr, EncodeContext ctx) {
        if (count == 0) {
            Unsafe.putInt(destAddr, 0);
            return 4;
        }
        // Adaptive threshold: above ctx.adaptiveDeltaAtOrAbove force DELTA and
        // skip the EF trial. EF and DELTA produce similar byte sizes at large
        // counts so the size-only race becomes a coin flip, but DELTA reads
        // markedly faster (per-block unpack vs EF's bitmap walk). See
        // CairoConfiguration#getPostingIndexAdaptiveDeltaAtOrAbove.
        if (count >= ctx.adaptiveDeltaAtOrAbove) {
            return encodeKeyNativeDeltaFoR(srcAddr, count, destAddr, ctx);
        }
        int efSize = encodeKeyEF(srcAddr, count, ctx.efTrialAddr, ctx);
        int deltaSize = encodeKeyNativeDeltaFoR(srcAddr, count, destAddr, ctx);
        if (efSize < deltaSize) {
            Unsafe.copyMemory(ctx.efTrialAddr, destAddr, efSize);
            return efSize;
        }
        return deltaSize;
    }

    /**
     * Optimized single-block encode for keys with count <= BLOCK_CAPACITY.
     * Single pass: reads values, computes deltas inline, finds min/max,
     * writes metadata and packs residuals without per-block loop overhead.
     */
    private static int encodeKeyNativeSingleBlock(long srcAddr, int count, long destAddr, EncodeContext ctx) {
        int numDeltas = count - 1;
        long firstValue = Unsafe.getLong(srcAddr);

        // Compute deltas and find min/max in a single pass
        long minD = Long.MAX_VALUE;
        long maxD = Long.MIN_VALUE;
        long deltasAddr = ctx.deltasAddr;

        long prev = firstValue;
        for (int i = 1; i < count; i++) {
            long val = Unsafe.getLong(srcAddr + (long) i * Long.BYTES);
            long d = val - prev;
            Unsafe.putLong(deltasAddr + (long) i * Long.BYTES, d);
            if (d < minD) minD = d;
            if (d > maxD) maxD = d;
            prev = val;
        }

        if (numDeltas == 0) {
            minD = 0;
            maxD = 0;
        }

        long range = maxD - minD;
        int bitWidth = range == 0 ? 0 : BitpackUtils.bitsNeeded(range);

        // Write: blockCount(4B) + valueCount(1B) + firstValue(8B) + minDelta(8B) + bitWidth(1B) + packedData
        // No packedOffsets for single-block keys — the offset is implicitly 0.
        long pos = destAddr;
        Unsafe.putInt(pos, 1);
        pos += 4;
        Unsafe.putByte(pos, (byte) count);
        pos += 1;
        Unsafe.putLong(pos, firstValue);
        pos += 8;
        Unsafe.putLong(pos, minD);
        pos += 8;
        Unsafe.putByte(pos, (byte) bitWidth);
        pos += 1;

        if (bitWidth > 0 && numDeltas > 0) {
            if (ctx.nativeResidualsAddr != 0) {
                long nrAddr = ctx.nativeResidualsAddr;
                for (int i = 0; i < numDeltas; i++) {
                    Unsafe.putLong(nrAddr + (long) i * Long.BYTES,
                            Unsafe.getLong(deltasAddr + (long) (i + 1) * Long.BYTES) - minD);
                }
                PostingIndexNative.packValuesNative(nrAddr, numDeltas, 0, bitWidth, pos);
            } else {
                long residualsAddr = ctx.residualsAddr;
                for (int i = 0; i < numDeltas; i++) {
                    Unsafe.putLong(residualsAddr + (long) i * Long.BYTES,
                            Unsafe.getLong(deltasAddr + (long) (i + 1) * Long.BYTES) - minD);
                }
                PostingIndexNative.packValuesNativeFallback(residualsAddr, numDeltas, 0, bitWidth, pos);
            }
        }
        pos += BitpackUtils.packedDataSize(numDeltas, bitWidth);

        return (int) (pos - destAddr);
    }

    private static int nextDot(CharSequence s, int from, int end) {
        for (int i = from; i < end; i++) {
            if (s.charAt(i) == '.') {
                return i;
            }
        }
        return -1;
    }

    private static void parseSealedDirEntry(
            long pUtf8NameZ,
            int type,
            StringSink fileName,
            CharSequence columnName,
            long postingColumnNameTxn,
            SealedFileVisitor visitor
    ) {
        if (type != Files.DT_FILE && type != Files.DT_LNK && type != Files.DT_UNKNOWN) {
            return;
        }
        fileName.clear();
        Utf8s.utf8ToUtf16Z(pUtf8NameZ, fileName);
        parseSealedFileName(fileName, columnName, postingColumnNameTxn, visitor);
    }

    /**
     * Parses a directory entry name and dispatches to the visitor if it matches
     * a sealed-file pattern of the posting column instance {@code columnName},
     * {@code postingColumnNameTxn}.
     * <p>
     * Recognised patterns (segment indices use 0-based dot splits):
     * <ul>
     *   <li>{@code <columnName>.pv[.<postingColumnNameTxn>].<sealTxn>} — value file,
     *   no txn segment for {@code COLUMN_NAME_TXN_NONE}</li>
     *   <li>{@code <columnName>.pc<includeIdx>.<coverFileHostTxn>[.<coveredColumnNameTxn>].<sealTxn>}
     *   — cover data file, see {@link #coverFileHostTxn(long)}</li>
     * </ul>
     * Files that do not match (different column or instance, .pk, .pci, partition data, etc.)
     * are silently ignored.
     */
    private static void parseSealedFileName(
            CharSequence fileName,
            CharSequence columnName,
            long postingColumnNameTxn,
            SealedFileVisitor visitor
    ) {
        int nameLen = columnName.length();
        int fileLen = fileName.length();
        if (fileLen < nameLen + 4) {
            return;
        }
        for (int i = 0; i < nameLen; i++) {
            if (fileName.charAt(i) != columnName.charAt(i)) {
                return;
            }
        }
        if (fileName.charAt(nameLen) != '.') {
            return;
        }
        int pos = nameLen + 1;
        if (pos + 1 >= fileLen || fileName.charAt(pos) != 'p') {
            return;
        }
        char kind = fileName.charAt(pos + 1);
        if (kind != 'v' && kind != 'c') {
            return;
        }
        pos += 2;
        int includeIdx = -1;
        if (kind == 'c') {
            int idxStart = pos;
            while (pos < fileLen && fileName.charAt(pos) != '.') {
                char ch = fileName.charAt(pos);
                if (ch < '0' || ch > '9') {
                    return;
                }
                pos++;
            }
            if (pos == idxStart || pos >= fileLen) {
                return;
            }
            try {
                includeIdx = Numbers.parseInt(fileName, idxStart, pos);
            } catch (NumericException e) {
                return;
            }
        }
        if (pos >= fileLen || fileName.charAt(pos) != '.') {
            return;
        }
        pos++;

        if (kind == 'v') {
            int dot = nextDot(fileName, pos, fileLen);
            long columnNameTxn;
            long sealTxn;
            if (dot < 0) {
                columnNameTxn = COLUMN_NAME_TXN_NONE;
                sealTxn = parseTxnSegment(fileName, pos, fileLen);
            } else {
                columnNameTxn = parseTxnSegment(fileName, pos, dot);
                sealTxn = parseTxnSegment(fileName, dot + 1, fileLen);
            }
            if (columnNameTxn != postingColumnNameTxn || sealTxn == PARSE_FAIL) {
                return;
            }
            visitor.onValueFile(sealTxn);
            return;
        }

        int hostDot = nextDot(fileName, pos, fileLen);
        if (hostDot < 0) {
            return;
        }
        if (parseTxnSegment(fileName, pos, hostDot) != coverFileHostTxn(postingColumnNameTxn)) {
            return;
        }
        long coveredColumnNameTxn;
        long sealTxn;
        int secondDot = nextDot(fileName, hostDot + 1, fileLen);
        if (secondDot < 0) {
            coveredColumnNameTxn = COLUMN_NAME_TXN_NONE;
            sealTxn = parseTxnSegment(fileName, hostDot + 1, fileLen);
        } else {
            coveredColumnNameTxn = parseTxnSegment(fileName, hostDot + 1, secondDot);
            sealTxn = parseTxnSegment(fileName, secondDot + 1, fileLen);
        }
        if (coveredColumnNameTxn == PARSE_FAIL || sealTxn == PARSE_FAIL) {
            return;
        }
        visitor.onCoverDataFile(includeIdx, coveredColumnNameTxn, sealTxn);
    }

    private static long parseTxnSegment(CharSequence s, int from, int end) {
        if (end <= from) {
            return PARSE_FAIL;
        }
        try {
            return Numbers.parseLong(s, from, end);
        } catch (NumericException e) {
            return PARSE_FAIL;
        }
    }

    private static int efFirstOrdinalForHigh(long srcAddr, long trailer, int bitsL, long high) {
        final int count = Unsafe.getInt(srcAddr + Integer.BYTES);
        if (high <= 0) {
            return 0;
        }
        final long universe = Unsafe.getLong(srcAddr + 2L * Integer.BYTES + Byte.BYTES);
        final long zeroCount = universe >>> bitsL;
        if (high > zeroCount) {
            return count;
        }
        final long targetZero = high - 1;
        final int highWordCount = Unsafe.getInt(trailer + 8);
        final int checkpointCount = Unsafe.getInt(trailer + 12);
        final long checkpoints = trailer + EF_RANK_TRAILER_HEADER_SIZE;
        final long totalHighBits = count + zeroCount;

        int lo = 0;
        int hi = checkpointCount;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final int midRank = efValidatedCheckpointRank(srcAddr, trailer, bitsL, mid);
            if (midRank < 0) {
                return -1;
            }
            final long bitPosition = Math.min(totalHighBits, (long) mid * EF_RANK_CHECKPOINT_WORDS * 64);
            final long zeros = bitPosition - midRank;
            if (zeros <= targetZero) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int checkpoint = lo - 1;
        if (checkpoint < 0 || checkpoint >= checkpointCount - 1) {
            return count;
        }
        int rank = efValidatedCheckpointRank(srcAddr, trailer, bitsL, checkpoint);
        if (rank < 0) {
            return -1;
        }
        long zerosBefore = Math.min(totalHighBits, (long) checkpoint * EF_RANK_CHECKPOINT_WORDS * 64) - rank;
        final long highStart = srcAddr + EF_HEADER_SIZE + efLowBytesAligned(count, bitsL);
        final int wordHi = Math.min(highWordCount, (checkpoint + 1) << EF_RANK_CHECKPOINT_SHIFT);
        for (int wordIndex = checkpoint << EF_RANK_CHECKPOINT_SHIFT; wordIndex < wordHi; wordIndex++) {
            final long word = Unsafe.getLong(highStart + (long) wordIndex * Long.BYTES);
            final long wordStartBit = (long) wordIndex * 64;
            final int validBits = (int) Math.min(64, totalHighBits - wordStartBit);
            if (validBits <= 0) {
                break;
            }
            final long validMask = validBits == 64 ? -1L : (1L << validBits) - 1;
            long zeros = ~word & validMask;
            final int wordZeroCount = Long.bitCount(zeros);
            if (zerosBefore + wordZeroCount <= targetZero) {
                zerosBefore += wordZeroCount;
                rank += Long.bitCount(word & validMask);
                continue;
            }
            int within = (int) (targetZero - zerosBefore);
            while (within-- > 0) {
                zeros &= zeros - 1;
            }
            final int bit = Long.numberOfTrailingZeros(zeros);
            final long beforeMask = bit == 0 ? 0 : (bit == 64 ? -1L : (1L << bit) - 1);
            return rank + Long.bitCount(word & beforeMask);
        }
        return count;
    }

    private static long efRankTrailerAddress(long srcAddr, int encodedSize) {
        if (encodedSize < EF_HEADER_SIZE || Unsafe.getInt(srcAddr) != EF_FORMAT_SENTINEL) {
            return 0;
        }
        final int count = Unsafe.getInt(srcAddr + Integer.BYTES);
        final int bitsL = Unsafe.getByte(srcAddr + 2L * Integer.BYTES) & 0xFF;
        final long universe = Unsafe.getLong(srcAddr + 2L * Integer.BYTES + Byte.BYTES);
        if (count <= 0 || bitsL > 63 || universe <= 0) {
            return 0;
        }
        final long highPart = universe >>> bitsL;
        if (highPart > Long.MAX_VALUE - count - 63) {
            return 0;
        }
        final long highWordCountLong = (count + highPart + 63) / 64;
        if (highWordCountLong <= 0 || highWordCountLong > Integer.MAX_VALUE) {
            return 0;
        }
        final long prefixSize = EF_HEADER_SIZE
                + (long) efLowBytesAligned(count, bitsL)
                + highWordCountLong * Long.BYTES;
        if (prefixSize + EF_RANK_TRAILER_HEADER_SIZE > encodedSize) {
            return 0;
        }
        final long trailer = srcAddr + prefixSize;
        if (Unsafe.getInt(trailer) != EF_RANK_TRAILER_MAGIC
                || (Unsafe.getByte(trailer + 4) & 0xFF) != EF_RANK_TRAILER_VERSION
                || (Unsafe.getByte(trailer + 5) & 0xFF) != EF_RANK_CHECKPOINT_SHIFT
                || Unsafe.getShort(trailer + 6) != 0
                || Unsafe.getInt(trailer + 8) != (int) highWordCountLong) {
            return 0;
        }
        final int checkpointCount = Unsafe.getInt(trailer + 12);
        final int expectedCheckpointCount = (((int) highWordCountLong + EF_RANK_CHECKPOINT_WORDS - 1)
                >>> EF_RANK_CHECKPOINT_SHIFT) + 1;
        final long expectedSize = prefixSize
                + EF_RANK_TRAILER_HEADER_SIZE
                + (long) expectedCheckpointCount * EF_RANK_CHECKPOINT_ENTRY_SIZE;
        if (checkpointCount != expectedCheckpointCount || expectedSize != encodedSize) {
            return 0;
        }
        final long checkpoints = trailer + EF_RANK_TRAILER_HEADER_SIZE;
        final long finalCheckpoint = checkpoints
                + (long) (checkpointCount - 1) * EF_RANK_CHECKPOINT_ENTRY_SIZE;
        if (Unsafe.getInt(checkpoints) != 0 || Unsafe.getInt(finalCheckpoint) != count) {
            return 0;
        }
        return trailer;
    }

    /**
     * Computes the integrity word for one absolute rank, its checkpoint index, and the fixed
     * high-vector block that the rank addresses. The work is bounded by eight high-word reads.
     */
    private static int efCheckpointIntegrity(
            long highStart,
            int highWordCount,
            int checkpoint,
            int rank
    ) {
        long hash = 0x9E3779B97F4A7C15L
                ^ Integer.toUnsignedLong(rank)
                ^ ((long) checkpoint * 0xD6E8FEB86659FD93L);
        final int wordLo = checkpoint << EF_RANK_CHECKPOINT_SHIFT;
        final int wordHi = Math.min(highWordCount, wordLo + EF_RANK_CHECKPOINT_WORDS);
        for (int word = wordLo; word < wordHi; word++) {
            final long payload = Unsafe.getLong(highStart + (long) word * Long.BYTES);
            hash ^= payload + 0x9E3779B97F4A7C15L + (hash << 6) + (hash >>> 2);
        }
        hash ^= hash >>> 33;
        hash *= 0xFF51AFD7ED558CCDL;
        hash ^= hash >>> 33;
        hash *= 0xC4CEB9FE1A85EC53L;
        hash ^= hash >>> 33;
        return (int) (hash ^ (hash >>> 32));
    }

    /**
     * Validates one consumed cumulative rank independently against its checkpoint index and fixed
     * high-word block. No neighboring checkpoint, global scan, or allocation is involved.
     */
    private static int efValidatedCheckpointRank(long srcAddr, long trailer, int bitsL, int checkpoint) {
        final int checkpointCount = Unsafe.getInt(trailer + 12);
        if (checkpoint < 0 || checkpoint >= checkpointCount) {
            return -1;
        }
        final long checkpointAddress = trailer
                + EF_RANK_TRAILER_HEADER_SIZE
                + (long) checkpoint * EF_RANK_CHECKPOINT_ENTRY_SIZE;
        final int rank = Unsafe.getInt(checkpointAddress);
        final int count = Unsafe.getInt(srcAddr + Integer.BYTES);
        if (rank < 0 || rank > count || (checkpoint == 0 && rank != 0)) {
            return -1;
        }
        final int highWordCount = Unsafe.getInt(trailer + 8);
        final long highStart = srcAddr + EF_HEADER_SIZE + efLowBytesAligned(count, bitsL);
        final int expectedIntegrity = efCheckpointIntegrity(highStart, highWordCount, checkpoint, rank);
        return Unsafe.getInt(checkpointAddress + Integer.BYTES) == expectedIntegrity ? rank : -1;
    }

    /**
     * Computes 8-byte-aligned size for the EF low bits region.
     */
    static int efLowBytesAligned(int n, int L) {
        long bytes = (((long) n * L + 63) >>> 6) << 3;
        if (bytes > Integer.MAX_VALUE) {
            // n*L > 2^31 bits: a single key holding ~256 MB of low bits.
            // pos arithmetic on the encoded blob is int-based, so silent
            // truncation here would dereference outside the buffer.
            throw CairoException.critical(0)
                    .put("EF low region too large [n=").put(n)
                    .put(", L=").put(L).put(']');
        }
        return (int) bytes;
    }

    /**
     * Reads numBits starting at bitPos using 64-bit aligned loads.
     */
    static long readBitsWord(long baseAddr, long bitPos, int numBits) {
        if (numBits == 0) return 0;
        long wordAddr = baseAddr + ((bitPos >>> 6) << 3);
        int bitOffset = (int) (bitPos & 63);
        long word = Unsafe.getLong(wordAddr);
        long value = word >>> bitOffset;
        if (bitOffset + numBits > 64) {
            value |= Unsafe.getLong(wordAddr + 8) << (64 - bitOffset);
        }
        return (numBits < 64) ? value & ((1L << numBits) - 1) : value;
    }

    /**
     * Receives one callback per sealed file of the scanned posting column instance
     * that {@link #scanSealedFiles} discovers. Implementations are typically used to
     * enumerate orphan files for purge or crash recovery.
     */
    public interface SealedFileVisitor {

        /**
         * Called for each {@code .pc<includeIdx>.<postingColumnNameTxn>[.<coveredColumnNameTxn>].<sealTxn>} file.
         */
        void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long sealTxn);

        /**
         * Called for each {@code .pv[.<postingColumnNameTxn>].<sealTxn>} file.
         */
        void onValueFile(long sealTxn);
    }

    /**
     * Finds a replacement chain's first unused generation without retaining the old filenames.
     */
    public static final class RebuildSealTxn implements SealedFileVisitor {
        private long highestSealTxn;

        public long next(FilesFacade ff, Path path, int plen, CharSequence columnName, long columnNameTxn) {
            highestSealTxn = readKeyFileGenCounter(ff, path, plen, columnName, columnNameTxn, true);
            scanSealedFiles(ff, path, plen, columnName, columnNameTxn, this);
            // The rebuild uses one generation for its first entry and another to seal it.
            if (highestSealTxn >= Long.MAX_VALUE - 1) {
                throw CairoException.critical(0).put("posting index sealTxn exhausted [path=").put(path)
                        .put(", column=").put(columnName).put(']');
            }
            return highestSealTxn + 1;
        }

        @Override
        public void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long sealTxn) {
            highestSealTxn = Math.max(highestSealTxn, sealTxn);
        }

        @Override
        public void onValueFile(long sealTxn) {
            highestSealTxn = Math.max(highestSealTxn, sealTxn);
        }
    }

    /**
     * Reusable, allocation-free form of {@link #removeAllSealedFiles}. Owners on
     * zero-GC paths, such as the writer's synchronous purge, hold one instance
     * and call {@link #remove} repeatedly. Not thread-safe; one instance per owner.
     */
    public static final class SealedFileRemover implements SealedFileVisitor {
        private final FindVisitor dirEntryVisitor = this::onDirEntry;
        private CharSequence columnName;
        private FilesFacade ff;
        private StringSink fileName;
        private boolean isAnyFailed;
        // the .pc files of the host token 0 belong to instance 0, see removeAllSealedFiles()
        private boolean isCoverDataOfInstanceZero;
        private long keepSealTxn;
        private long lastSealTxn;
        private Path path;
        private int pathTrimTo;
        private long postingColumnNameTxn;

        /**
         * The highest sealTxn among the sealed files the last {@link #remove} call visited, the ones it kept
         * included, or -1 when it visited none.
         */
        public long getLastSealTxn() {
            return lastSealTxn;
        }

        @Override
        public void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long sealTxn) {
            lastSealTxn = Math.max(lastSealTxn, sealTxn);
            if (isCoverDataOfInstanceZero || sealTxn == keepSealTxn) {
                return;
            }
            LPSZ p = coverDataFileName(path.trimTo(pathTrimTo), columnName, includeIdx, postingColumnNameTxn, coveredColumnNameTxn, sealTxn);
            if (!ff.removeQuiet(p) && ff.exists(p)) {
                isAnyFailed = true;
            }
            path.trimTo(pathTrimTo);
        }

        @Override
        public void onValueFile(long sealTxn) {
            lastSealTxn = Math.max(lastSealTxn, sealTxn);
            if (sealTxn == keepSealTxn) {
                return;
            }
            LPSZ p = valueFileName(path.trimTo(pathTrimTo), columnName, postingColumnNameTxn, sealTxn);
            if (!ff.removeQuiet(p) && ff.exists(p)) {
                isAnyFailed = true;
            }
            path.trimTo(pathTrimTo);
        }

        /**
         * Same contract as {@link #removeAllSealedFiles}.
         */
        public boolean remove(
                FilesFacade ff,
                Path path,
                int pathTrimTo,
                CharSequence columnName,
                long postingColumnNameTxn
        ) {
            return removeExcept(ff, path, pathTrimTo, columnName, postingColumnNameTxn, -1);
        }

        /**
         * Keeps the published generation and its cover descriptor, or removes everything for -1.
         */
        public boolean removeExcept(
                FilesFacade ff, Path path, int pathTrimTo, CharSequence columnName, long postingColumnNameTxn, long keepSealTxn
        ) {
            this.keepSealTxn = keepSealTxn;
            this.ff = ff;
            this.path = path;
            this.pathTrimTo = pathTrimTo;
            this.columnName = columnName;
            this.postingColumnNameTxn = postingColumnNameTxn;
            this.isAnyFailed = false;
            this.lastSealTxn = -1;
            try {
                if (keepSealTxn < 0) {
                    LPSZ pciFile = coverInfoFileName(path.trimTo(pathTrimTo), columnName, postingColumnNameTxn);
                    if (ff.exists(pciFile) && !ff.removeQuiet(pciFile) && ff.exists(pciFile)) {
                        isAnyFailed = true;
                    }
                }
                // A .pc name writes instance NONE and instance 0 with the same host token 0. Both share a
                // directory only after a change at table txn 0 in the default partition of a table that is not
                // partitioned (DROP INDEX, ALTER COLUMN TYPE). Instance NONE committed no rows there and sealed
                // no .pc file, so every .pc file of the token 0 belongs to instance 0. The change writes
                // <columnName>.d.0 before it queues the purge of NONE, and only the purge of instance 0, which
                // takes its .pc files too, removes it.
                isCoverDataOfInstanceZero = postingColumnNameTxn == COLUMN_NAME_TXN_NONE
                        && ff.exists(TableUtils.dFile(path.trimTo(pathTrimTo), columnName, 0));
                fileName = Misc.getThreadLocalSink();
                ff.iterateDir(path.trimTo(pathTrimTo).$(), dirEntryVisitor);
                return isAnyFailed;
            } finally {
                path.trimTo(pathTrimTo);
                this.ff = null;
                this.path = null;
                this.columnName = null;
                this.fileName = null;
            }
        }

        private void onDirEntry(long pUtf8NameZ, int type) {
            parseSealedDirEntry(pUtf8NameZ, type, fileName, columnName, postingColumnNameTxn, this);
        }
    }

    /**
     * The sealTxns of the sealed files of a posting column instance, ascending and once each after {@link #sort()}.
     */
    public static final class SealedFileTxns implements SealedFileVisitor {
        private final LongList sealTxns = new LongList();

        public void clear() {
            sealTxns.clear();
        }

        public long get(int index) {
            return sealTxns.getQuick(index);
        }

        @Override
        public void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long sealTxn) {
            add(sealTxn);
        }

        @Override
        public void onValueFile(long sealTxn) {
            add(sealTxn);
        }

        public int size() {
            return sealTxns.size();
        }

        public void sort() {
            sealTxns.sort();
        }

        private void add(long sealTxn) {
            if (sealTxns.indexOf(sealTxn) < 0) {
                sealTxns.add(sealTxn);
            }
        }
    }

    /**
     * Reusable workspace for decodeKey to avoid per-call allocations.
     */
    public static class DecodeContext implements QuietCloseable {
        long bitWidthsAddr;
        long blockDeltasAddr;
        long firstValuesAddr;
        long minDeltasAddr;
        long valueCountsAddr;
        private int blockCapacity;

        public void close() {
            if (firstValuesAddr != 0) {
                Unsafe.free(firstValuesAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                firstValuesAddr = 0;
            }
            if (minDeltasAddr != 0) {
                Unsafe.free(minDeltasAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                minDeltasAddr = 0;
            }
            if (valueCountsAddr != 0) {
                Unsafe.free(valueCountsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                valueCountsAddr = 0;
            }
            if (bitWidthsAddr != 0) {
                Unsafe.free(bitWidthsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                bitWidthsAddr = 0;
            }
            if (blockDeltasAddr != 0) {
                Unsafe.free(blockDeltasAddr, (long) BLOCK_CAPACITY * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                blockDeltasAddr = 0;
            }
            blockCapacity = 0;
        }

        public void ensureCapacity(int blockCount) {
            if (blockCount > blockCapacity) {
                int newCapacity = Math.max(blockCount, blockCapacity * 2);
                long newFirstAddr = Unsafe.malloc((long) newCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                long newMinAddr;
                try {
                    newMinAddr = Unsafe.malloc((long) newCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                } catch (Throwable e) {
                    Unsafe.free(newFirstAddr, (long) newCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                    throw e;
                }
                if (firstValuesAddr != 0) {
                    Unsafe.free(firstValuesAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                if (minDeltasAddr != 0) {
                    Unsafe.free(minDeltasAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                firstValuesAddr = newFirstAddr;
                minDeltasAddr = newMinAddr;
                long newValueCountsAddr = Unsafe.malloc((long) newCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                long newBitWidthsAddr;
                try {
                    newBitWidthsAddr = Unsafe.malloc((long) newCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                } catch (Throwable e) {
                    Unsafe.free(newValueCountsAddr, (long) newCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                    throw e;
                }
                if (valueCountsAddr != 0) {
                    Unsafe.free(valueCountsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                if (bitWidthsAddr != 0) {
                    Unsafe.free(bitWidthsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                valueCountsAddr = newValueCountsAddr;
                bitWidthsAddr = newBitWidthsAddr;
                blockCapacity = newCapacity;
            }
            if (blockDeltasAddr == 0) {
                blockDeltasAddr = Unsafe.malloc((long) BLOCK_CAPACITY * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
            }
        }
    }

    /**
     * Reusable workspace for encodeKey to avoid per-call allocations.
     */
    public static class EncodeContext implements QuietCloseable {
        // Threshold above (inclusive) which the adaptive encoder forces DELTA
        // instead of running the size-only EF-vs-DELTA race. Defaults to
        // Integer.MAX_VALUE so an EncodeContext built without a CairoConfiguration
        // (e.g. unit tests) keeps the prior pure-size behaviour. The
        // production default of 2000 is set by PostingIndexWriter when it
        // reads CairoConfiguration#getPostingIndexAdaptiveDeltaAtOrAbove.
        int adaptiveDeltaAtOrAbove = Integer.MAX_VALUE;
        long blockBitWidthsAddr;
        long blockFirstValuesAddr;
        long blockMinDeltasAddr;
        long blockValueCountsAddr;
        int deltaCapacity;
        long deltasAddr;
        long efLowMaskedAddr;
        int efLowMaskedCapacity;
        long efTrialAddr;
        long efTrialCapacity;
        // Native residuals buffer for SIMD packing (BLOCK_CAPACITY * 8 bytes)
        long nativeResidualsAddr;
        long residualsAddr;
        private int blockCapacity;
        private int residualsCapacity;

        public void setAdaptiveDeltaAtOrAbove(int threshold) {
            this.adaptiveDeltaAtOrAbove = threshold > 0 ? threshold : Integer.MAX_VALUE;
        }

        public void close() {
            if (deltasAddr != 0) {
                Unsafe.free(deltasAddr, (long) deltaCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                deltasAddr = 0;
            }
            if (blockFirstValuesAddr != 0) {
                Unsafe.free(blockFirstValuesAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                blockFirstValuesAddr = 0;
            }
            if (blockMinDeltasAddr != 0) {
                Unsafe.free(blockMinDeltasAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                blockMinDeltasAddr = 0;
            }
            if (blockValueCountsAddr != 0) {
                Unsafe.free(blockValueCountsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                blockValueCountsAddr = 0;
            }
            if (blockBitWidthsAddr != 0) {
                Unsafe.free(blockBitWidthsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                blockBitWidthsAddr = 0;
            }
            blockCapacity = 0;
            deltaCapacity = 0;
            if (efLowMaskedAddr != 0) {
                Unsafe.free(efLowMaskedAddr, (long) efLowMaskedCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                efLowMaskedAddr = 0;
                efLowMaskedCapacity = 0;
            }
            if (efTrialAddr != 0) {
                Unsafe.free(efTrialAddr, efTrialCapacity, MemoryTag.NATIVE_INDEX_READER);
                efTrialAddr = 0;
                efTrialCapacity = 0;
            }
            if (residualsAddr != 0) {
                Unsafe.free(residualsAddr, (long) residualsCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                residualsAddr = 0;
            }
            if (nativeResidualsAddr != 0) {
                Unsafe.free(nativeResidualsAddr, (long) BLOCK_CAPACITY * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                nativeResidualsAddr = 0;
            }
            residualsCapacity = 0;
        }

        public void ensureCapacity(int count) {
            if (count > deltaCapacity) {
                int newCapacity = Math.max(count, deltaCapacity * 2);
                long newAddr = Unsafe.malloc((long) newCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                if (deltasAddr != 0) {
                    Unsafe.free(deltasAddr, (long) deltaCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                deltasAddr = newAddr;
                deltaCapacity = newCapacity;
            }
            int bc = (count + BLOCK_CAPACITY - 1) / BLOCK_CAPACITY;
            if (bc > blockCapacity) {
                int newBc = Math.max(bc, blockCapacity * 2);
                long newFirstAddr = Unsafe.malloc((long) newBc * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                long newMinAddr;
                try {
                    newMinAddr = Unsafe.malloc((long) newBc * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                } catch (Throwable e) {
                    Unsafe.free(newFirstAddr, (long) newBc * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                    throw e;
                }
                if (blockFirstValuesAddr != 0) {
                    Unsafe.free(blockFirstValuesAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                if (blockMinDeltasAddr != 0) {
                    Unsafe.free(blockMinDeltasAddr, (long) blockCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                blockFirstValuesAddr = newFirstAddr;
                blockMinDeltasAddr = newMinAddr;
                long newValueCountsAddr = Unsafe.malloc((long) newBc * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                long newBitWidthsAddr;
                try {
                    newBitWidthsAddr = Unsafe.malloc((long) newBc * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                } catch (Throwable e) {
                    Unsafe.free(newValueCountsAddr, (long) newBc * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                    throw e;
                }
                if (blockValueCountsAddr != 0) {
                    Unsafe.free(blockValueCountsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                if (blockBitWidthsAddr != 0) {
                    Unsafe.free(blockBitWidthsAddr, (long) blockCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                }
                blockValueCountsAddr = newValueCountsAddr;
                blockBitWidthsAddr = newBitWidthsAddr;
                blockCapacity = newBc;
            }
            if (residualsAddr == 0) {
                residualsAddr = Unsafe.malloc((long) BLOCK_CAPACITY * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                residualsCapacity = BLOCK_CAPACITY;
            }
            if (nativeResidualsAddr == 0 && PostingIndexNative.isNativeAvailable()) {
                nativeResidualsAddr = Unsafe.malloc((long) BLOCK_CAPACITY * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
            }
            long needed = computeMaxEncodedSize(count);
            if (needed > efTrialCapacity) {
                efTrialAddr = Unsafe.realloc(efTrialAddr, efTrialCapacity, needed, MemoryTag.NATIVE_INDEX_READER);
                efTrialCapacity = needed;
            }
            if (count > efLowMaskedCapacity) {
                int newCap = Math.max(count, efLowMaskedCapacity * 2);
                efLowMaskedAddr = Unsafe.realloc(efLowMaskedAddr,
                        (long) efLowMaskedCapacity * Long.BYTES,
                        (long) newCap * Long.BYTES,
                        MemoryTag.NATIVE_INDEX_READER);
                efLowMaskedCapacity = newCap;
            }
        }
    }

    private static final class SealedDirScanner implements FindVisitor {
        private final StringSink fileName = new StringSink();
        private CharSequence columnName;
        private long postingColumnNameTxn;
        private SealedFileVisitor visitor;

        @Override
        public void onFind(long pUtf8NameZ, int type) {
            parseSealedDirEntry(pUtf8NameZ, type, fileName, columnName, postingColumnNameTxn, visitor);
        }

        void scan(FilesFacade ff, LPSZ dir, CharSequence columnName, long postingColumnNameTxn, SealedFileVisitor visitor) {
            // No visitor scans again from its callbacks, which would overwrite the scan in progress
            assert this.visitor == null : "nested sealed file scan";
            this.columnName = columnName;
            this.postingColumnNameTxn = postingColumnNameTxn;
            this.visitor = visitor;
            try {
                ff.iterateDir(dir, this);
            } finally {
                this.columnName = null;
                this.visitor = null;
            }
        }
    }
}
