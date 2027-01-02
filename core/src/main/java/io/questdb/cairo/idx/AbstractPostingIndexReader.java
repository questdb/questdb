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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.vm.api.MemoryMR;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectIntList;
import io.questdb.std.BinarySequence;
import io.questdb.std.DirectBinarySequence;
import io.questdb.std.DirectBitSet;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceArray;

public abstract class AbstractPostingIndexReader implements IndexReader {
    /**
     * Metadata explicitly requires conservative adaptive rejection without cursor traversal.
     */
    public static final long ESTIMATE_REJECT = -1;
    // Stands for where a block is that cannot be there.
    private static final long DAMAGED_BLOCK = -1;
    private static final long ORDINALS_UNRANKED = Long.MIN_VALUE;
    // Number of consecutive values decoded per FSST decompressBlock0 call.
    // The block as a whole is symbol-table-trained once (imported on first
    // access), then chunks are decoded on demand as the cursor walks the
    // block's ordinals. Bounds the anonymous-heap decode scratch to
    // FSST_DECODE_CHUNK_SIZE * worstCaseValueSize regardless of total block
    // size -- the previous "decompress whole block" path sized dstCap to
    // 4 * totalCompressed, which on a multi-GiB sealed block ran the
    // process out of RSS budget before a single value could be served.
    private static final int FSST_DECODE_CHUNK_SIZE = 256;
    protected static final String INDEX_CORRUPT = "posting index is corrupt";
    private static final Log LOG = LogFactory.getLog(AbstractPostingIndexReader.class);
    private static final ThreadLocal<FrozenBaseOrdinalObserver> TEST_FROZEN_BASE_ORDINAL_OBSERVER = new ThreadLocal<>();
    protected final PostingIndexChainEntry.Snapshot entryScratch = new PostingIndexChainEntry.Snapshot();
    protected final PostingGenLookup genLookup = new PostingGenLookup();
    // Reusable ascending-gen-order scratch for populateCacheForKey's metadata-only
    // cache warm. Owned by the reader's operating thread (same single-owner discipline
    // as the cursors); cleared at the start of every populateCacheForKey call.
    private final LongList cacheBuilderEntries = new LongList();
    protected final PostingIndexChainHeader.Snapshot headerScratch = new PostingIndexChainHeader.Snapshot();
    // Reader-scoped memo of every sparse gen's per-slot sidecar prefix sum.
    // Shared by all pooled cursors of this reader, so it is built at most once
    // per (gen, snapshot) and read O(1) thereafter. Version-guarded on
    // genLookup.getCacheVersion(); see SparseGenSidecarPrefixSum.
    protected final SparseGenSidecarPrefixSum sidecarPrefixSum = new SparseGenSidecarPrefixSum();
    protected final MemoryCMR infoMem = Vm.getCMRInstance();
    protected final MemoryMR keyMem = Vm.getCMRInstance();
    protected final Path sidecarBasePath = new Path();
    protected final IntList sidecarColumnIndices = new IntList();
    protected final IntList sidecarColumnTypes = new IntList();
    protected final LongList sidecarCovTs = new LongList();
    // Per-cover-column file extents picked from the chain entry. Slot c is
    // the writer's published append offset in .pc{c}.<...>.<sealTxn> at the
    // moment the picked entry was (re)published. Sized by openSidecarFilesIfPresent
    // to coverCount; refreshed on each readIndexMetadataFromChain() success.
    protected final LongList sidecarFileEndOffsets = new LongList();
    protected final ObjList<MemoryMR> sidecarMems = new ObjList<>();
    protected final MemoryMR valueMem = Vm.getCMRInstance();
    protected long columnTop;
    protected int coverCount;
    protected boolean hasVarCoverColumns;
    protected boolean[] coveredAvailable;
    // Highest row id the picked chain entry's index data covers
    // (V2_ENTRY_OFFSET_MAX_VALUE). Cursor reads must not surface row ids
    // beyond this value: the writer can leave dirty entries in .pv past
    // the chain's tracked maxValue (e.g. after an O3 split shrinks the
    // partition before the next reseal evicts them).
    // readIndexMetadataFromChain() refreshes this field on each success;
    // -1 indicates the picker has no visible chain entry, in which case
    // the cursor degrades to the empty path and ignores entryMaxValue.
    protected long entryMaxValue = -1L;
    protected int genCount;
    protected int keyCount;
    protected RecordMetadata metadata;
    // Last successfully observed seqlock value of the chain header's active
    // page. Used by reloadConditionally to detect any publish (appendNewEntry
    // or extendHead — both republish the header) and skip the picker walk
    // when nothing has changed since our last read.
    private long chainSequence;
    private MillisecondClock clock;
    private long columnTxn;
    private ColumnVersionReader columnVersionReader;
    private @Nullable LongList coveredColumnNameTxnsOverride;
    private FilesFacade ff;
    // While true, reloadConditionally() is a no-op. Set by the parallel-decode
    // pipeline for the duration that async worker cursors hold raw page
    // addresses into valueMem / sidecar mappings, so a concurrent writer's
    // publish cannot trigger a remap (free+mmap / changeSize / sidecar
    // close+resize) that would invalidate those in-flight addresses.
    private boolean frozen = false;
    // Byte offset of the entry currently driving this reader's snapshot
    // (V2_NO_HEAD if the chain is empty / no visible entry).
    private long headEntryOffset = PostingIndexUtils.V2_NO_HEAD;
    private CharSequence indexColumnName;
    private int keyCountIncludingNulls;
    // Pin value used at the most recent successful pick. reloadConditionally
    // compares against pinnedTableTxn to force a re-pick on pin change even
    // when the chain seqlock has not advanced.
    private long lastPickedPinnedTxn = Long.MIN_VALUE;
    // Id of the thread that last checked a cursor out of this reader; see
    // isOperatingThread() / stampOperatingThread().
    private long operatingThreadId = -1L;
    private long partitionTimestamp;
    private long partitionTxn;
    // Strict-pin: the table txn this reader is pinned at via the scoreboard.
    // Picker selects the entry with the largest {@code txnAtSeal <= pinnedTableTxn};
    // computeVisibleGenCount trims the head entry's visible genCount to slots
    // with {@code slot.TXN_AT_SEAL <= pinnedTableTxn}. Default Long.MAX_VALUE
    // is "unpinned"; production callers replace it via setPinnedTableTxn.
    private long pinnedTableTxn = Long.MAX_VALUE;
    private long spinLockTimeoutMs;
    private long valueFileTxn;
    private long valueMemSize = -1;

    @Override
    public void close() {
        sidecarPrefixSum.clear();
        Misc.free(genLookup);
        Misc.free(infoMem);
        Misc.free(keyMem);
        Misc.free(valueMem);
        closeSidecarMems();
        Misc.free(sidecarBasePath);
        keyCount = 0;
        keyCountIncludingNulls = 0;
        genCount = 0;
        coverCount = 0;
        hasVarCoverColumns = false;
        valueMemSize = -1;
        chainSequence = 0;
        entryMaxValue = -1L;
        headEntryOffset = PostingIndexUtils.V2_NO_HEAD;
        pinnedTableTxn = Long.MAX_VALUE;
        lastPickedPinnedTxn = Long.MIN_VALUE;
        coveredColumnNameTxnsOverride = null;
    }

    @Override
    public int collectDistinctKeys(DirectBitSet foundKeys) {
        if (entryMaxValue >= 0) {
            // The key-directory fast path can only tell that a key has encoded
            // row ids somewhere in .pv; it cannot tell whether all of them sit
            // past the picked chain entry's MAX_VALUE. Use the ranged scanner
            // so full-partition DISTINCT observes the same clamp as cursors.
            return collectDistinctKeysInRange(foundKeys, 0, Long.MAX_VALUE);
        }
        int newlyFound = collectColumnTopNullKey(foundKeys, 0, Long.MAX_VALUE);
        if (genCount == 0 || keyCount == 0) {
            return newlyFound;
        }
        for (int g = 0; g < genCount; g++) {
            int genKeyCount = genLookup.getGenKeyCount(g);
            long genFileOffset = genLookup.getGenFileOffset(g);
            if (genKeyCount >= 0) {
                newlyFound += collectDenseGenKeys(genFileOffset, genKeyCount, foundKeys);
            } else {
                newlyFound += collectSparseGenKeys(genFileOffset, -genKeyCount, foundKeys);
            }
        }
        return newlyFound;
    }

    @Override
    public int collectDistinctKeysInRange(DirectBitSet foundKeys, long rowLo, long rowHi) {
        return collectDistinctKeysInRange(foundKeys, 0, Integer.MAX_VALUE, rowLo, rowHi);
    }

    /**
     * As {@link #collectDistinctKeysInRange(DirectBitSet, long, long)}, for the keys from {@code keyLo} to below
     * {@code keyHi} alone, the first of which is bit 0 of {@code foundKeys}. Several threads, each with a set of its own,
     * may read the index at once while nobody reloads it.
     */
    public int collectDistinctKeysInRange(DirectBitSet foundKeys, int keyLo, int keyHi, long rowLo, long rowHi) {
        // The rows below the column top read as NULL whatever the chain entry covers, as in getCursor
        int newlyFound = keyLo == 0 && keyHi > 0 ? collectColumnTopNullKey(foundKeys, rowLo, rowHi) : 0;
        if (genCount == 0 || keyCount == 0) {
            return newlyFound;
        }
        // Clamp rowHi to the picked chain entry's MAX_VALUE for the same
        // reason PostingIndexFwdReader#getCursor does: dirty (key, rowId)
        // pairs in .pv past the entry's coverage must not surface as
        // keys "present in range".
        if (entryMaxValue >= 0 && rowHi > entryMaxValue) {
            rowHi = entryMaxValue;
        }
        if (rowHi < rowLo) {
            return newlyFound;
        }
        for (int g = 0; g < genCount; g++) {
            int genKeyCount = genLookup.getGenKeyCount(g);
            long genFileOffset = genLookup.getGenFileOffset(g);
            if (genKeyCount >= 0) {
                newlyFound += scanDenseGenForRange(genFileOffset, genKeyCount, foundKeys, keyLo, keyHi, rowLo, rowHi);
            } else {
                newlyFound += scanSparseGenForRange(genFileOffset, -genKeyCount, foundKeys, keyLo, keyHi, rowLo, rowHi);
            }
        }
        return newlyFound;
    }

    @Override
    public long getColumnTop() {
        return columnTop;
    }

    @Override
    public long getColumnTxn() {
        return columnTxn;
    }

    /**
     * Highest row id the picked chain entry's index data covers (its
     * {@code V2_ENTRY_OFFSET_MAX_VALUE}), or {@code -1} when the picker has no
     * visible chain entry (empty partition / not yet visible at our pin). This
     * is the inclusive clamp {@link #getCursor}/{@code getDetachedCursor} fold
     * into a cursor's upper bound ({@code min(callerMax, entryMaxValue)} when
     * {@code >= 0}); the covered-frame dispatcher reads it to pass
     * {@link #selectKthMatch} the IDENTICAL {@code maxValueClamped} the cursor
     * (and its {@code size()}) used, so the O(genCount) frame metadata matches
     * the traverse byte for byte.
     */
    public long getEntryMaxValue() {
        return entryMaxValue;
    }

    /**
     * O(genCount) covered-frame metadata primitive: the EXACT number of {@code key}'s
     * matching postings within {@code [minValue, maxValueClamped]} — the SAME count the
     * forward cursor reaches at natural exhaustion over that clamped range, WITHOUT the
     * O(rows) traverse. It is the companion to {@link #selectKthMatch}: it walks gens in
     * forward (cursor) order applying the IDENTICAL per-gen EXACT coverage predicate
     * (true first/last posting read directly via {@code select*KthValue}, not the slack
     * max bound {@code size()} uses), summing the per-gen counts of fully-covered gens
     * and skipping ALL_DIRTY gens.
     * <p>
     * FLAT, DELTA, and newly ranked EF blobs share one exact clipped-ordinal calculation.
     * A genuinely clipped legacy unranked EF blob returns {@link Numbers#LONG_NULL}; reading
     * remains correct through the ordinary cursor, but bounded exact rank cannot be recovered
     * from that legacy prefix without a cardinality-scaled high-vector scan.
     * <p>
     * Unlike {@code coveringCursor.size()}, this does NOT false-bail when the encoding's
     * slack max upper bound straddles {@code maxValueClamped} while the true max is within
     * it (the common freshly-resealed partition, where {@code entryMaxValue} is the genuine
     * last row id) — that is the case the covered dispatcher must keep on the cheap path.
     *
     * @param key             column key (>= 0); null-prefix handled when {@code key == 0 && columnTop > 0}
     * @param minValue        inclusive lower bound of the cursor's range
     * @param nullMaxValue    UNCLAMPED inclusive caller max; bounds ONLY the implicit-null prefix
     *                        ({@code nullCount = min(columnTop, nullMaxValue + 1)}), mirroring the
     *                        cursor's {@code NullCursor} — implicit nulls are independent of the
     *                        index and clamped by {@code columnTop} only, NOT by {@code entryMaxValue}
     * @param maxValueClamped inclusive upper bound for the GEN walk, already clamped to {@code entryMaxValue}
     * @return the exact clamped match count, or {@link Numbers#LONG_NULL} to signal "fall back to traverse"
     */
    public long countMatchesClamped(int key, long minValue, long nullMaxValue, long maxValueClamped) {
        if (key < 0) {
            return Numbers.LONG_NULL;
        }

        long total = 0;

        // Null prefix: synthetic contiguous null row ids the cursor emits for key 0
        // before any posting (mirrors selectKthMatch / NullCursor). The implicit
        // nulls are independent of the index, so the cursor (getCursor / NullCursor)
        // bounds them by the UNCLAMPED caller max and columnTop only:
        // nullCount = min(columnTop, nullMaxValue + 1) — NOT maxValueClamped, which
        // would under-count when entryMaxValue < columnTop. Matches are those at/after minValue.
        if (key == 0 && columnTop > 0 && minValue < columnTop) {
            long nullCount = Math.min(columnTop, nullMaxValue == Long.MAX_VALUE ? Long.MAX_VALUE : nullMaxValue + 1);
            total += Math.max(0L, nullCount - minValue);
        }

        if (key >= keyCount || keyCount == 0 || genCount == 0 || maxValueClamped < minValue) {
            // Only the null prefix is addressable for a key past keyCount; if the key
            // had real postings the cursor would visit gens, so a key past keyCount with
            // no null prefix contributes nothing — total is exact (possibly 0).
            return total;
        }

        // Every execution primitive uses the same per-generation clipped ordinal pair. FLAT
        // and DELTA resolve it by bounded random access; ranked EF uses its fixed-stride trailer.
        // Legacy unranked EF deliberately returns the sentinel for a genuine clip.
        for (int g = 0; g < genCount; g++) {
            final int genKeyCount = genLookup.getGenKeyCount(g);
            if (genKeyCount < 0 && genLookup.notContainKey(valueMem, g, key)) {
                continue;
            }
            final long ordinals = clippedOrdinals(key, g, genKeyCount, minValue, maxValueClamped);
            if (ordinals == ORDINALS_UNRANKED) {
                return Numbers.LONG_NULL;
            }
            total += ordinalHi(ordinals) - ordinalLo(ordinals);
        }
        return total;
    }

    /**
     * Returns an exact metadata-only estimate of {@code key}'s postings in the requested range.
     * Dense and sparse FLAT/DELTA use bounded random access, while ranked Elias-Fano uses persisted
     * fixed-stride checkpoints. A genuinely clipped legacy unranked EF blob returns
     * {@link #ESTIMATE_REJECT}, requiring conservative adaptive rejection without cursor traversal.
     * The generation count has the format-level {@link PostingIndexUtils#MAX_GEN_COUNT} bound.
     *
     * @param key             column key (>= 0)
     * @param minValue        inclusive lower bound
     * @param nullMaxValue    unclamped inclusive caller max for the implicit-null prefix
     * @param maxValueClamped inclusive posting upper bound, clamped to {@link #getEntryMaxValue()}
     * @return an exact count or conservative upper bound; {@link Numbers#LONG_NULL} for an invalid key
     */
    public long estimateMatchesClamped(int key, long minValue, long nullMaxValue, long maxValueClamped) {
        if (key < 0) {
            return Numbers.LONG_NULL;
        }

        long total = 0;
        if (key == 0 && columnTop > 0 && minValue < columnTop) {
            long nullCount = Math.min(columnTop, nullMaxValue == Long.MAX_VALUE ? Long.MAX_VALUE : nullMaxValue + 1);
            total = Math.max(0L, nullCount - minValue);
        }
        if (key >= keyCount || keyCount == 0 || genCount == 0 || maxValueClamped < minValue) {
            return total;
        }

        for (int g = 0; g < genCount; g++) {
            final int genKeyCount = genLookup.getGenKeyCount(g);
            if (genKeyCount < 0 && genLookup.notContainKey(valueMem, g, key)) {
                continue;
            }
            final long ordinals = clippedOrdinals(key, g, genKeyCount, minValue, maxValueClamped);
            if (ordinals == ORDINALS_UNRANKED) {
                // Legacy EF contains no bounded rank metadata. A genuine clip rejects adaptive
                // admission directly: returning LONG_NULL here would invoke the generic capped
                // row cursor and make the legacy exception look like an ordinary unknown path.
                return ESTIMATE_REJECT;
            }
            total += ordinalHi(ordinals) - ordinalLo(ordinals);
        }
        return total;
    }

    /**
     * As {@link #getDetachedCursor(int, long, long, int[])}, through {@code reused}, unless null: a cursor that this
     * reader returned here and that nobody reads any more. The caller closes it when it returns another one.
     */
    public abstract CoveringRowCursor getDetachedCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns, @Nullable CoveringRowCursor reused);

    /**
     * Single-row specialization of {@link #getDetachedCursor(int, long, long, int[], CoveringRowCursor)} for callers
     * that read only the first (newest on a backward reader) matching row of {@code key}.
     */
    public CoveringRowCursor getDetachedLastCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns, @Nullable CoveringRowCursor reused) {
        return getDetachedCursor(key, minValue, maxValue, requiredCoverColumns, reused);
    }

    /**
     * O(genCount) covered-frame metadata primitive: returns the absolute row id of the
     * 0-based {@code k}-th matching posting of {@code key} within {@code [minValue, maxValueClamped]},
     * WITHOUT the O(rows) cursor traverse. {@code maxValueClamped} is the SAME inclusive clamp
     * the cursor applies ({@code min(callerHi - 1, entryMaxValue)}); callers pass it pre-computed.
     * <p>
     * Equivalence contract: the returned row id is IDENTICAL to the one the forward cursor's
     * {@code next()} yields at iteration position {@code k} over the same clamped range. Estimation,
     * counting, and selection share the same lower/upper per-generation ordinals. FLAT uses packed
     * random access, DELTA decodes at most one fixed-capacity boundary block, and ranked EF seeks
     * from a fixed-stride checkpoint.
     * <p>
     * Returns {@link Numbers#LONG_NULL} for a genuinely clipped legacy unranked EF blob or when
     * {@code k} is out of range for the clamped match set. It never returns a wrong row id.
     * Never returns a wrong row id. Asserts {@code minValue <= result <= maxValueClamped} on success.
     *
     * @param key             column key (>= 0); null-prefix handled when {@code key == 0 && columnTop > 0}
     * @param minValue        inclusive lower bound of the cursor's range
     * @param nullMaxValue    UNCLAMPED inclusive caller max; bounds ONLY the implicit-null prefix
     *                        ({@code nullCount = min(columnTop, nullMaxValue + 1)}), mirroring the
     *                        cursor's {@code NullCursor} — implicit nulls are independent of the
     *                        index and clamped by {@code columnTop} only, NOT by {@code entryMaxValue}
     * @param maxValueClamped inclusive upper bound for the GEN walk, already clamped to {@code entryMaxValue}
     * @param k               0-based match ordinal within the clamped range
     * @return the absolute row id, or {@link Numbers#LONG_NULL} to signal "fall back to traverse"
     */
    public long selectKthMatch(int key, long minValue, long nullMaxValue, long maxValueClamped, long k) {
        if (key < 0 || k < 0) {
            return Numbers.LONG_NULL;
        }

        long acc = 0;

        // Null prefix: when the requested key is 0 and the column has a null
        // (columnTop) prefix, rows [minValue .. nullCount - 1] are synthetic
        // contiguous null row ids the cursor emits BEFORE any index posting,
        // exactly mirroring NullCursor.hasNext()/getCursor's nullCount =
        // min(columnTop, callerHi). Implicit nulls are independent of the index,
        // so the bound is the UNCLAMPED caller max (columnTop only), NOT
        // maxValueClamped: nullCount = min(columnTop, nullMaxValue + 1). A null row
        // can therefore exceed maxValueClamped (when entryMaxValue < columnTop), so
        // the result is asserted against nullMaxValue, the bound that actually clamps it.
        if (key == 0 && columnTop > 0 && minValue < columnTop) {
            long nullCount = Math.min(columnTop, nullMaxValue == Long.MAX_VALUE ? Long.MAX_VALUE : nullMaxValue + 1);
            long nullMatches = Math.max(0L, nullCount - minValue);
            if (k < nullMatches) {
                long result = minValue + k;
                assert result >= minValue && result <= nullMaxValue;
                return result;
            }
            acc = nullMatches;
        }

        if (key >= keyCount || keyCount == 0 || genCount == 0 || maxValueClamped < minValue) {
            // Only the independently bounded null prefix can contribute without a posting walk.
            return Numbers.LONG_NULL;
        }

        // Forward gen walk (cursor order). The identical clipped ordinal pair used by count and
        // estimation determines both this gen's contribution and the original per-gen ordinal.
        for (int g = 0; g < genCount; g++) {
            final int genKeyCount = genLookup.getGenKeyCount(g);
            if (genKeyCount < 0 && genLookup.notContainKey(valueMem, g, key)) {
                continue;
            }
            final long ordinals = clippedOrdinals(key, g, genKeyCount, minValue, maxValueClamped);
            if (ordinals == ORDINALS_UNRANKED) {
                return Numbers.LONG_NULL;
            }
            final int ordinalLo = ordinalLo(ordinals);
            final int count = ordinalHi(ordinals) - ordinalLo;
            if (acc + count > k) {
                final int ordinal = ordinalLo + (int) (k - acc);
                final long result = selectGenerationOrdinal(key, g, genKeyCount, ordinal);
                assert result == Numbers.LONG_NULL || (result >= minValue && result <= maxValueClamped)
                        : "selectKthMatch out of range: result=" + result + " min=" + minValue + " clamp=" + maxValueClamped;
                return result;
            }
            acc += count;
        }
        // k is past the end of the clamped match set.
        return Numbers.LONG_NULL;
    }

    @Override
    public long getKeyBaseAddress() {
        return keyMem.addressOf(0);
    }

    @Override
    public int getKeyCount() {
        return keyCountIncludingNulls;
    }

    /**
     * O(genCount) covered-frame metadata primitive: pre-populates the per-reader genLookup
     * cache for {@code key} IDENTICALLY to the cursor traverse's
     * {@code genLookup.putCacheEntries(key, builderEntries)} at natural exhaustion, but via a
     * metadata-only gen walk (no O(rows) decode). After this call a same-key cursor over this
     * reader replays the cache instead of re-walking the SBBF/prefix-sum path, exactly as if a
     * full traverse had warmed it.
     * <p>
     * The cache only ever holds sparse-gen hits, so this is gated on a layout with at
     * least one sparse gen ({@code anySparseGen}); an all-dense layout (incl. single-gen-dense)
     * never touches the cache, and dense gens are never cached. The entry list is emitted in
     * ascending gen order — the canonical form: the forward traverse commits ascending, and the
     * backward traverse builds descending then {@code reverse()}s, so both converge on ascending.
     * <p>
     * Byte-for-byte equivalent to the traverse: it applies the SAME per-gen predicates the
     * traverse's {@code advanceTo*RelevantGen} applies — gen-key-range, SBBF {@code notContainKey},
     * and {@code start != end} (the key is genuinely present in the sparse gen) — and packs the
     * SAME {@code packCacheEntry(gen, start)} values. {@code putCacheEntries} itself is idempotent and
     * budget-guarded, so a redundant call (or one over budget) is a safe no-op.
     *
     * @param key column key (>= 0)
     */
    public void populateCacheForKey(int key) {
        if (key < 0 || !genLookup.anySparseGen()) {
            return;
        }
        final FrozenBaseOrdinalObserver observer = TEST_FROZEN_BASE_ORDINAL_OBSERVER.get();
        // Capture the compiling/producer thread's test observer into the reader instance shared with frozen
        // workers. Assign null too, so a reused reader cannot retain an observer after the test seam clears.
        sidecarPrefixSum.setFrozenBaseOrdinalObserver(observer);
        populateCacheForKeyInternal(key);
    }

    private void populateCacheForKeyInternal(int key) {
        if (key < 0 || !genLookup.anySparseGen()) {
            return;
        }
        cacheBuilderEntries.clear();
        for (int g = 0; g < genCount; g++) {
            if (genLookup.getGenKeyCount(g) >= 0) {
                continue; // dense gen — never cached
            }
            if (key < genLookup.getGenMinKey(g) || key > genLookup.getGenMaxKey(g)) {
                continue;
            }
            if (genLookup.notContainKey(valueMem, g, key)) {
                continue;
            }
            long prefixSumAddr = valueMem.addressOf(genLookup.getGenPrefixSumOffset(g, valueMem));
            int minKey = genLookup.getGenMinKey(g);
            int start = Unsafe.getInt(prefixSumAddr + (long) (key - minKey) * Integer.BYTES);
            int end = Unsafe.getInt(prefixSumAddr + (long) (key - minKey + 1) * Integer.BYTES);
            // EXACT traverse predicate: the cursor's loadSparseGenByPrefixSum (and
            // selectSparseKeyCount) record an entry for the key iff start != end. counts[start] > 0
            // is NOT equivalent: for a key in [minKey, maxKey] but ABSENT from this gen (an SBBF
            // false-positive that reaches here) start == end, yet counts[start] is the NEXT active
            // key's count (> 0) — caching a spurious entry that points at a different key's postings.
            if (start == end) {
                continue;
            }
            cacheBuilderEntries.add(PostingGenLookup.packCacheEntry(g, start));
            if (coverCount > 0) {
                // Prime the sidecar prefix-sum memo for this gen NOW: single-threaded and
                // BEFORE the covering pipeline freezes the reader and dispatches workers.
                // The frozen worker's loadSparseGen{Direct,ByPrefixSum} calls baseOrdinal for
                // exactly these cached gens; without priming it would lazily build this
                // reader-shared row from N threads (the C1 data race). Derive countsBase the
                // SAME way loadSparseGenDirect does: genAddr + activeKeyCount per-slot counts.
                final int activeKeyCount = -genLookup.getGenKeyCount(g);
                final long genAddr = valueMem.addressOf(genLookup.getGenFileOffset(g));
                final long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;
                sidecarPrefixSum.prime(genLookup.getCacheVersion(), genCount, g, start, countsBase, activeKeyCount);
            }
        }
        genLookup.putCacheEntries(key, cacheBuilderEntries);
    }

    @Override
    public long getKeyMemorySize() {
        return keyMem.size();
    }

    @Override
    public long getMaxValue() {
        return entryMaxValue;
    }

    @Override
    public long getPartitionTxn() {
        return partitionTxn;
    }

    @Override
    public long getValueBaseAddress() {
        return valueMem.addressOf(0);
    }

    @Override
    public int getValueBlockCapacity() {
        return 0;
    }

    @Override
    public long getValueMemorySize() {
        return valueMem.size();
    }

    @Override
    public boolean isCoveringFrameMaterializationRequired() {
        return false;
    }

    @Override
    public boolean isOpen() {
        return keyMem.getFd() != -1;
    }

    /**
     * A {@code null} columnVersionReader names covering sidecars with {@link TableUtils#COLUMN_NAME_TXN_NONE}, as a
     * self-contained index bundle does.
     */
    @Override
    public void of(
            CairoConfiguration configuration,
            @Transient Path path,
            CharSequence columnName,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            RecordMetadata metadata,
            ColumnVersionReader columnVersionReader,
            long partitionTimestamp
    ) {
        this.columnTop = columnTop;
        this.columnTxn = columnNameTxn;
        this.partitionTxn = partitionTxn;
        this.metadata = metadata;
        this.columnVersionReader = columnVersionReader;
        this.partitionTimestamp = partitionTimestamp;
        this.spinLockTimeoutMs = configuration.getSpinLockTimeout();
        this.clock = configuration.getMillisecondClock();
        this.ff = configuration.getFilesFacade();
        this.indexColumnName = columnName;
        this.sidecarBasePath.of(path);
        // Self-healing freeze reset: re-initialising a pooled reader always starts it
        // unfrozen, so a reused reader can never inherit a stale freeze if a prior query's
        // reset()/setFrozen(false) was skipped (a permanently-frozen reader would silently
        // no-op reloadConditionally() and miss writer republishes). genLookup.reopen()
        // clears the mirrored genLookup freeze. See setFrozen().
        this.frozen = false;
        genLookup.reopen();
        final int pLen = path.size();

        try {
            LPSZ keyFile = PostingIndexUtils.keyFileName(path, columnName, columnNameTxn);
            long keyFileSize = ff.length(keyFile);
            if (keyFileSize >= 0 && keyFileSize < PostingIndexUtils.KEY_FILE_RESERVED) {
                throw CairoException.critical(0)
                        .put("posting index key file too short [expected>=")
                        .put(PostingIndexUtils.KEY_FILE_RESERVED)
                        .put(", actual=").put(keyFileSize)
                        .put(", path=").put(keyFile).put(']');
            }
            // Map the entire key file. v2 chain entries live past the
            // reserved header region (>= KEY_FILE_RESERVED) so the mapping
            // must cover the file's current length, not just the header.
            keyMem.of(
                    ff,
                    keyFile,
                    ff.getMapPageSize(),
                    -1,
                    MemoryTag.MMAP_INDEX_READER,
                    CairoConfiguration.O_NONE,
                    -1
            );

            // Discover coverCount from .pci before reading the chain entry
            // — the entry's cover end-offset footer length is sized by
            // coverCount, and PostingIndexChainPicker.pick() needs it to
            // populate the snapshot's coverFileEndOffsets list.
            openSidecarFilesIfPresent(path.trimTo(pLen), columnName, columnNameTxn);

            readIndexMetadataFromChain();

            if (headEntryOffset == PostingIndexUtils.V2_NO_HEAD || valueMemSize <= 0) {
                // Chain is empty or not yet visible at our pin. Skip mapping
                // the value file — readers will treat the partition as empty.
                // A subsequent reloadConditionally() will lazily map .pv if
                // the writer publishes an entry while we're open.
                return;
            }

            mapValueMem(path.trimTo(pLen), columnName, columnNameTxn);
        } catch (Throwable e) {
            close();
            throw e;
        } finally {
            path.trimTo(pLen);
        }
    }

    @Override
    public void prepareForFreeze(int key, int[] requiredCoverColumns) {
        if (frozen) {
            return;
        }
        if (requiredCoverColumns != null && coverCount > 0 && !allRequiredSidecarsOpen(requiredCoverColumns)) {
            openRequiredSidecars(requiredCoverColumns);
        }
        if (coverCount > 0 && genLookup.anySparseGen()) {
            sidecarPrefixSum.prepareForFreeze(genLookup.getCacheVersion(), genCount, TEST_FROZEN_BASE_ORDINAL_OBSERVER.get());
        }
        if (key >= 0
                && genLookup.anySparseGen()
                && genLookup.cacheLookup(key) == PostingGenLookup.CACHE_NOT_PRESENT) {
            populateCacheForKeyInternal(key);
        }
    }

    @Override
    public void reloadConditionally() {
        if (frozen) {
            // Parallel decode in progress: in-flight worker cursors hold raw
            // page addresses into valueMem / sidecar mappings. Suppress the
            // entire reload (seqlock read, picker walk, and any remap) so those
            // mmaps stay stable until the pipeline clears the freeze. This also
            // makes reloadConditionally() calls nested inside getCursor /
            // getDetachedCursor / warmForKeys no-ops while frozen, which is
            // intended.
            return;
        }
        // Cheap pre-check: peek at the header's seqlock. If the writer
        // hasn't republished since our last pick, nothing to do. The
        // sequence advances on every publish — both appendNewEntry (new
        // chain entry) and extendHead (in-place head mutation for sparse
        // gens) — so this gate covers both update paths.
        Unsafe.loadFence();
        if (!PostingIndexChainHeader.readUnderSeqlock(keyMem, headerScratch)) {
            // Header was unreadable this attempt; the next reload will try
            // again. We keep the existing snapshot in the meantime.
            return;
        }
        // A pin change can move the picker to a different entry even when
        // the chain hasn't been republished.
        boolean chainAdvanced = headerScratch.sequence != chainSequence;
        boolean pinChanged = lastPickedPinnedTxn != pinnedTableTxn;
        if (!chainAdvanced && !pinChanged) {
            return;
        }

        // File can only have grown when the chain advanced.
        if (chainAdvanced && ff != null) {
            long fd = keyMem.getFd();
            if (fd > 0) {
                long fileLen = ff.length(fd);
                if (fileLen > 0 && fileLen > keyMem.size()) {
                    keyMem.extend(fileLen);
                }
            }
        }

        long prevValueMemSize = valueMemSize;
        long prevValueFileTxn = valueFileTxn;
        readIndexMetadataFromChain();
        if (valueMemSize <= 0) {
            return;
        }
        boolean sealTxnAdvanced = valueFileTxn != prevValueFileTxn;
        if (sealTxnAdvanced || valueMem.size() == 0) {
            // sealTxn advanced (new .pv.{N} filename) or .pv was never opened
            // because the chain was previously empty. Close and reopen
            // against the new path / size.
            Misc.free(valueMem);
            mapValueMem(sidecarBasePath, indexColumnName, columnTxn);
        } else if (valueMemSize != prevValueMemSize) {
            // Same .pv file, just grew or shrank in place. extendHead reuses
            // the head entry but advances valueMemSize, so we must resize
            // valueMem here even though headEntryOffset is unchanged.
            ((MemoryCMR) this.valueMem).changeSize(valueMemSize);
        }
        // sealTxn advance: the new sealTxn names different .pcN files
        // (sealTxn is part of coverDataFileName), so drop the mappings.
        // The next covering read maps the new files, and grows the mappings
        // of files that a gen flush extended under the same sealTxn, see
        // ensureSidecarOpen(): only a read of a column looks at its file.
        if (sealTxnAdvanced) {
            for (int c = 0, n = sidecarMems.size(); c < n; c++) {
                Misc.free(sidecarMems.getQuick(c));
            }
        }
    }

    /**
     * While frozen, {@link #reloadConditionally()} is a no-op so the value /
     * sidecar mmaps stay stable for in-flight worker cursors that hold raw page
     * addresses into them. The parallel-decode pipeline sets this around the
     * window in which it dispatches async decode work and clears it once all
     * worker cursors have finished.
     * <p>
     * {@code frozen} (and the warm-pass state it guards: the genLookup cache,
     * {@code coveredAvailable}, the pre-extended mmaps) is a plain field. Visibility to
     * worker threads relies entirely on the dispatch sequence's release/acquire: the
     * freeze and all warm writes happen-before the {@code pubSeq.done(cursor)} publish on
     * the single dispatch thread, and a worker observes them after its {@code Sequence}
     * dequeue. Any future handoff of a covered reader to a worker through a channel OTHER
     * than the reduce/collect sequences would have no happens-before and must add its own
     * fence (or make this field volatile).
     */
    @Override
    public void setFrozen(boolean frozen) {
        this.frozen = frozen;
        // Defence-in-depth for parallel decode: while frozen, no cursor may mutate the shared
        // genLookup cache (workers run concurrently against this one reader). putCacheEntries
        // asserts on a frozen write so any future regression of the read-only-worker invariant
        // fails loud in tests rather than racing.
        genLookup.setFrozen(frozen);
    }

    @Override
    public boolean isFrozen() {
        return frozen;
    }

    @TestOnly
    public static void clearFrozenBaseOrdinalObserverForTesting() {
        TEST_FROZEN_BASE_ORDINAL_OBSERVER.remove();
    }

    @TestOnly
    public long getSidecarMemoRowBytesForTesting() {
        return sidecarPrefixSum.rowBytesRetained();
    }

    @TestOnly
    public boolean isSidecarGenFullPrefixForTesting(int gen) {
        return sidecarPrefixSum.isFullPrefix(gen);
    }

    /**
     * True iff the sparse-gen sidecar prefix-sum memo has a built row for {@code gen}. Exposed so a
     * test can assert {@link #populateCacheForKey} primes the memo single-threaded before the freeze
     * (the C1 parallel-decode invariant): a covered sparse gen that a frozen worker will decode must
     * be primed here, otherwise the worker would build the memo lazily and race.
     */
    @TestOnly
    public boolean isSidecarGenPrimedForTesting(int gen) {
        return sidecarPrefixSum.isPrimed(gen);
    }

    @TestOnly
    public void setGenLookupCacheBudget(long budget) {
        genLookup.setCacheMemoryBudget(budget);
    }

    @TestOnly
    public static void setFrozenBaseOrdinalObserverForTesting(FrozenBaseOrdinalObserver observer) {
        TEST_FROZEN_BASE_ORDINAL_OBSERVER.set(observer);
    }

    @Override
    public void setPinnedTableTxn(long pinnedTableTxn) {
        this.pinnedTableTxn = pinnedTableTxn;
    }

    void setCoveredColumnNameTxnsOverride(@Nullable LongList coveredColumnNameTxnsOverride) {
        this.coveredColumnNameTxnsOverride = coveredColumnNameTxnsOverride;
    }

    private static boolean deltaKeyHasValueInRange(long baseAddr, long encodedOffset, long rowLo, long rowHi) {
        int firstWord = Unsafe.getInt(baseAddr + encodedOffset);
        if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
            return efKeyHasValueInRange(baseAddr, encodedOffset, rowLo, rowHi);
        }
        if (firstWord <= 0) {
            return false;
        }
        long valueCountsOff = encodedOffset + 4;
        long firstValuesOff = valueCountsOff + firstWord;
        long minDeltasOff = firstValuesOff + (long) firstWord * Long.BYTES;
        long bitWidthsOff = minDeltasOff + (long) firstWord * Long.BYTES;
        long packedOffsetsOff = bitWidthsOff + firstWord;
        long packedDataStartOff = firstWord > 1
                ? packedOffsetsOff + (long) firstWord * Long.BYTES
                : bitWidthsOff + firstWord;

        long firstFV = Unsafe.getLong(baseAddr + firstValuesOff);
        if (firstFV > rowHi) {
            return false;
        }
        int lo = 0, hi = firstWord;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            long fv = Unsafe.getLong(baseAddr + firstValuesOff + (long) mid * Long.BYTES);
            if (fv < rowLo) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if (lo < firstWord) {
            long fv = Unsafe.getLong(baseAddr + firstValuesOff + (long) lo * Long.BYTES);
            if (fv <= rowHi) {
                return true;
            }
        }

        int b = lo < firstWord ? lo - 1 : firstWord - 1;
        int count = Unsafe.getByte(baseAddr + valueCountsOff + b) & 0xFF;
        int numDeltas = count - 1;
        if (numDeltas == 0) {
            return false;
        }
        long firstValue = Unsafe.getLong(baseAddr + firstValuesOff + (long) b * Long.BYTES);
        long minD = Unsafe.getLong(baseAddr + minDeltasOff + (long) b * Long.BYTES);
        int bitWidth = Unsafe.getByte(baseAddr + bitWidthsOff + b) & 0xFF;

        if (bitWidth == 0) {
            // Constant arithmetic progression: values are firstValue + k*minD
            // for k = 0..numDeltas. minD == 0 with count > 1 would mean the
            // writer emitted duplicate row indices, which it doesn't.
            if (minD == 0) {
                return false;
            }
            long k = (rowLo - firstValue + minD - 1) / minD;
            if (k > numDeltas) {
                return false;
            }
            long value = firstValue + k * minD;
            return value <= rowHi;
        }

        long packedOffset = b > 0
                ? Unsafe.getLong(baseAddr + packedOffsetsOff + (long) b * Long.BYTES)
                : 0;
        long packedDataAddr = baseAddr + packedDataStartOff + packedOffset;
        long cum = firstValue;
        for (int k = 0; k < numDeltas; k++) {
            cum += BitpackUtils.unpackValue(packedDataAddr, k, bitWidth, minD);
            if (cum >= rowLo) {
                return cum <= rowHi;
            }
        }
        return false;
    }

    private static int denseIndexFromWriter(RecordMetadata metadata, int writerIdx) {
        for (int d = 0, n = metadata.getColumnCount(); d < n; d++) {
            if (metadata.getColumnMetadata(d).getWriterIndex() == writerIdx) {
                return d;
            }
        }
        return -1;
    }

    // True iff the EF-encoded posting list at encodedOffset contains a value
    // in [rowLo, rowHi]. Walks the EF stream in sorted order, short-circuiting
    // on the first value >= rowLo (in range iff also <= rowHi) or on the first
    // value > rowHi (out of range).
    private static boolean efKeyHasValueInRange(long baseAddr, long encodedOffset, long rowLo, long rowHi) {
        long pos = encodedOffset + 4; // skip EF_FORMAT_SENTINEL
        int totalCount = Unsafe.getInt(baseAddr + pos);
        pos += 4;
        int bitsL = Unsafe.getByte(baseAddr + pos) & 0xFF;
        pos += 1;
        long universe = Unsafe.getLong(baseAddr + pos);
        pos += 8;
        if (totalCount == 0 || universe < rowLo) {
            return false;
        }
        long lowMask = (bitsL < 64) ? (1L << bitsL) - 1 : -1L;
        long lowOffset = pos;
        long highOffset = pos + PostingIndexUtils.efLowBytesAligned(totalCount, bitsL);
        int numHighWords = (int) ((totalCount + (universe >>> bitsL) + 63) / 64);

        int outputCount = 0;
        int highWordIdx = 0;
        long lowWordAddr = baseAddr + lowOffset;
        int lowBitOffset = 0;

        while (highWordIdx < numHighWords && outputCount < totalCount) {
            long word = Unsafe.getLong(baseAddr + highOffset + (long) highWordIdx * 8);
            if (word == 0) {
                highWordIdx++;
                continue;
            }
            // base + trail recovers the high part of value at the current
            // outputCount; base-- after each consumed bit absorbs the i offset
            // baked into bit position (high_i + i) of the high-bits bitset.
            long base = (long) highWordIdx * 64 - outputCount;
            while (word != 0 && outputCount < totalCount) {
                int trail = Long.numberOfTrailingZeros(word);
                long low;
                if (bitsL == 0) {
                    low = 0;
                } else {
                    long lowWord = Unsafe.getLong(lowWordAddr);
                    low = (lowWord >>> lowBitOffset) & lowMask;
                    if (lowBitOffset + bitsL > 64) {
                        low |= (Unsafe.getLong(lowWordAddr + 8) << (64 - lowBitOffset)) & lowMask;
                    }
                    lowBitOffset += bitsL;
                    if (lowBitOffset >= 64) {
                        lowWordAddr += 8;
                        lowBitOffset -= 64;
                    }
                }
                long value = ((base + trail) << bitsL) | low;
                if (value > rowHi) {
                    return false;
                }
                if (value >= rowLo) {
                    return true;
                }
                outputCount++;
                base--;
                word &= word - 1;
            }
            highWordIdx++;
        }
        return false;
    }

    private static boolean flatKeyHasValueInRange(
            long dataAddr, int bitWidth, long baseValue,
            int startCount, int endCount, long rowLo, long rowHi
    ) {
        if (bitWidth == 0) {
            return baseValue >= rowLo && baseValue <= rowHi;
        }
        int lo = startCount, hi = endCount;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            long val = BitpackUtils.unpackValue(dataAddr, mid, bitWidth, baseValue);
            if (val < rowLo) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if (lo < endCount) {
            long val = BitpackUtils.unpackValue(dataAddr, lo, bitWidth, baseValue);
            return val <= rowHi;
        }
        return false;
    }

    /**
     * Returns a (possibly slack) upper bound on the largest row id encoded
     * for one key, given the per-key encoded blob at {@code encodedOffset}
     * inside the value memory mapping. Returns {@code -1L} when the key
     * holds no values, and {@code Long.MAX_VALUE} when bit-width arithmetic
     * would overflow (handled as MIXED by {@code Cursor.size()}).
     * <p>
     * Flat-mode strides do not use the delta layout, so this helper covers
     * only the per-key delta-FoR / Elias-Fano blob format that
     * {@code deltaKeyHasValueInRange} consumes.
     */
    private static long peekDeltaKeyMaxValueUpperBound(long baseAddr, long encodedOffset) {
        int blockCount = Unsafe.getInt(baseAddr + encodedOffset);
        if (blockCount == PostingIndexUtils.EF_FORMAT_SENTINEL) {
            // EF: writer stores universe == lastValue + 1, so max == universe - 1 exactly.
            long universe = Unsafe.getLong(baseAddr + encodedOffset + 9);
            return universe - 1;
        }
        if (blockCount <= 0) {
            return -1L;
        }
        long valueCountsOff = encodedOffset + 4;
        long firstValuesOff = valueCountsOff + blockCount;
        long minDeltasOff = firstValuesOff + (long) blockCount * Long.BYTES;
        long bitWidthsOff = minDeltasOff + (long) blockCount * Long.BYTES;
        int last = blockCount - 1;
        long lastFv = Unsafe.getLong(baseAddr + firstValuesOff + (long) last * Long.BYTES);
        int lastCount = Unsafe.getByte(baseAddr + valueCountsOff + last) & 0xFF;
        int numDeltas = lastCount - 1;
        if (numDeltas == 0) {
            return lastFv;
        }
        long lastMinD = Unsafe.getLong(baseAddr + minDeltasOff + (long) last * Long.BYTES);
        int lastBitWidth = Unsafe.getByte(baseAddr + bitWidthsOff + last) & 0xFF;
        if (lastBitWidth == 0) {
            // Constant-stride block: writer guarantees minD > 0 when count > 1, so the
            // arithmetic progression's last value is exact.
            return lastFv + (long) numDeltas * lastMinD;
        }
        // Slack upper bound: assume every delta in the last block packs to (1<<bw)-1.
        // Real values are <= this, so a CLEAN classification stays correct; the cost
        // is a stricter cutoff for MIXED detection at high bitwidth.
        if (lastBitWidth >= 32) {
            return Long.MAX_VALUE;
        }
        long maxDelta = lastMinD + (1L << lastBitWidth) - 1;
        if (maxDelta < lastMinD) {
            return Long.MAX_VALUE;
        }
        long span = (long) numDeltas * maxDelta;
        if (maxDelta != 0 && span / maxDelta != numDeltas) {
            return Long.MAX_VALUE;
        }
        long max = lastFv + span;
        if (max < lastFv) {
            return Long.MAX_VALUE;
        }
        return max;
    }

    /**
     * Exact smallest row id encoded for one key, taken from the encoded blob
     * at {@code encodedOffset}. Returns {@code -1L} when the key holds no
     * values. Mirror to {@link #peekDeltaKeyMaxValueUpperBound}.
     */
    private static long peekDeltaKeyMinValue(long baseAddr, long encodedOffset) {
        int firstWord = Unsafe.getInt(baseAddr + encodedOffset);
        if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
            return peekEFKeyMinValue(baseAddr, encodedOffset);
        }
        if (firstWord <= 0) {
            return -1L;
        }
        long firstValuesOff = encodedOffset + 4 + firstWord;
        return Unsafe.getLong(baseAddr + firstValuesOff);
    }

    private static long peekEFKeyMinValue(long baseAddr, long encodedOffset) {
        long pos = encodedOffset + 4; // skip EF_FORMAT_SENTINEL
        int totalCount = Unsafe.getInt(baseAddr + pos);
        pos += 4;
        if (totalCount == 0) {
            return -1L;
        }
        int bitsL = Unsafe.getByte(baseAddr + pos) & 0xFF;
        pos += 1;
        long universe = Unsafe.getLong(baseAddr + pos);
        pos += 8;
        long lowOffset = pos;
        long highOffset = pos + PostingIndexUtils.efLowBytesAligned(totalCount, bitsL);
        int numHighWords = (int) ((totalCount + (universe >>> bitsL) + 63) / 64);
        for (int i = 0; i < numHighWords; i++) {
            long word = Unsafe.getLong(baseAddr + highOffset + (long) i * 8);
            if (word == 0) {
                continue;
            }
            // First set bit's absolute index in the high-bit stream is the high
            // part of value 0 (outputCount == 0 at the start, so base == i*64).
            long high = (long) i * 64 + Long.numberOfTrailingZeros(word);
            long low = 0;
            if (bitsL > 0) {
                long lowMask = (bitsL < 64) ? (1L << bitsL) - 1 : -1L;
                long lowWord = Unsafe.getLong(baseAddr + lowOffset);
                low = lowWord & lowMask;
            }
            return (high << bitsL) | low;
        }
        return -1L;
    }

    private void closeSidecarMems() {
        Misc.freeObjListAndKeepObjects(sidecarMems);
        coverCount = 0;
        sidecarColumnIndices.clear();
        sidecarColumnTypes.clear();
        sidecarCovTs.clear();
        sidecarFileEndOffsets.clear();
    }

    // The rows below the column top predate the column: they read as NULL, key 0, and hold no posting, see getCursor.
    // Marks key 0 when [rowLo, rowHi] reaches below the top, and returns 1 when that marks it for the first time.
    private int collectColumnTopNullKey(DirectBitSet foundKeys, long rowLo, long rowHi) {
        return rowLo < columnTop && rowLo <= rowHi && !foundKeys.getAndSet(0) ? 1 : 0;
    }

    private int collectDenseGenKeys(long genFileOffset, int genKeyCount, DirectBitSet foundKeys) {
        long genAddr = valueMem.addressOf(genFileOffset);
        int sc = PostingIndexUtils.strideCount(genKeyCount);
        int siSize = PostingIndexUtils.strideIndexSize(genKeyCount);
        int newlyFound = 0;

        for (int s = 0; s < sc; s++) {
            long strideOff = Unsafe.getLong(genAddr + (long) s * Long.BYTES);
            long nextStrideOff = Unsafe.getLong(genAddr + (long) (s + 1) * Long.BYTES);
            // Empty stride: writer records strideOff[s] == strideOff[s+1] when
            // stride s contributed no bytes. Reading on would interpret the next
            // stride's bytes here.
            if (nextStrideOff == strideOff) {
                continue;
            }
            long strideAddr = genAddr + siSize + strideOff;
            int ks = PostingIndexUtils.keysInStride(genKeyCount, s);
            int keyBase = s * PostingIndexUtils.DENSE_STRIDE;
            byte mode = Unsafe.getByte(strideAddr);

            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                for (int j = 0; j < ks; j++) {
                    int startCount = Unsafe.getInt(prefixAddr + (long) j * Integer.BYTES);
                    int endCount = Unsafe.getInt(prefixAddr + (long) (j + 1) * Integer.BYTES);
                    if (endCount > startCount && !foundKeys.getAndSet(keyBase + j)) {
                        newlyFound++;
                    }
                }
            } else {
                long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
                for (int j = 0; j < ks; j++) {
                    if (Unsafe.getInt(countsAddr + (long) j * Integer.BYTES) > 0
                            && !foundKeys.getAndSet(keyBase + j)) {
                        newlyFound++;
                    }
                }
            }
        }
        return newlyFound;
    }

    private int collectSparseGenKeys(long genFileOffset, int activeKeyCount, DirectBitSet foundKeys) {
        long genAddr = valueMem.addressOf(genFileOffset);
        int newlyFound = 0;
        for (int i = 0; i < activeKeyCount; i++) {
            int key = Unsafe.getInt(genAddr + (long) i * Integer.BYTES);
            if (!foundKeys.getAndSet(key)) {
                newlyFound++;
            }
        }
        return newlyFound;
    }

    private long computeVisibleEntryMaxValue(PostingIndexChainEntry.Snapshot e, int visibleGenCount) {
        if (visibleGenCount == 0) {
            return -1L;
        }
        return visibleGenCount == e.genCount
                ? e.maxValue
                : genLookup.getGenMaxValue(visibleGenCount - 1);
    }

    private int computeVisibleGenCount(PostingIndexChainEntry.Snapshot e) {
        for (int g = 0; g < e.genCount; g++) {
            if (genLookup.getGenTxnAtSeal(g) > pinnedTableTxn) {
                return g;
            }
        }
        return e.genCount;
    }

    /**
     * Open the .pv value file using the picked entry's sealTxn-suffixed
     * filename and the entry's recorded valueMemSize. The path is taken from
     * {@code basePath} and trimmed back before returning.
     */
    private void mapValueMem(Path basePath, CharSequence columnName, long columnNameTxn) {
        int pLen = basePath.size();
        try {
            LPSZ pvName = PostingIndexUtils.valueFileName(basePath, columnName, columnNameTxn, valueFileTxn);
            if (valueMemSize > 0) {
                long pvActual = ff.length(pvName);
                if (valueMemSize > pvActual) {
                    throw CairoException.critical(0)
                            .put("posting index value file too short [expected=").put(valueMemSize)
                            .put(", actual=").put(pvActual).put(", path=").put(pvName).put(']');
                }
            }
            valueMem.of(
                    ff,
                    pvName,
                    valueMemSize,
                    valueMemSize,
                    MemoryTag.MMAP_INDEX_READER
            );
        } finally {
            basePath.trimTo(pLen);
        }
    }

    private void openSidecarFilesIfPresent(
            Path path,
            CharSequence columnName,
            long columnNameTxn
    ) {
        int plen = path.size();
        try {
            // A rowid-only reader (null metadata) can't map writer indices to dense
            // columns, so it serves no covered reads: skip sidecar setup and leave
            // coverCount at 0. Otherwise denseIndexFromWriter() NPEs on the null
            // metadata and the propagating catch below fails the query.
            if (metadata == null) {
                return;
            }
            LPSZ pciFile = PostingIndexUtils.coverInfoFileName(path, columnName, columnNameTxn);
            if (!ff.exists(pciFile)) {
                return;
            }

            infoMem.of(ff, pciFile, ff.getMapPageSize(), -1, MemoryTag.MMAP_INDEX_READER, CairoConfiguration.O_NONE, -1);
            if (infoMem.size() < 8) {
                return;
            }
            int magic = infoMem.getInt(0);
            if (magic != PostingIndexUtils.COVER_INFO_MAGIC) {
                return;
            }
            int count = infoMem.getInt(4);
            if (count <= 0) {
                return;
            }
            sidecarColumnIndices.clear();
            sidecarColumnTypes.clear();
            sidecarCovTs.clear();
            closeSidecarMems();
            boolean hasVar = false;
            for (int i = 0; i < count; i++) {
                int writerIdx = infoMem.getInt(8 + (long) i * Integer.BYTES);
                sidecarColumnIndices.add(writerIdx);
                if (sidecarMems.getQuiet(i) == null) {
                    sidecarMems.extendAndSet(i, Vm.getCMRInstance());
                }
                if (writerIdx < 0) {
                    sidecarColumnTypes.add(-1);
                    sidecarCovTs.add(TableUtils.COLUMN_NAME_TXN_NONE);
                    continue;
                }
                int denseIdx = denseIndexFromWriter(metadata, writerIdx);
                if (denseIdx < 0) {
                    sidecarColumnTypes.add(-1);
                    sidecarCovTs.add(TableUtils.COLUMN_NAME_TXN_NONE);
                    continue;
                }
                int colType = metadata.getColumnType(denseIdx);
                if (ColumnType.isVarSize(colType)) {
                    hasVar = true;
                }
                sidecarColumnTypes.add(colType);
                final long covTxn;
                if (coveredColumnNameTxnsOverride != null) {
                    covTxn = i < coveredColumnNameTxnsOverride.size()
                            ? coveredColumnNameTxnsOverride.getQuick(i)
                            : TableUtils.COLUMN_NAME_TXN_NONE;
                } else if (columnVersionReader != null) {
                    covTxn = columnVersionReader.getColumnNameTxn(partitionTimestamp, writerIdx);
                } else {
                    covTxn = TableUtils.COLUMN_NAME_TXN_NONE;
                }
                sidecarCovTs.add(covTxn);
            }
            coverCount = count;
            hasVarCoverColumns = hasVar;
        } catch (Throwable e) {
            // The covered read path has no base-table fallback, so degrading here
            // would leave a covered read walking an absent sidecar. Propagate so
            // the caller fails the query and closes the reader.
            LOG.error().$("failed to open sidecar files").$(e).$();
            closeSidecarMems();
            throw e;
        } finally {
            Misc.free(infoMem);
            path.trimTo(plen);
        }
    }

    /**
     * Walk the v2 chain and pick the entry visible to this reader's pin,
     * then promote its metadata into the active snapshot.
     * <p>
     * On chain-header unreadable failures we spin briefly and retry; the
     * picker has its own bounded internal retry loop, so transient writer-
     * mid-publish states are absorbed inside it.
     */
    private void readIndexMetadataFromChain() {
        final long deadline = clock.getTicks() + spinLockTimeoutMs;
        while (true) {
            // The picker reads at offsets up to keyMem.size(); when a
            // concurrent writer has published a new chain entry past our
            // mmap, the picker returns HEADER_UNREADABLE rather than
            // dereferencing past the mapping. Extend the mmap to the
            // current file length before each attempt so the retry sees
            // the writer's latest publish.
            if (ff != null) {
                long fd = keyMem.getFd();
                if (fd > 0) {
                    long fileLen = ff.length(fd);
                    if (fileLen > 0 && fileLen > keyMem.size()) {
                        keyMem.extend(fileLen);
                    }
                }
            }
            int result = PostingIndexChainPicker.pick(keyMem, pinnedTableTxn, coverCount, headerScratch, entryScratch);
            if (result == PostingIndexChainPicker.RESULT_HEADER_UNREADABLE) {
                if (clock.getTicks() > deadline) {
                    LOG.error().$(INDEX_CORRUPT).$(" [timeout=").$(spinLockTimeoutMs).$("ms]").$();
                    return;
                }
                Os.pause();
                continue;
            }

            // headerScratch.formatVersion is populated regardless of pick
            // outcome (read under seqlock at the start of the picker).
            if (!PostingIndexUtils.isSupportedFormatVersion(headerScratch.formatVersion)) {
                throw CairoException.critical(0)
                        .put("Unsupported Posting index version: ").put(headerScratch.formatVersion);
            }

            if (result == PostingIndexChainPicker.RESULT_OK) {
                // Fill staging gen-dir snapshot from the picked entry's payload.
                // Torn reads here are harmless — the active snapshot from the
                // previous successful read is still in place until we commit.
                final int snapshotGenCount = genLookup.snapshotMetadata(keyMem, entryScratch.genCount, entryScratch.offset, entryScratch.coveringFormat, entryScratch.coverCount);
                // Best-effort re-check of the chain-header seqlock: it says the
                // head has moved on, start over. It does NOT hold a seqlock
                // across snapshotMetadata. PostingIndexChainHeader.publish
                // always writes the page the reader did NOT pick (:119-161) and
                // stillStable re-reads only the picked page (:238-243), so ONE
                // concurrent publish leaves the picked page's sequence pair
                // untouched and slips through; it takes two or more publishes to
                // flip back onto that page and trip this check. The pairing
                // hazard this guards against in spirit -- new GEN_COUNT observed
                // with old VALUE_MEM_SIZE, whose gen-dir entries would reference
                // offsets past the recorded valueMemSize -- is already ruled out
                // by the entry protocol: extendHead stores GEN_COUNT LAST behind
                // a storeFence (PostingIndexChainWriter:292-293) and
                // PostingIndexChainEntry.read() latches it FIRST behind a
                // loadFence (:138-149). Keep the check anyway: it is two loads
                // and it restarts the walk cheaply once the chain has churned.
                if (!PostingIndexChainHeader.stillStable(keyMem, headerScratch.pageOffset, headerScratch.sequence)) {
                    if (clock.getTicks() > deadline) {
                        LOG.error().$(INDEX_CORRUPT).$(" [timeout=").$(spinLockTimeoutMs).$("ms]").$();
                        return;
                    }
                    Os.pause();
                    continue;
                }
                // Close the ENTRY-level seqlock. PostingIndexChainEntry.read()
                // latches GEN_COUNT first behind a loadFence, which rules out
                // "new GEN_COUNT with old payload". It does NOT rule out the
                // reverse: an entry rewritten in place with a SMALLER GEN_COUNT
                // (a seal/recreate reusing the same chain offset) leaves our
                // latched GEN_COUNT too large, so the gen-dir we just walked
                // mixes the new incarnation's leading slots with the previous
                // one's stale tail. extendHead mutates the entry BEFORE the
                // publish() that bumps the chain header, so the outer seqlock
                // above cannot see it either. Re-read GEN_COUNT and retry on any
                // change -- this is the release half of the entry protocol.
                Unsafe.loadFence();
                if (keyMem.getInt(entryScratch.offset + PostingIndexUtils.V2_ENTRY_OFFSET_GEN_COUNT) != entryScratch.genCount) {
                    if (clock.getTicks() > deadline) {
                        LOG.error().$(INDEX_CORRUPT).$(" [timeout=").$(spinLockTimeoutMs).$("ms]").$();
                        return;
                    }
                    Os.pause();
                    continue;
                }
                // The entry-level GEN_COUNT re-read above is what makes the walk
                // safe, because gen-dir slots [0, GEN_COUNT) of a published entry
                // are immutable for as long as GEN_COUNT stays equal. The only
                // in-place gen-dir writer is PostingIndexWriter.publishToChain,
                // which writes exactly ONE slot -- overrideGenIndex ==
                // newGenCount - 1 -- and reaches its extend branch only from
                // PostingIndexWriter.flushAllPending, which increments genCount
                // before every publish and lets extendHead raise GEN_COUNT to
                // newGenCount right after the slot write
                // (PostingIndexChainWriter:292-295). Every other gen-dir writer --
                // appendNewEntry, migrateHeadToFormat1, applyHeadTrim -- builds
                // its entry at regionLimit and publishes it by flipping the head
                // pointer. regionLimit is virgin past the head except where
                // PostingIndexWriter.truncate() or recoveryDropAbandoned rewound
                // it, so an entry offset reused with an EQUAL GEN_COUNT is a
                // residual this re-read cannot see. Otherwise an unchanged
                // GEN_COUNT means the gen-dir we walked is a single
                // self-consistent entry version, so a shortfall reported by
                // snapshotMetadata is corruption at rest, not a torn read.
                //
                // Fail the read rather than serving the prefix. The damaged slot
                // reads as SIZE=0 / KEY_COUNT=0, so silently truncating to the
                // prefix returns a partial index scan -- wrong rows, no signal.
                //
                // snapshotMetadata classifies the shortfall (see
                // PostingGenLookup#snapshotMetadata): a TXN_AT_SEAL regression, an
                // exact all-zero declared slot, or structurally impossible
                // metadata. The latter two are what catch the damage the tag
                // sequence alone cannot see -- a slot legitimately tagged 0 by
                // publishToChain's pendingTxnAtSeal<0 fallback keeps reading as
                // published, so what a zero TAG means is unchanged.
                //
                // Nothing repairs this in place: trimInFlightTailGens only cuts a
                // TAIL whose TXN_AT_SEAL is ABOVE the current table txn, so a slot
                // damaged by the historical truncation stops the walk and the
                // entry survives recovery unchanged. REINDEX is the only route
                // back -- it deletes the .pk and every sealed .pv/.pc for the
                // column and rebuilds them from the base column data.
                if (snapshotGenCount < entryScratch.genCount) {
                    int corruptionKind = genLookup.getSnapshotCorruptionKind();
                    CharSequence reason = switch (corruptionKind) {
                        case PostingGenLookup.SNAPSHOT_CORRUPTION_ALL_ZERO_SLOT -> "declared gen-dir slot is all zero";
                        case PostingGenLookup.SNAPSHOT_CORRUPTION_INVALID_SLOT ->
                                "declared gen-dir slot is structurally invalid";
                        default -> "gen-dir TXN_AT_SEAL not monotonic";
                    };
                    CairoException ex = CairoException.critical(0)
                            .put(INDEX_CORRUPT)
                            .put(", rebuild it with REINDEX TABLE <table> COLUMN ").put(indexColumnName)
                            .put(" LOCK EXCLUSIVE")
                            .put(" [reason=").put(reason).put(", column=").put(indexColumnName)
                            .put(", entryOffset=").put(entryScratch.offset)
                            .put(", genCount=").put(entryScratch.genCount)
                            .put(", publishedGenCount=").put(snapshotGenCount)
                            .put(", sealTxn=").put(entryScratch.sealTxn)
                            .put(']');
                    LOG.critical().$safe(ex.getFlyweightMessage()).$();
                    throw ex;
                }
                genLookup.commitSnapshot();
                genLookup.invalidateCache();

                this.headEntryOffset = entryScratch.offset;
                this.chainSequence = headerScratch.sequence;
                this.genCount = computeVisibleGenCount(entryScratch);
                this.entryMaxValue = computeVisibleEntryMaxValue(entryScratch, this.genCount);
                this.valueMemSize = entryScratch.valueMemSize;
                this.keyCount = entryScratch.keyCount;
                this.valueFileTxn = entryScratch.sealTxn;
                this.keyCountIncludingNulls = columnTop > 0 ? keyCount + 1 : keyCount;
                // Promote the picked entry's per-cover end offsets into the
                // active snapshot. Slots are zero-padded to coverCount so
                // callers can read them by includeIdx without bounds checks.
                sidecarFileEndOffsets.clear();
                // Use the entry's OWN authoritative cover count where it exceeds
                // the reader's live .pci coverCount (which can be transiently 0
                // mid covering-config): a format-1 entry carries its footer for its
                // packed coverCount, so covered reads stay robust instead of
                // returning NULL. Equal in the steady state.
                final int effCoverCount = Math.max(coverCount, entryScratch.coverCount);
                sidecarFileEndOffsets.setPos(effCoverCount);
                int picked = entryScratch.coverFileEndOffsets.size();
                for (int c = 0; c < effCoverCount; c++) {
                    sidecarFileEndOffsets.setQuick(c, c < picked ? entryScratch.coverFileEndOffsets.getQuick(c) : 0L);
                }
                this.lastPickedPinnedTxn = this.pinnedTableTxn;
                return;
            }

            // RESULT_EMPTY_CHAIN or RESULT_NO_VISIBLE_ENTRY: chain has nothing
            // visible to this reader yet (pre-first-seal or
            // post-snapshot-restore). Promote an empty snapshot. The reader
            // will report keyCount/genCount=0 and the caller skips mapping
            // the .pv file in of().
            this.headEntryOffset = PostingIndexUtils.V2_NO_HEAD;
            this.chainSequence = headerScratch.sequence;
            this.entryMaxValue = -1L;
            this.valueMemSize = 0;
            this.keyCount = 0;
            this.genCount = 0;
            this.valueFileTxn = 0;
            this.keyCountIncludingNulls = columnTop > 0 ? 1 : 0;
            sidecarFileEndOffsets.clear();
            sidecarFileEndOffsets.setPos(coverCount);
            for (int c = 0; c < coverCount; c++) {
                sidecarFileEndOffsets.setQuick(c, 0L);
            }
            // Reset gen lookup to an empty staging snapshot and promote it.
            genLookup.snapshotMetadata(keyMem, 0, 0L, PostingIndexUtils.COVERING_FORMAT_LEGACY, 0);
            genLookup.commitSnapshot();
            genLookup.invalidateCache();
            this.lastPickedPinnedTxn = this.pinnedTableTxn;
            return;
        }
    }

    private int scanDenseGenForRange(
            long genFileOffset,
            int genKeyCount,
            DirectBitSet foundKeys,
            int keyLo,
            int keyHi,
            long rowLo,
            long rowHi
    ) {
        long genAddr = valueMem.addressOf(genFileOffset);
        long baseAddr = valueMem.addressOf(0);
        int siSize = PostingIndexUtils.strideIndexSize(genKeyCount);
        int newlyFound = 0;
        final int keyEnd = Math.min(keyHi, genKeyCount);

        for (int s = keyLo / PostingIndexUtils.DENSE_STRIDE; s * PostingIndexUtils.DENSE_STRIDE < keyEnd; s++) {
            long strideOff = Unsafe.getLong(genAddr + (long) s * Long.BYTES);
            long nextStrideOff = Unsafe.getLong(genAddr + (long) (s + 1) * Long.BYTES);
            if (nextStrideOff == strideOff) {
                continue;
            }
            long strideAddr = genAddr + siSize + strideOff;
            long strideFileOffset = genFileOffset + siSize + strideOff;
            int ks = PostingIndexUtils.keysInStride(genKeyCount, s);
            int keyBase = s * PostingIndexUtils.DENSE_STRIDE;
            int jLo = Math.max(keyLo - keyBase, 0);
            int jHi = Math.min(keyEnd - keyBase, ks);
            byte mode = Unsafe.getByte(strideAddr);

            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                long dataAddr = strideAddr + PostingIndexUtils.strideFlatHeaderSize(ks);
                for (int j = jLo; j < jHi; j++) {
                    int bit = keyBase + j - keyLo;
                    if (foundKeys.get(bit)) {
                        continue;
                    }
                    int startCount = Unsafe.getInt(prefixAddr + (long) j * Integer.BYTES);
                    int endCount = Unsafe.getInt(prefixAddr + (long) (j + 1) * Integer.BYTES);
                    if (endCount == startCount) {
                        continue;
                    }
                    if (flatKeyHasValueInRange(dataAddr, bitWidth, baseValue, startCount, endCount, rowLo, rowHi)
                            && !foundKeys.getAndSet(bit)) {
                        newlyFound++;
                    }
                }
            } else {
                long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
                long offsetsBase = countsAddr + (long) ks * Integer.BYTES;
                int deltaHeaderSize = PostingIndexUtils.strideDeltaHeaderSize(ks);
                for (int j = jLo; j < jHi; j++) {
                    int bit = keyBase + j - keyLo;
                    if (foundKeys.get(bit)) {
                        continue;
                    }
                    int totalCount = Unsafe.getInt(countsAddr + (long) j * Integer.BYTES);
                    if (totalCount == 0) {
                        continue;
                    }
                    long dataOffset = Unsafe.getLong(offsetsBase + (long) j * Long.BYTES);
                    long encodedOffset = strideFileOffset + deltaHeaderSize + dataOffset;
                    if (deltaKeyHasValueInRange(baseAddr, encodedOffset, rowLo, rowHi)
                            && !foundKeys.getAndSet(bit)) {
                        newlyFound++;
                    }
                }
            }
        }
        return newlyFound;
    }

    private int scanSparseGenForRange(
            long genFileOffset,
            int activeKeyCount,
            DirectBitSet foundKeys,
            int keyLo,
            int keyHi,
            long rowLo,
            long rowHi
    ) {
        long genAddr = valueMem.addressOf(genFileOffset);
        long baseAddr = valueMem.addressOf(0);
        long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;
        long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
        int headerSize = PostingIndexUtils.genHeaderSizeSparse(activeKeyCount);
        int newlyFound = 0;
        // The generation holds its keys in ascending order
        final int first = PostingIndexUtils.binarySearchKeyId(genAddr, activeKeyCount, keyLo);
        for (int i = first < 0 ? -first - 1 : first; i < activeKeyCount; i++) {
            int key = Unsafe.getInt(genAddr + (long) i * Integer.BYTES);
            if (key >= keyHi) {
                break;
            }
            int bit = key - keyLo;
            if (foundKeys.get(bit)) {
                continue;
            }
            int totalCount = Unsafe.getInt(countsBase + (long) i * Integer.BYTES);
            if (totalCount == 0) {
                continue;
            }
            long dataOffset = Unsafe.getLong(offsetsBase + (long) i * Long.BYTES);
            long encodedOffset = genFileOffset + headerSize + dataOffset;
            if (deltaKeyHasValueInRange(baseAddr, encodedOffset, rowLo, rowHi)
                    && !foundKeys.getAndSet(bit)) {
                newlyFound++;
            }
        }
        return newlyFound;
    }

    // selectKthMatch uses per-gen random-access reads parameterized by key (the outer reader
    // has no requestedKey field). These mirror, byte for byte, the offset arithmetic the cursor's
    // loadDenseGenerationCached / loadSparseGenByPrefixSum / readDeltaBlockMetadata / decode*Block
    // methods use, so a random-access read at index j yields exactly the cursor's j-th value.

    private long clippedOrdinals(int key, int gen, int genKeyCount, long minValue, long maxValue) {
        if (genKeyCount >= 0) {
            if (key >= genKeyCount) {
                return packOrdinals(0, 0);
            }
            final int stride = key / PostingIndexUtils.DENSE_STRIDE;
            final int localKey = key % PostingIndexUtils.DENSE_STRIDE;
            final long genFileOffset = genLookup.getGenFileOffset(gen);
            final long genAddr = valueMem.addressOf(genFileOffset);
            final long strideOffset = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
            final long nextStrideOffset = Unsafe.getLong(genAddr + (long) (stride + 1) * Long.BYTES);
            if (strideOffset == nextStrideOffset) {
                return packOrdinals(0, 0);
            }
            final int strideIndexSize = PostingIndexUtils.strideIndexSize(genKeyCount);
            final long strideAddr = genAddr + strideIndexSize + strideOffset;
            final int keysInStride = PostingIndexUtils.keysInStride(genKeyCount, stride);
            final byte mode = Unsafe.getByte(strideAddr);
            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                final int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                final long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                final long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                final int start = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                final int end = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
                final long dataAddr = strideAddr + PostingIndexUtils.strideFlatHeaderSize(keysInStride);
                final int lo = (int) estimateFlatLowerBound(dataAddr, start, end, bitWidth, baseValue, minValue);
                final int hi = maxValue == Long.MAX_VALUE
                        ? end - start
                        : (int) estimateFlatLowerBound(dataAddr, start, end, bitWidth, baseValue, maxValue + 1);
                return packOrdinals(lo, hi);
            }
            if (mode != PostingIndexUtils.STRIDE_MODE_DELTA) {
                throw CairoException.critical(0).put(INDEX_CORRUPT).put(" [bad stride mode=").put(mode).put(']');
            }
            final long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
            final int count = Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
            if (count == 0) {
                return packOrdinals(0, 0);
            }
            final long offsetsAddr = countsAddr + (long) keysInStride * Integer.BYTES;
            final long dataOffset = Unsafe.getLong(offsetsAddr + (long) localKey * Long.BYTES);
            final long dataEndOffset = Unsafe.getLong(offsetsAddr + (long) (localKey + 1) * Long.BYTES);
            final long encodedOffset = genFileOffset + strideIndexSize + strideOffset
                    + PostingIndexUtils.strideDeltaHeaderSize(keysInStride) + dataOffset;
            return keyBlobOrdinals(encodedOffset, (int) (dataEndOffset - dataOffset), count, minValue, maxValue);
        }

        final int activeKeyCount = -genKeyCount;
        final int minKey = genLookup.getGenMinKey(gen);
        final int maxKey = genLookup.getGenMaxKey(gen);
        if (key < minKey || key > maxKey) {
            return packOrdinals(0, 0);
        }
        final long genFileOffset = genLookup.getGenFileOffset(gen);
        final long prefixSumAddr = valueMem.addressOf(genLookup.getGenPrefixSumOffset(gen, valueMem));
        final int keyOffset = key - minKey;
        final int start = Unsafe.getInt(prefixSumAddr + (long) keyOffset * Integer.BYTES);
        final int end = Unsafe.getInt(prefixSumAddr + (long) (keyOffset + 1) * Integer.BYTES);
        if (start >= end) {
            return packOrdinals(0, 0);
        }
        final long genAddr = valueMem.addressOf(genFileOffset);
        final long countsAddr = genAddr + (long) activeKeyCount * Integer.BYTES;
        final long offsetsAddr = countsAddr + (long) activeKeyCount * Integer.BYTES;
        final int count = Unsafe.getInt(countsAddr + (long) start * Integer.BYTES);
        final long dataOffset = Unsafe.getLong(offsetsAddr + (long) start * Long.BYTES);
        final int headerSize = PostingIndexUtils.genHeaderSizeSparse(activeKeyCount);
        final long dataEndOffset = start + 1 < activeKeyCount
                ? Unsafe.getLong(offsetsAddr + (long) (start + 1) * Long.BYTES)
                : genLookup.getGenPrefixSumOffset(gen, valueMem) - genFileOffset - headerSize;
        return keyBlobOrdinals(
                genFileOffset + headerSize + dataOffset,
                (int) (dataEndOffset - dataOffset),
                count,
                minValue,
                maxValue
        );
    }

    private long keyBlobOrdinals(long encodedOffset, int encodedSize, int count, long minValue, long maxValue) {
        final long baseAddr = valueMem.addressOf(0);
        final int firstWord = Unsafe.getInt(baseAddr + encodedOffset);
        if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
            final long blobAddr = baseAddr + encodedOffset;
            final int encodedCount = Unsafe.getInt(blobAddr + Integer.BYTES);
            final long universe = Unsafe.getLong(blobAddr + 2L * Integer.BYTES + Byte.BYTES);
            if (encodedCount != count || universe <= 0) {
                return ORDINALS_UNRANKED;
            }
            if (minValue <= 0 && maxValue >= universe - 1) {
                return packOrdinals(0, count);
            }
            if (minValue >= universe) {
                return packOrdinals(count, count);
            }
            if (!PostingIndexUtils.hasEfRankTrailer(blobAddr, encodedSize)) {
                // Legacy EF remains fully decodable, but its prefix has no cardinality-independent
                // rank operation. Never scan or allocate rank state for a genuinely clipped range.
                return ORDINALS_UNRANKED;
            }
            final int lo = PostingIndexUtils.efLowerBound(blobAddr, encodedSize, minValue);
            final int hi = maxValue == Long.MAX_VALUE
                    ? count
                    : PostingIndexUtils.efLowerBound(blobAddr, encodedSize, maxValue + 1);
            return lo < 0 || hi < lo ? ORDINALS_UNRANKED : packOrdinals(lo, hi);
        }
        if (firstWord <= 0) {
            return packOrdinals(0, 0);
        }
        final int lo = (int) estimateDeltaLowerBound(encodedOffset, firstWord, count, minValue);
        final int hi = maxValue == Long.MAX_VALUE
                ? count
                : (int) estimateDeltaLowerBound(encodedOffset, firstWord, count, maxValue + 1);
        return packOrdinals(lo, hi);
    }

    private static int ordinalHi(long ordinals) {
        return (int) ordinals;
    }

    private static int ordinalLo(long ordinals) {
        return (int) (ordinals >>> 32);
    }

    private static long packOrdinals(int lo, int hi) {
        return (long) lo << 32 | (hi & 0xFFFFFFFFL);
    }

    private long selectGenerationOrdinal(int key, int gen, int genKeyCount, int ordinal) {
        if (genKeyCount >= 0) {
            final int stride = key / PostingIndexUtils.DENSE_STRIDE;
            final int localKey = key % PostingIndexUtils.DENSE_STRIDE;
            final long genFileOffset = genLookup.getGenFileOffset(gen);
            final long genAddr = valueMem.addressOf(genFileOffset);
            final long strideOffset = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
            final int strideIndexSize = PostingIndexUtils.strideIndexSize(genKeyCount);
            final long strideAddr = genAddr + strideIndexSize + strideOffset;
            final int keysInStride = PostingIndexUtils.keysInStride(genKeyCount, stride);
            if (Unsafe.getByte(strideAddr) == PostingIndexUtils.STRIDE_MODE_FLAT) {
                final int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                final long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                final long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                final int start = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                return bitWidth == 0
                        ? baseValue
                        : BitpackUtils.unpackValue(
                        strideAddr + PostingIndexUtils.strideFlatHeaderSize(keysInStride),
                        start + ordinal,
                        bitWidth,
                        baseValue
                );
            }
            final long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
            final long offsetsAddr = countsAddr + (long) keysInStride * Integer.BYTES;
            final long dataOffset = Unsafe.getLong(offsetsAddr + (long) localKey * Long.BYTES);
            final long dataEndOffset = Unsafe.getLong(offsetsAddr + (long) (localKey + 1) * Long.BYTES);
            final long encodedOffset = genFileOffset + strideIndexSize + strideOffset
                    + PostingIndexUtils.strideDeltaHeaderSize(keysInStride) + dataOffset;
            return selectKeyBlobOrdinal(encodedOffset, (int) (dataEndOffset - dataOffset), ordinal);
        }

        final int activeKeyCount = -genKeyCount;
        final long genFileOffset = genLookup.getGenFileOffset(gen);
        final int minKey = genLookup.getGenMinKey(gen);
        final long prefixSumAddr = valueMem.addressOf(genLookup.getGenPrefixSumOffset(gen, valueMem));
        final int start = Unsafe.getInt(prefixSumAddr + (long) (key - minKey) * Integer.BYTES);
        final long genAddr = valueMem.addressOf(genFileOffset);
        final long offsetsAddr = genAddr + (long) activeKeyCount * 2 * Integer.BYTES;
        final long dataOffset = Unsafe.getLong(offsetsAddr + (long) start * Long.BYTES);
        final int headerSize = PostingIndexUtils.genHeaderSizeSparse(activeKeyCount);
        final long dataEndOffset = start + 1 < activeKeyCount
                ? Unsafe.getLong(offsetsAddr + (long) (start + 1) * Long.BYTES)
                : genLookup.getGenPrefixSumOffset(gen, valueMem) - genFileOffset - headerSize;
        return selectKeyBlobOrdinal(
                genFileOffset + headerSize + dataOffset,
                (int) (dataEndOffset - dataOffset),
                ordinal
        );
    }

    private long selectKeyBlobOrdinal(long encodedOffset, int encodedSize, int ordinal) {
        final long baseAddr = valueMem.addressOf(0);
        final int firstWord = Unsafe.getInt(baseAddr + encodedOffset);
        if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
            final long ranked = PostingIndexUtils.efSelectRanked(baseAddr + encodedOffset, encodedSize, ordinal);
            return ranked != Numbers.LONG_NULL ? ranked : selectFromEFBlob(baseAddr, encodedOffset, ordinal);
        }
        return firstWord > 0
                ? selectFromDeltaBlob(encodedOffset, baseAddr, firstWord, ordinal)
                : Numbers.LONG_NULL;
    }

    private long estimateDeltaLowerBound(long encodedOffset, int blockCount, int count, long target) {
        final long baseAddr = valueMem.addressOf(0);
        final long valueCountsOffset = encodedOffset + Integer.BYTES;
        final long firstValuesOffset = valueCountsOffset + blockCount;
        if (target <= Unsafe.getLong(baseAddr + firstValuesOffset)) {
            return 0;
        }

        int lo = 0;
        int hi = blockCount - 1;
        while (lo < hi) {
            final int mid = (lo + hi + 1) >>> 1;
            if (Unsafe.getLong(baseAddr + firstValuesOffset + (long) mid * Long.BYTES) < target) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        final int block = lo;
        final int blockStart = block * PostingIndexUtils.BLOCK_CAPACITY;
        final int blockValueCount = Unsafe.getByte(baseAddr + valueCountsOffset + block) & 0xFF;
        final long minDeltasOffset = firstValuesOffset + (long) blockCount * Long.BYTES;
        final long bitWidthsOffset = minDeltasOffset + (long) blockCount * Long.BYTES;
        final long packedOffsetsOffset = bitWidthsOffset + blockCount;
        final long packedDataStartOffset = blockCount > 1
                ? packedOffsetsOffset + (long) blockCount * Long.BYTES
                : bitWidthsOffset + blockCount;
        final long minDelta = Unsafe.getLong(baseAddr + minDeltasOffset + (long) block * Long.BYTES);
        final int bitWidth = Unsafe.getByte(baseAddr + bitWidthsOffset + block) & 0xFF;
        final long packedDataAddr;
        if (bitWidth > 0) {
            final long packedOffset = block > 0
                    ? Unsafe.getLong(baseAddr + packedOffsetsOffset + (long) block * Long.BYTES)
                    : 0;
            packedDataAddr = baseAddr + packedDataStartOffset + packedOffset;
        } else {
            packedDataAddr = 0;
        }
        long value = Unsafe.getLong(baseAddr + firstValuesOffset + (long) block * Long.BYTES);
        int within = 0;
        while (within < blockValueCount && value < target) {
            within++;
            if (within < blockValueCount) {
                value += bitWidth == 0
                        ? minDelta
                        : BitpackUtils.unpackValue(packedDataAddr, within - 1, bitWidth, minDelta);
            }
        }
        return Math.min(count, blockStart + within);
    }

    private long estimateFlatLowerBound(
            long dataAddr,
            int start,
            int end,
            int bitWidth,
            long baseValue,
            long target
    ) {
        int lo = start;
        int hi = end;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final long value = bitWidth == 0 ? baseValue : BitpackUtils.unpackValue(dataAddr, mid, bitWidth, baseValue);
            if (value < target) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo - start;
    }

    /**
     * Count of {@code key}'s postings in dense gen {@code gen}. Mirrors the cursor's
     * {@code getDenseGenKeyCount}: FLAT stride -> prefix {@code end - start}; DELTA stride ->
     * {@code counts[localKey]}. Returns 0 when the stride is empty or the key absent.
     */
    private long selectDenseKeyCount(int key, int gen, int genKeyCount) {
        if (key >= genKeyCount) {
            return 0;
        }
        int stride = key / PostingIndexUtils.DENSE_STRIDE;
        int localKey = key % PostingIndexUtils.DENSE_STRIDE;
        long genAddr = valueMem.addressOf(genLookup.getGenFileOffset(gen));
        long strideOff = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
        long nextStrideOff = Unsafe.getLong(genAddr + (long) (stride + 1) * Long.BYTES);
        if (nextStrideOff == strideOff) {
            return 0;
        }
        long strideAddr = genAddr + PostingIndexUtils.strideIndexSize(genKeyCount) + strideOff;
        byte mode = Unsafe.getByte(strideAddr);
        if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
            long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
            int start = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
            int end = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
            return end - start;
        }
        if (mode != PostingIndexUtils.STRIDE_MODE_DELTA) {
            throw CairoException.critical(0).put(INDEX_CORRUPT).put(" [bad stride mode=").put(mode).put(']');
        }
        long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
        return Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
    }

    /**
     * Absolute row id of the 0-based {@code j}-th posting of {@code key} in dense gen {@code gen}.
     * FLAT stride -> single {@code unpackValue} at {@code startCount + j}; DELTA stride -> resolve
     * the per-key blob and delegate to {@link #selectFromKeyBlob}. Caller guarantees
     * {@code 0 <= j < count}.
     */
    private long selectDenseKthValue(int key, int gen, int genKeyCount, int j) {
        int stride = key / PostingIndexUtils.DENSE_STRIDE;
        int localKey = key % PostingIndexUtils.DENSE_STRIDE;
        long genFileOffset = genLookup.getGenFileOffset(gen);
        long genAddr = valueMem.addressOf(genFileOffset);
        long strideOff = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
        int siSize = PostingIndexUtils.strideIndexSize(genKeyCount);
        long strideAddr = genAddr + siSize + strideOff;
        long strideFileOffset = genFileOffset + siSize + strideOff;
        byte mode = Unsafe.getByte(strideAddr);
        int ks = PostingIndexUtils.keysInStride(genKeyCount, stride);
        if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
            int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
            long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
            long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
            int startCount = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
            if (bitWidth == 0) {
                // Stride-wide FoR with zero range: every value equals baseValue.
                return baseValue;
            }
            long dataAddr = strideAddr + PostingIndexUtils.strideFlatHeaderSize(ks);
            return BitpackUtils.unpackValue(dataAddr, startCount + j, bitWidth, baseValue);
        }
        if (mode != PostingIndexUtils.STRIDE_MODE_DELTA) {
            throw CairoException.critical(0).put(INDEX_CORRUPT).put(" [bad stride mode=").put(mode).put(']');
        }
        long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
        long offsetsBase = countsAddr + (long) ks * Integer.BYTES;
        long dataOffset = Unsafe.getLong(offsetsBase + (long) localKey * Long.BYTES);
        long encodedOffset = strideFileOffset + PostingIndexUtils.strideDeltaHeaderSize(ks) + dataOffset;
        return selectFromKeyBlob(encodedOffset, j);
    }

    // Exists so the delta-blob selector is testable against a raw encoded blob, without constructing
    // a file-backed reader. That only works while the impl below stays static; if the selector ever
    // needs instance state, this delegate and its test must be reworked consciously, at compile time.
    @TestOnly
    public static long selectFromDeltaBlobForTesting(long encodedOffset, long baseAddr, int blockCount, int j) {
        return selectFromDeltaBlob(encodedOffset, baseAddr, blockCount, j);
    }

    /**
     * Absolute row id of the 0-based {@code j}-th value in a per-key delta-FoR blob at
     * {@code encodedOffset}. Every block except the final block has exactly
     * {@link PostingIndexUtils#BLOCK_CAPACITY} values, so fixed geometry locates the owning block
     * without reading preceding block counts. The method validates the variable-size final block,
     * then accumulates at most one block's deltas, in O(BLOCK_CAPACITY) time. Static because it
     * reads only the blob it is handed; the ForTesting delegate above relies on that.
     */
    private static long selectFromDeltaBlob(long encodedOffset, long baseAddr, int blockCount, int j) {
        if (blockCount <= 0 || blockCount > PostingIndexUtils.MAX_BLOCK_COUNT || j < 0) {
            return Numbers.LONG_NULL;
        }
        long valueCountsOff = encodedOffset + 4;
        long firstValuesOff = valueCountsOff + blockCount;
        long minDeltasOff = firstValuesOff + (long) blockCount * Long.BYTES;
        long bitWidthsOff = minDeltasOff + (long) blockCount * Long.BYTES;
        long packedOffsetsOff = bitWidthsOff + blockCount;
        long packedDataStartOff = blockCount > 1
                ? packedOffsetsOff + (long) blockCount * Long.BYTES
                : bitWidthsOff + blockCount;

        final int finalBlockCount = Unsafe.getByte(baseAddr + valueCountsOff + blockCount - 1) & 0xFF;
        if (finalBlockCount <= 0 || finalBlockCount > PostingIndexUtils.BLOCK_CAPACITY) {
            return Numbers.LONG_NULL;
        }
        final int b = j / PostingIndexUtils.BLOCK_CAPACITY;
        final int r = j % PostingIndexUtils.BLOCK_CAPACITY;
        if (b >= blockCount || (b == blockCount - 1 && r >= finalBlockCount)) {
            return Numbers.LONG_NULL;
        }
        long firstValue = Unsafe.getLong(baseAddr + firstValuesOff + (long) b * Long.BYTES);
        if (r == 0) {
            return firstValue;
        }
        long minD = Unsafe.getLong(baseAddr + minDeltasOff + (long) b * Long.BYTES);
        int bitWidth = Unsafe.getByte(baseAddr + bitWidthsOff + b) & 0xFF;
        if (bitWidth == 0) {
            // Constant arithmetic progression block: value at in-block index r.
            return firstValue + (long) r * minD;
        }
        long packedOffset = b > 0
                ? Unsafe.getLong(baseAddr + packedOffsetsOff + (long) b * Long.BYTES)
                : 0;
        long packedDataAddr = baseAddr + packedDataStartOff + packedOffset;
        // unpackValue(addr, i, bw, minD) == minD + residual_i == the delta the cursor adds at step i.
        long cum = firstValue;
        for (int i = 0; i < r; i++) {
            cum += BitpackUtils.unpackValue(packedDataAddr, i, bitWidth, minD);
        }
        return cum;
    }

    /**
     * Absolute row id of the 0-based {@code j}-th value in a per-key Elias-Fano blob at
     * {@code encodedOffset}. Selects the {@code j}-th set bit in the high-bits bitset
     * ({@code high = bitPosition - j}) and reads the matching {@code L} low bits at {@code j*L};
     * this is the random-access analogue of the cursor's forward EF chunk decode and the backward
     * reverse decode. O(numHighWords) worst case, typically far less.
     */
    private long selectFromEFBlob(long baseAddr, long encodedOffset, int j) {
        long pos = encodedOffset + 4; // skip EF_FORMAT_SENTINEL
        int totalCount = Unsafe.getInt(baseAddr + pos);
        pos += 4;
        if (j >= totalCount) {
            return Numbers.LONG_NULL;
        }
        int bitsL = Unsafe.getByte(baseAddr + pos) & 0xFF;
        pos += 1;
        long universe = Unsafe.getLong(baseAddr + pos);
        pos += 8;
        long lowOffset = pos;
        long highOffset = pos + PostingIndexUtils.efLowBytesAligned(totalCount, bitsL);
        int numHighWords = (int) ((totalCount + (universe >>> bitsL) + 63) / 64);
        // Find the high-bits word holding the j-th set bit, then its in-word position.
        int consumed = 0;
        for (int w = 0; w < numHighWords; w++) {
            long word = Unsafe.getLong(baseAddr + highOffset + (long) w * 8);
            int bits = Long.bitCount(word);
            if (consumed + bits <= j) {
                consumed += bits;
                continue;
            }
            // The (j - consumed)-th set bit within this word.
            int within = j - consumed;
            long masked = word;
            for (int t = 0; t < within; t++) {
                masked &= masked - 1; // clear lowest set bit
            }
            int trail = Long.numberOfTrailingZeros(masked);
            long high = (long) w * 64 + trail - j; // global set-bit position minus ordinal
            long low = PostingIndexUtils.readBitsWord(baseAddr + lowOffset, (long) j * bitsL, bitsL);
            if (bitsL < 64) {
                low &= (1L << bitsL) - 1;
            }
            return (high << bitsL) | low;
        }
        return Numbers.LONG_NULL;
    }

    /**
     * Dispatches a per-key encoded blob at {@code encodedOffset} to the matching select:
     * EF (sentinel first word) or delta-FoR (positive block count). Returns {@link Numbers#LONG_NULL}
     * for an empty/corrupt blob (the caller's count check makes this unreachable in practice).
     */
    private long selectFromKeyBlob(long encodedOffset, int j) {
        long baseAddr = valueMem.addressOf(0);
        int firstWord = Unsafe.getInt(baseAddr + encodedOffset);
        if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
            return selectFromEFBlob(baseAddr, encodedOffset, j);
        }
        if (firstWord <= 0) {
            return Numbers.LONG_NULL;
        }
        return selectFromDeltaBlob(encodedOffset, baseAddr, firstWord, j);
    }

    /**
     * Count of {@code key}'s postings in sparse gen {@code gen}. Mirrors the cursor's
     * {@code getSparseGenKeyCount}: prefix-sum {@code start = prefixSum[key - minKey]}, then
     * {@code counts[start]}. Returns 0 when the key is out of the gen's key range or absent.
     */
    private long selectSparseKeyCount(int key, int gen, int activeKeyCount) {
        int minKey = genLookup.getGenMinKey(gen);
        int maxKey = genLookup.getGenMaxKey(gen);
        if (key < minKey || key > maxKey) {
            return 0;
        }
        long genFileOffset = genLookup.getGenFileOffset(gen);
        long prefixSumAddr = valueMem.addressOf(genLookup.getGenPrefixSumOffset(gen, valueMem));
        int kk = key - minKey;
        int start = Unsafe.getInt(prefixSumAddr + (long) kk * Integer.BYTES);
        int end = Unsafe.getInt(prefixSumAddr + (long) (kk + 1) * Integer.BYTES);
        // Equivalent to the cursor's start == end empty-key test (PostingIndexFwdReader's
        // loadSparseGenByPrefixSum): prefix sums are monotonic non-decreasing so start > end
        // cannot occur; >= is the same check, kept defensive against a corrupt prefix sum.
        if (start >= end) {
            return 0;
        }
        long countsBase = valueMem.addressOf(genFileOffset) + (long) activeKeyCount * Integer.BYTES;
        return Unsafe.getInt(countsBase + (long) start * Integer.BYTES);
    }

    /**
     * Absolute row id of the 0-based {@code j}-th posting of {@code key} in sparse gen {@code gen}.
     * Resolves the per-key blob via the prefix-sum {@code start} index (mirroring
     * {@code loadSparseGenByPrefixSum}) and delegates to {@link #selectFromKeyBlob}.
     * Caller guarantees {@code 0 <= j < count}.
     */
    private long selectSparseKthValue(int key, int gen, int activeKeyCount, int j) {
        int minKey = genLookup.getGenMinKey(gen);
        long genFileOffset = genLookup.getGenFileOffset(gen);
        long prefixSumAddr = valueMem.addressOf(genLookup.getGenPrefixSumOffset(gen, valueMem));
        int start = Unsafe.getInt(prefixSumAddr + (long) (key - minKey) * Integer.BYTES);
        long genAddr = valueMem.addressOf(genFileOffset);
        long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;
        long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
        long dataOffset = Unsafe.getLong(offsetsBase + (long) start * Long.BYTES);
        long encodedOffset = genFileOffset + PostingIndexUtils.genHeaderSizeSparse(activeKeyCount) + dataOffset;
        return selectFromKeyBlob(encodedOffset, j);
    }

    /**
     * Whether rows from {@code minValue} on have {@code key}, the one of NULL, as the column has no values for them.
     */
    protected final boolean hasImplicitNulls(int key, long minValue) {
        return key == 0 && columnTop > 0 && minValue < columnTop;
    }

    protected static long readVarBlockOffset(long offsetsAddr, int ordinal, boolean longOffsets) {
        if (longOffsets) {
            return Unsafe.getLong(offsetsAddr + (long) ordinal * Long.BYTES);
        }
        // Zero-extend to long; offsets in int blocks are non-negative.
        return Unsafe.getInt(offsetsAddr + (long) ordinal * Integer.BYTES) & 0xFFFFFFFFL;
    }

    protected static long varBlockOffsetsSize(int count, boolean longOffsets) {
        return (long) (count + 1) * (longOffsets ? Long.BYTES : Integer.BYTES);
    }

    /**
     * Warms the mappings and sparse sidecar offsets for the selected keys without decoding their row IDs.
     */
    public void prepareForDetachedReads(DirectIntList keys, int[] requiredCoverColumns) {
        warmMappings(requiredCoverColumns);
        if (coverCount > 0 && genLookup.anySparseGen()) {
            sidecarPrefixSum.prepareForFreeze(genLookup.getCacheVersion(), genCount, TEST_FROZEN_BASE_ORDINAL_OBSERVER.get());
            for (long i = 0, n = keys.size(); i < n; i++) {
                populateCacheForKeyInternal(keys.get(i));
            }
        }
    }

    public void prepareForDetachedReads(int[] keys, int keyCount, int[] requiredCoverColumns) {
        warmMappings(requiredCoverColumns);
        if (coverCount > 0 && genLookup.anySparseGen()) {
            sidecarPrefixSum.prepareForFreeze(genLookup.getCacheVersion(), genCount, TEST_FROZEN_BASE_ORDINAL_OBSERVER.get());
            for (int i = 0; i < keyCount; i++) {
                populateCacheForKeyInternal(keys[i]);
            }
        }
    }

    /**
     * Single-threaded warm-up so the reader can later be read concurrently by N worker
     * cursors without any of them mutating shared state. For each key, drives a full cursor
     * pass to natural exhaustion (populates the idempotent genLookup cache so later same-key
     * cursors run read-only), pre-opens required sidecars, and pre-extends valueMem to its full
     * published size so iteration-time extend() calls become no-ops.
     */
    public void warmForKeys(int[] keys, int[] requiredCoverColumns) {
        warmMappings(requiredCoverColumns);
        for (int i = 0, n = keys.length; i < n; i++) {
            warmCacheForKey(keys[i], requiredCoverColumns);
        }
    }

    private void warmMappings(int[] requiredCoverColumns) {
        reloadConditionally();
        if (valueMemSize > 0) {
            valueMem.extend(valueMemSize);
        }
        openRequiredSidecars(requiredCoverColumns);
    }

    private void warmCacheForKey(int key, int[] requiredCoverColumns) {
        if (key < 0) {
            return;
        }
        // Open a cursor over the full key range and iterate to natural exhaustion:
        // the genLookup cache is only committed (putCacheEntries) when the gen walk
        // reaches its end, so we must not stop early. Closing the cursor returns it
        // to the reader's free list, which is safe because warming is single-threaded.
        try (RowCursor cursor = getCursor(key, 0, Long.MAX_VALUE, requiredCoverColumns)) {
            while (cursor.hasNext()) {
                cursor.next();
            }
        }
    }

    protected void ensureSidecarOpen(int c) {
        MemoryMR mem = sidecarMems.getQuick(c);
        long publishedEnd = publishedEnd(c);
        if (publishedEnd <= 0) {
            // Writer has not (yet) published any sidecar bytes for this slot.
            // Nothing safe to map.
            return;
        }
        if (mem.size() >= publishedEnd) {
            return;
        }
        if (mem.size() > 0) {
            // The writer appended a gen to the file since it was mapped.
            ((MemoryCMR) mem).changeSize(publishedEnd);
            checkSidecarLength(mem, publishedEnd);
            return;
        }
        int pLen = sidecarBasePath.size();
        try {
            LPSZ pcFile = PostingIndexUtils.coverDataFileName(
                    sidecarBasePath.trimTo(pLen),
                    indexColumnName,
                    c,
                    columnTxn,
                    sidecarCovTs.getQuick(c),
                    valueFileTxn
            );
            if (!ff.exists(pcFile)) {
                // The writer published bytes for this slot, so the file must exist: a miss would read as NULLs.
                // No ENOENT errno: callers treat that as a transient or dropped-file condition, and this is neither.
                throw CairoException.critical(0)
                        .put("covering index data is missing, rebuild the index or use the no_covering hint [file=")
                        .put(pcFile).put(']');
            }
            // Use the chain-published end offset rather than ff.length(fd):
            // the file may be page-pre-allocated past valid data, and the
            // chain's value is the only authoritative upper bound that's
            // ordered with the seqlock that brought us here.
            mem.of(ff, pcFile, ff.getMapPageSize(), publishedEnd, MemoryTag.MMAP_INDEX_READER, CairoConfiguration.O_NONE, -1);
            checkSidecarLength(mem, publishedEnd);
        } finally {
            sidecarBasePath.trimTo(pLen);
        }
    }

    // Single-owner pooling gate. One logical owner at a time drives a posting
    // reader and its pooled cursors, but that owner is not pinned to one OS
    // thread: suspendable queries (HTTP exports, pgwire fragments) migrate the
    // connection -- and the TableReader it holds -- across worker threads
    // between fragments, with the event loop serializing the handoff. A cursor
    // checked out on one worker can therefore legitimately close on another.
    // getCursor() records its thread via stampOperatingThread(); each cursor
    // close() consults this method (via AbstractCoveringCursor.canRepool) to
    // decide whether re-pooling is safe -- "isOpen() then freeCursors.add(this)"
    // is a non-atomic check-then-act on a plain ObjList, so it must stay
    // serialized with getCursor() on the stamping thread. Off-thread closes
    // skip the pool and free the cursor-local buffers directly, which touches
    // no reader-shared state.
    //
    // This gate is defense-in-depth, not a concurrency primitive. The field is
    // a plain long: a stale closer (a cursor that outlives its reader's
    // release to the reader pool) can still pass the gate by closing on the
    // original stamping thread before the new owner's first getCursor()
    // re-stamps, and even after a re-stamp the JMM lets the stale closer read
    // its own older stamp. Correctness for the pooled-reader case relies on
    // every close path freeing row cursors BEFORE the frame cursor releases
    // the TableReader (CoveringIndexRecordCursorFactory.CoveringCursor.close(),
    // closePendingCursor(), closeMergeCursors()); the gate merely narrows the
    // window when that ordering is broken. Making the field volatile would fix
    // only the visibility half, not the before-re-stamp timing, so it stays
    // plain.
    protected boolean isOperatingThread() {
        return operatingThreadId == Thread.currentThread().threadId();
    }

    protected void openRequiredSidecars(int[] requiredCoverColumns) {
        if (coverCount == 0) {
            return;
        }
        if (frozen) {
            // Parallel decode in progress. warmForKeys (single-threaded, pre-freeze)
            // already opened every required sidecar and populated coveredAvailable[]
            // for the query's full cover-column set. Detached worker cursors call this
            // from N threads concurrently, so it MUST NOT mutate the shared reader state
            // here: zeroing-then-rewriting coveredAvailable[] would race sibling workers
            // and momentarily publish a false availability. The array is already correct,
            // so this is a no-op while frozen.
            assert hasPreparedCoveringColumns(requiredCoverColumns)
                    : "frozen reader missing a warm-opened sidecar for the requested cover columns";
            return;
        }
        if (coveredAvailable == null || coveredAvailable.length < coverCount) {
            coveredAvailable = new boolean[coverCount];
        } else {
            for (int i = 0; i < coverCount; i++) {
                coveredAvailable[i] = false;
            }
        }
        if (requiredCoverColumns == null) {
            return;
        }
        for (int c : requiredCoverColumns) {
            if (c >= 0 && c < coverCount) {
                ensureSidecarOpen(c);
                coveredAvailable[c] = sidecarMems.getQuick(c).getFd() != -1;
            }
        }
    }

    protected void stampOperatingThread() {
        operatingThreadId = Thread.currentThread().threadId();
    }

    public boolean hasPreparedCoveringColumns(int[] requiredCoverColumns) {
        if (requiredCoverColumns == null || requiredCoverColumns.length == 0) {
            return true;
        }
        if (coveredAvailable == null) {
            return false;
        }
        for (int c : requiredCoverColumns) {
            if (c >= 0 && (c >= coverCount || !coveredAvailable[c])) {
                return false;
            }
        }
        return true;
    }

    private static void checkTextRange(long lo, long hi, long size) {
        if (lo < 0 || hi < lo || hi > size) {
            throw corruptSidecar("end of the texts", hi);
        }
    }

    private static CairoException corruptBlock(int includeIdx) {
        return corruptSidecar("block of covered column", includeIdx);
    }

    private static CairoException corruptSidecar(CharSequence what, long value) {
        return CairoException.critical(0).put(INDEX_CORRUPT).put(", rebuild the index or use the no_covering hint [").put(what).put('=').put(value).put(']');
    }

    // Whether the count that a block starts with ends behind the limit, or the offset is negative.
    private static boolean isBlockOutside(long offset, long limit) {
        return offset < 0 || offset > limit - Integer.BYTES;
    }

    private boolean allRequiredSidecarsOpen(int[] requiredCoverColumns) {
        if (coveredAvailable == null) {
            return false;
        }
        for (int c : requiredCoverColumns) {
            if (c >= 0 && c < coverCount) {
                final MemoryMR mem = c < sidecarMems.size() ? sidecarMems.getQuick(c) : null;
                if (!coveredAvailable[c] || mem == null || mem.getFd() == -1 || mem.size() < publishedEnd(c)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Closes the mapping and fails when the file ends before the bytes that the chain publishes: a read of the mapping behind
     * the end of its file would end the process.
     */
    private void checkSidecarLength(MemoryMR mem, long publishedEnd) {
        final long length = ff.length(mem.getFd());
        if (length < publishedEnd) {
            mem.close();
            throw corruptSidecar("covering file length", length).put(" [expected=").put(publishedEnd).put(']');
        }
    }

    // The bytes that the chain publishes of the file of a covered column, 0 for none.
    private long publishedEnd(int c) {
        return c < sidecarFileEndOffsets.size() ? sidecarFileEndOffsets.getQuick(c) : 0;
    }

    protected abstract static class AbstractCoveringCursor implements CoveringRowCursor {
        protected final LongList currentGenSidecarOffsets = new LongList();
        protected final DirectString stringViewA = new DirectString();
        protected final DirectString stringViewB = new DirectString();
        protected final DirectUtf8String varcharViewA = new DirectUtf8String();
        protected final DirectUtf8String varcharViewB = new DirectUtf8String();
        protected AbstractPostingIndexReader owner;
        protected @Nullable int[] activeCoverColumns;
        protected boolean isSingleRow;
        protected boolean isSkippingSidecarCache;
        protected int cachedKeyBlockStride = -1;
        protected int cachedSidecarIdx;
        private int singleCachedGenKeyCount = -1;
        protected int singleCachedStride = -1;
        private @Nullable int[] singleCachedCoverColumns;
        private int[] singleColTypes;
        private long[] singleDataBaseAddrs;
        private long[] singleDataLimits;
        private long[] singleKeyOffsetsAddrs;
        private int singleStrideKs;
        protected int cursorGenCount;
        protected long decodeWorkspaceAddr;
        protected int decodeWorkspaceCapacity;
        protected int denseVarKeyStartCount;
        protected long[] fsstCachedBlockBases;
        // First ordinal of the currently-decoded chunk for each cover column,
        // or -1 if no chunk is decoded for this block. Used together with
        // fsstCachedBlockBases to address the chunk cache.
        protected long[] fsstCachedChunkStarts;
        protected long[] fsstDecoderAddrs;
        protected long[] fsstDstAddrs;
        protected long[] fsstDstCapacities;
        protected long[] fsstOffsetsAddrs;
        protected long[] fsstOffsetsCapacities;
        protected boolean isCurrentGenDense;
        // True while this cursor sits in its reader's free-cursor pool; the
        // pooling close() sets it, the getCursor() pop clears it.
        protected boolean isPooled;
        protected long[] keyBlockAddrs;
        protected int requestedKey;
        protected int sealedGenKeyCount;
        protected int sidecarOrdinal;
        protected int sidecarStrideKeyStart;
        private int runFirst;
        private int runSize;
        private int runStep;
        private final ObjList<BorrowedArray> arrayViews = new ObjList<>();
        private final ObjList<DirectBinarySequence> binViews = new ObjList<>();
        private final CoveredValues text = new CoveredValues();
        private long[] colCacheAddrs;
        private long[] colCacheBlockAddrs;
        private int[] colCacheCapacities;
        private long[] colPointBlockAddrs;
        private long varValueAddr;
        private long varValueSize;

        protected AbstractCoveringCursor(AbstractPostingIndexReader owner) {
            this.owner = owner;
        }

        protected void rebindOwner(AbstractPostingIndexReader nextOwner) {
            if (this.owner != nextOwner) {
                this.owner = nextOwner;
                resetCoveringState();
                if (keyBlockAddrs != null) {
                    Arrays.fill(keyBlockAddrs, 0L);
                }
                if (fsstCachedBlockBases != null) {
                    Arrays.fill(fsstCachedBlockBases, -1L);
                    Arrays.fill(fsstCachedChunkStarts, -1L);
                }
            }
        }

        @Override
        public void locateTexts(int includeIdx, int first, int count, CoveredValues target) {
            assert first >= 0 && count > 0 && first + count <= runSize;
            if (runFirst < 0) {
                target.ofNulls(count);
                return;
            }
            locateTexts(includeIdx, runFirst + first * runStep, count, runStep < 0, target);
        }

        @Override
        public void locateValues(int includeIdx, int first, int count, CoveredValues target) {
            assert first >= 0 && count > 0 && first + count <= runSize;
            target.ofNulls(count);
            if (runFirst < 0) {
                return;
            }
            final MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return;
            }
            if (isCurrentGenDense) {
                target.address = keyBlock(includeIdx);
                target.isPacked = true;
            } else {
                target.address = mem.addressOf(0) + genSidecarOffset(includeIdx) + Integer.BYTES;
            }
            target.first = runStep < 0 ? runFirst - first - count + 1 : runFirst + first;
            target.size = mem.addressOf(0) + mem.size() - target.address;
        }

        @Override
        public int nextRows(long address, int count, int rowOffset) {
            int written = 0;
            while (written < count && hasNext()) {
                Unsafe.putInt(address + ((long) written++ << 2), (int) next() + rowOffset);
                written += takeDecoded(address + ((long) written << 2), count - written, rowOffset);
            }
            return written;
        }

        @Override
        public void positionInRun(int row) {
            assert row >= 0 && row < runSize;
            cachedSidecarIdx = runFirst + row * runStep;
        }

        @Override
        public int readSingle() {
            if (hasNext()) {
                runFirst = cachedSidecarIdx;
                runSize = 1;
                runStep = 1;
                return (int) next();
            }
            runSize = 0;
            return -1;
        }

        @Override
        public int readRun(long address, int count, int rowOffset) {
            assert count > 0;
            int size = 0;
            if (hasNext()) {
                runFirst = cachedSidecarIdx;
                do {
                    Unsafe.putInt(address + ((long) size++ << 2), (int) next() + rowOffset);
                    size += takeDecoded(address + ((long) size << 2), count - size, rowOffset);
                } while (size < count && hasNextInGeneration());
                runStep = cachedSidecarIdx < runFirst ? -1 : 1;
                assert cachedSidecarIdx == runFirst + (size - 1) * runStep;
            }
            runSize = size;
            return size;
        }

        protected abstract boolean hasNextInGeneration();

        /**
         * Writes the rows that follow the last one and need no decode, at most {@code count}, as INTs at {@code address},
         * each plus {@code rowOffset}, and returns their number. The rows count from the first of the range, as those of
         * {@link #next()} do.
         */
        protected abstract int takeDecoded(long address, int count, int rowOffset);

        @Override
        public ArrayView getCoveredArray(int includeIdx, int columnType) {
            return getVarSidecarArray(includeIdx, columnType);
        }

        @Override
        public BinarySequence getCoveredBin(int includeIdx) {
            return getVarSidecarBin(includeIdx);
        }

        @Override
        public long getCoveredBinLen(int includeIdx) {
            return getVarSidecarBinLen(includeIdx);
        }

        @Override
        public byte getCoveredByte(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarByte(includeIdx);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return 0;
            }
            if (ensureColumnDecoded(includeIdx)) {
                return Unsafe.getByte(colCacheAddrs[includeIdx] + idx);
            }
            return CoveringCompressor.readByteAt(block, idx);
        }

        @Override
        public double getCoveredDouble(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarDouble(includeIdx);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Double.NaN;
            }
            if (ensureColumnDecoded(includeIdx)) {
                return Unsafe.getDouble(colCacheAddrs[includeIdx] + (long) idx * Double.BYTES);
            }
            return CoveringCompressor.readDoubleAt(block, idx);
        }

        @Override
        public float getCoveredFloat(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarFloat(includeIdx);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Float.NaN;
            }
            if (ensureColumnDecoded(includeIdx)) {
                return Unsafe.getFloat(colCacheAddrs[includeIdx] + (long) idx * Float.BYTES);
            }
            return CoveringCompressor.readFloatAt(block, idx);
        }

        @Override
        public int getCoveredInt(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarInt(includeIdx);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.INT_NULL;
            }
            if (ensureColumnDecoded(includeIdx)) {
                return Unsafe.getInt(colCacheAddrs[includeIdx] + (long) idx * Integer.BYTES);
            }
            return CoveringCompressor.readIntAt(block, idx);
        }

        @Override
        public long getCoveredLong(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarLong(includeIdx);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.LONG_NULL;
            }
            if (ensureColumnDecoded(includeIdx)) {
                return Unsafe.getLong(colCacheAddrs[includeIdx] + (long) idx * Long.BYTES);
            }
            return CoveringCompressor.readLongAt(block, idx);
        }

        @Override
        public long getCoveredLong128Hi(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarMultiLong(includeIdx, 16, 1);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.LONG_NULL;
            }
            // UUID/DECIMAL128: raw 16 bytes per value, skip 4-byte count header
            return Unsafe.getLong(block + 4 + (long) idx * 16 + 8);
        }

        @Override
        public long getCoveredLong128Lo(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarMultiLong(includeIdx, 16, 0);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.LONG_NULL;
            }
            return Unsafe.getLong(block + 4 + (long) idx * 16);
        }

        @Override
        public long getCoveredLong256_0(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarMultiLong(includeIdx, 32, 0);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.LONG_NULL;
            }
            return Unsafe.getLong(block + 4 + (long) idx * 32);
        }

        @Override
        public long getCoveredLong256_1(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarMultiLong(includeIdx, 32, 1);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.LONG_NULL;
            }
            return Unsafe.getLong(block + 4 + (long) idx * 32 + 8);
        }

        @Override
        public long getCoveredLong256_2(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarMultiLong(includeIdx, 32, 2);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.LONG_NULL;
            }
            return Unsafe.getLong(block + 4 + (long) idx * 32 + 16);
        }

        @Override
        public long getCoveredLong256_3(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarMultiLong(includeIdx, 32, 3);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return Numbers.LONG_NULL;
            }
            return Unsafe.getLong(block + 4 + (long) idx * 32 + 24);
        }

        @Override
        public short getCoveredShort(int includeIdx) {
            if (!isCurrentGenDense) {
                return getRawSidecarShort(includeIdx);
            }
            int idx = cachedSidecarIdx;
            final long block = keyBlock(includeIdx);
            if (idx < 0 || block == 0) {
                return 0;
            }
            if (ensureColumnDecoded(includeIdx)) {
                return Unsafe.getShort(colCacheAddrs[includeIdx] + (long) idx * Short.BYTES);
            }
            return CoveringCompressor.readShortAt(block, idx);
        }

        @Override
        public CharSequence getCoveredStrA(int includeIdx) {
            return getVarSidecarStr(includeIdx, stringViewA);
        }

        @Override
        public CharSequence getCoveredStrB(int includeIdx) {
            return getVarSidecarStr(includeIdx, stringViewB);
        }

        @Override
        public Utf8Sequence getCoveredVarcharA(int includeIdx) {
            return getVarSidecarUtf8(includeIdx, varcharViewA);
        }

        @Override
        public Utf8Sequence getCoveredVarcharB(int includeIdx) {
            return getVarSidecarUtf8(includeIdx, varcharViewB);
        }

        @Override
        public boolean isCoveredAvailable(int includeIdx) {
            return includeIdx >= 0 && includeIdx < owner.coverCount
                    && owner.coveredAvailable != null && owner.coveredAvailable[includeIdx];
        }

        @Override
        public long seekToLast() {
            throw new UnsupportedOperationException(
                    "seekToLast: use a backward index reader; forward iteration is O(n)");
        }

        @Override
        public long size() {
            if (requestedKey < 0) {
                return 0;
            }
            // Per-gen classification when the chain entry advertises a tracked
            // coverage: CLEAN gens (max <= entryMaxValue) contribute their count,
            // ALL_DIRTY gens (min > entryMaxValue) contribute zero, MIXED gens
            // force a -1 bail so the caller falls back to the clamped iteration.
            // entryMaxValue == -1 means an empty chain entry where no clamping
            // applies; the original count fast path is taken verbatim.
            long total = 0;
            for (int g = 0; g < cursorGenCount; g++) {
                int gkc = owner.genLookup.getGenKeyCount(g);
                if (gkc >= 0) {
                    if (owner.entryMaxValue >= 0) {
                        long minV = peekDenseKeyMinValue(g, gkc);
                        if (minV < 0) {
                            continue;
                        }
                        if (minV > owner.entryMaxValue) {
                            continue;
                        }
                        long maxV = peekDenseKeyMaxValueUpperBound(g, gkc);
                        if (maxV > owner.entryMaxValue) {
                            return -1;
                        }
                    }
                    total += getDenseGenKeyCount(g, gkc);
                } else if (!owner.genLookup.notContainKey(owner.valueMem, g, requestedKey)) {
                    int activeKeyCount = -gkc;
                    if (owner.entryMaxValue >= 0) {
                        long minV = peekSparseKeyMinValue(g, activeKeyCount);
                        if (minV < 0) {
                            continue;
                        }
                        if (minV > owner.entryMaxValue) {
                            continue;
                        }
                        long maxV = peekSparseKeyMaxValueUpperBound(g, activeKeyCount);
                        if (maxV > owner.entryMaxValue) {
                            return -1;
                        }
                    }
                    total += getSparseGenKeyCount(g);
                }
            }
            return total;
        }

        // Preserve the native variable payload, including null/empty markers, during a cover merge.
        void appendCoveredVar(int includeIdx, MemoryMARW destination) {
            if (resolveVarSidecar(includeIdx)) {
                destination.putBlockOfBytes(varValueAddr, varValueSize);
            }
        }

        private BorrowedArray arrayView(int includeIdx) {
            if (arrayViews.getQuiet(includeIdx) == null) {
                arrayViews.extendAndSet(includeIdx, new BorrowedArray());
            }
            return arrayViews.getQuick(includeIdx);
        }

        private DirectBinarySequence binView(int includeIdx) {
            if (binViews.getQuiet(includeIdx) == null) {
                binViews.extendAndSet(includeIdx, new DirectBinarySequence());
            }
            return binViews.getQuick(includeIdx);
        }

        // Decodes the texts of the chunk that has the one at the ordinal, unless the last read did: the offsets of the chunk go
        // to fsstOffsetsAddrs[includeIdx], where callers index with (ordinal - fsstCachedChunkStarts[includeIdx]), and its
        // bytes to fsstDstAddrs[includeIdx]. A block imports its table of symbols once, and a chunk bounds the memory that a
        // read takes: some tens of KiB in typical workloads, where a whole block may need gigabytes.
        private void decodeFsstChunk(MemoryMR mem, long blockBase, int count, int ordinal, int includeIdx, boolean longOffsets) {
            ensureFsstCacheCapacity();
            // Compute the chunk that owns this ordinal. CHUNK_SIZE is a
            // power of two so the divide and modulo both compile to shifts.
            final int chunkStart = (ordinal / FSST_DECODE_CHUNK_SIZE) * FSST_DECODE_CHUNK_SIZE;

            // Fast path: same block and same chunk as last access.
            if (fsstCachedBlockBases[includeIdx] == blockBase
                    && fsstCachedChunkStarts[includeIdx] == chunkStart) {
                return;
            }

            long pos = blockBase + Integer.BYTES;
            int tableLen = Unsafe.getShort(mem.addressOf(pos)) & 0xFFFF;
            long tableBase = pos + Short.BYTES;
            long offsetsBase = tableBase + tableLen;
            long dataBase = offsetsBase + varBlockOffsetsSize(count, longOffsets);
            if (dataBase > mem.size()) {
                throw corruptSidecar("end of the texts' offsets", dataBase);
            }
            int srcOffsetsWidth = longOffsets ? Long.BYTES : Integer.BYTES;

            // Re-import the symbol table only when the block changed. The
            // table is small (<= FSST_MAXHEADER, ~2 KiB) and reusable across
            // every chunk inside this block.
            if (fsstCachedBlockBases[includeIdx] != blockBase) {
                fsstCachedBlockBases[includeIdx] = -1;
                long decoderAddr = fsstDecoderAddrs[includeIdx];
                if (decoderAddr == 0) {
                    decoderAddr = Unsafe.malloc(FSSTNative.DECODER_STRUCT_SIZE, MemoryTag.NATIVE_INDEX_READER);
                    fsstDecoderAddrs[includeIdx] = decoderAddr;
                }
                final long tableAddr = mem.addressOf(tableBase);
                if (!FSSTNative.isTable(tableAddr, tableLen) || FSSTNative.importTable(decoderAddr, tableAddr) < 0) {
                    throw corruptSidecar("table of symbols", tableLen);
                }
                fsstCachedBlockBases[includeIdx] = blockBase;
            }
            // The buffers lose the chunk they have.
            fsstCachedChunkStarts[includeIdx] = -1;

            // chunkCount is the number of values in this chunk. The last
            // chunk is short when count is not a multiple of CHUNK_SIZE.
            final int chunkCount = Math.min(FSST_DECODE_CHUNK_SIZE, count - chunkStart);

            // Offsets buffer for this chunk: (chunkCount + 1) longs.
            // Bounded to (CHUNK_SIZE + 1) * 8 = ~2 KiB.
            long offsetsBytes = (long) (chunkCount + 1) * Long.BYTES;
            if (fsstOffsetsCapacities[includeIdx] < offsetsBytes) {
                fsstOffsetsAddrs[includeIdx] = Unsafe.realloc(
                        fsstOffsetsAddrs[includeIdx], fsstOffsetsCapacities[includeIdx],
                        offsetsBytes, MemoryTag.NATIVE_INDEX_READER);
                fsstOffsetsCapacities[includeIdx] = offsetsBytes;
            }

            // Pointer-shift the source offsets so the JNI sees the chunk's
            // slice as a self-contained block; dataAddr stays at the absolute
            // compressed-bytes base so fsst_decompress reads from the right
            // file position.
            long offsetsAddr = mem.addressOf(offsetsBase);
            long compressedChunkStart = readVarBlockOffset(offsetsAddr, chunkStart, longOffsets);
            long compressedChunkEnd = readVarBlockOffset(offsetsAddr, chunkStart + chunkCount, longOffsets);
            checkTextRange(compressedChunkStart, compressedChunkEnd, mem.size() - dataBase);
            for (int i = 0; i < chunkCount; i++) {
                checkTextRange(
                        readVarBlockOffset(offsetsAddr, chunkStart + i, longOffsets),
                        readVarBlockOffset(offsetsAddr, chunkStart + i + 1, longOffsets),
                        compressedChunkEnd
                );
            }
            // A code stands for 8 bytes at most. Floor at 256 bytes for very
            // short chunks.
            long dstCap = Math.max((compressedChunkEnd - compressedChunkStart) * 8L, 256L);
            if (fsstDstCapacities[includeIdx] < dstCap) {
                fsstDstAddrs[includeIdx] = Unsafe.realloc(
                        fsstDstAddrs[includeIdx], fsstDstCapacities[includeIdx],
                        dstCap, MemoryTag.NATIVE_INDEX_READER);
                fsstDstCapacities[includeIdx] = dstCap;
            }
            long decoded = FSSTNative.decompressBlock(
                    fsstDecoderAddrs[includeIdx],
                    mem.addressOf(0) + dataBase, offsetsAddr + (long) chunkStart * srcOffsetsWidth, srcOffsetsWidth, chunkCount,
                    fsstDstAddrs[includeIdx], fsstDstCapacities[includeIdx],
                    fsstOffsetsAddrs[includeIdx]
            );
            if (decoded < 0) {
                throw corruptSidecar("FSST compressed chunk", decoded);
            }
            fsstCachedChunkStarts[includeIdx] = chunkStart;
        }

        private void ensureFsstCacheCapacity() {
            if (fsstCachedBlockBases == null) {
                fsstCachedBlockBases = new long[owner.coverCount];
                Arrays.fill(fsstCachedBlockBases, -1L);
                fsstCachedChunkStarts = new long[owner.coverCount];
                Arrays.fill(fsstCachedChunkStarts, -1L);
                fsstDecoderAddrs = new long[owner.coverCount];
                fsstDstAddrs = new long[owner.coverCount];
                fsstDstCapacities = new long[owner.coverCount];
                fsstOffsetsAddrs = new long[owner.coverCount];
                fsstOffsetsCapacities = new long[owner.coverCount];
            } else if (fsstCachedBlockBases.length < owner.coverCount) {
                final int oldLen = fsstCachedBlockBases.length;
                fsstCachedBlockBases = Arrays.copyOf(fsstCachedBlockBases, owner.coverCount);
                Arrays.fill(fsstCachedBlockBases, oldLen, owner.coverCount, -1L);
                fsstCachedChunkStarts = Arrays.copyOf(fsstCachedChunkStarts, owner.coverCount);
                Arrays.fill(fsstCachedChunkStarts, oldLen, owner.coverCount, -1L);
                fsstDecoderAddrs = Arrays.copyOf(fsstDecoderAddrs, owner.coverCount);
                fsstDstAddrs = Arrays.copyOf(fsstDstAddrs, owner.coverCount);
                fsstDstCapacities = Arrays.copyOf(fsstDstCapacities, owner.coverCount);
                fsstOffsetsAddrs = Arrays.copyOf(fsstOffsetsAddrs, owner.coverCount);
                fsstOffsetsCapacities = Arrays.copyOf(fsstOffsetsCapacities, owner.coverCount);
            }
        }

        private long findDenseVarBlockBase(int includeIdx) {
            if (includeIdx >= owner.sidecarMems.size() || sealedGenKeyCount <= 0) {
                return -1;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return -1;
            }
            int stride = requestedKey / PostingIndexUtils.DENSE_STRIDE;
            int siSize = PostingIndexUtils.strideIndexSize(sealedGenKeyCount);
            long strideIdxOffset = PostingIndexUtils.PC_HEADER_SIZE + (long) stride * Long.BYTES;
            // Read this stride's offset and the next one. The stride index has
            // strideCount + 1 entries, so reading [stride+1] is in-bounds for
            // any stride < strideCount.
            if (strideIdxOffset + 2 * Long.BYTES > mem.size()) {
                return -1;
            }
            long strideOff = Unsafe.getLong(mem.addressOf(strideIdxOffset));
            long nextStrideOff = Unsafe.getLong(mem.addressOf(strideIdxOffset + Long.BYTES));
            // Empty stride: writer records strideOff[s] == strideOff[s+1] when
            // the stride contributed no bytes. Returning siSize + strideOff
            // would land in the next stride's data — see the patched peer at
            // getDenseGenKeyCount(). Mirrors that guard.
            if (nextStrideOff == strideOff) {
                return -1;
            }
            if (isBlockOutside(strideOff, mem.size() - siSize)) {
                throw corruptBlock(includeIdx);
            }
            return siSize + strideOff;
        }

        // The address of the values that a covered column of a fixed width has of the key, 0 where the file has none, or
        // DAMAGED_BLOCK: the cursor looks for the values of every column that is open, also of those that its caller does not
        // read, so a damaged one fails when a value of it is read.
        private long findKeyBlock(int includeIdx, int stride, int localKey, int siSize, int ks) {
            final MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            final int columnType = owner.sidecarColumnTypes.getQuick(includeIdx);
            final long strideIdxOffset = PostingIndexUtils.PC_HEADER_SIZE + (long) stride * Long.BYTES;
            // Need both this stride's offset and the next one for the
            // empty-stride guard. The stride index has strideCount + 1
            // entries so reading [stride+1] is in-bounds.
            if (ColumnType.isVarSize(columnType) || strideIdxOffset + 2 * Long.BYTES > mem.size()) {
                return 0;
            }
            final long strideOff = mem.getLong(strideIdxOffset);
            // Empty stride: writer records strideOff[s] == strideOff[s+1]
            // when the stride contributed no bytes. Continuing would
            // interpret the next stride's keyOffsets as ours and yield
            // garbage keyBlockStart pointers. Mirrors the patched peer at
            // PostingIndexFwdReader/BwdReader.
            if (mem.getLong(strideIdxOffset + Long.BYTES) == strideOff) {
                return 0;
            }
            final long keyOffsetsSize = (long) ks * Long.BYTES;
            if (isBlockOutside(strideOff, mem.size() - siSize - keyOffsetsSize)) {
                return DAMAGED_BLOCK;
            }
            final long keyOffsetsStart = siSize + strideOff;
            final long keyBlockOff = mem.getLong(keyOffsetsStart + (long) localKey * Long.BYTES);
            final long limit = mem.size() - keyOffsetsStart - keyOffsetsSize;
            if (isBlockOutside(keyBlockOff, limit)) {
                return DAMAGED_BLOCK;
            }
            final long address = mem.addressOf(keyOffsetsStart + keyOffsetsSize + keyBlockOff);
            return CoveringCompressor.isBlock(address, limit - keyBlockOff, columnType) ? address : DAMAGED_BLOCK;
        }

        private void freeFsstCache() {
            if (fsstCachedBlockBases == null) {
                return;
            }
            for (int i = 0, n = fsstCachedBlockBases.length; i < n; i++) {
                if (fsstDecoderAddrs[i] != 0) {
                    Unsafe.free(fsstDecoderAddrs[i], FSSTNative.DECODER_STRUCT_SIZE, MemoryTag.NATIVE_INDEX_READER);
                    fsstDecoderAddrs[i] = 0;
                }
                if (fsstDstAddrs[i] != 0) {
                    Unsafe.free(fsstDstAddrs[i], fsstDstCapacities[i], MemoryTag.NATIVE_INDEX_READER);
                    fsstDstAddrs[i] = 0;
                    fsstDstCapacities[i] = 0;
                }
                if (fsstOffsetsAddrs[i] != 0) {
                    Unsafe.free(fsstOffsetsAddrs[i], fsstOffsetsCapacities[i], MemoryTag.NATIVE_INDEX_READER);
                    fsstOffsetsAddrs[i] = 0;
                    fsstOffsetsCapacities[i] = 0;
                }
                fsstCachedBlockBases[i] = -1;
                fsstCachedChunkStarts[i] = -1;
            }
        }

        private int getDenseGenKeyCount(int gen, int genKeyCount) {
            if (requestedKey >= genKeyCount) {
                return 0;
            }
            int stride = requestedKey / PostingIndexUtils.DENSE_STRIDE;
            int localKey = requestedKey % PostingIndexUtils.DENSE_STRIDE;
            long genAddr = owner.valueMem.addressOf(owner.genLookup.getGenFileOffset(gen));
            long strideOff = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
            long nextStrideOff = Unsafe.getLong(genAddr + (long) (stride + 1) * Long.BYTES);
            // Empty stride in this gen: writer records strideOff[s] == strideOff[s+1].
            // Reading on would interpret the next stride's bytes here.
            if (nextStrideOff == strideOff) {
                return 0;
            }
            long strideAddr = genAddr + PostingIndexUtils.strideIndexSize(genKeyCount) + strideOff;
            byte mode = Unsafe.getByte(strideAddr);
            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                int start = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                int end = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
                return end - start;
            }
            if (mode != PostingIndexUtils.STRIDE_MODE_DELTA) {
                throw CairoException.critical(0).put(INDEX_CORRUPT).put(" [bad stride mode=").put(mode).put(']');
            }
            long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
            return Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
        }

        private long genSidecarOffset(int includeIdx) {
            final long offset = currentGenSidecarOffsets.getQuick(includeIdx);
            if (offset == DAMAGED_BLOCK) {
                throw corruptBlock(includeIdx);
            }
            return offset;
        }

        private byte getRawSidecarByte(int includeIdx) {
            if (cachedSidecarIdx < 0) {
                return 0;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return 0;
            }
            long addr = mem.addressOf(genSidecarOffset(includeIdx) + 4 + (long) cachedSidecarIdx * Byte.BYTES);
            return Unsafe.getByte(addr);
        }

        private double getRawSidecarDouble(int includeIdx) {
            if (cachedSidecarIdx < 0) {
                return Double.NaN;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return Double.NaN;
            }
            long addr = mem.addressOf(genSidecarOffset(includeIdx) + 4 + (long) cachedSidecarIdx * Double.BYTES);
            return Unsafe.getDouble(addr);
        }

        private float getRawSidecarFloat(int includeIdx) {
            if (cachedSidecarIdx < 0) {
                return Float.NaN;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return Float.NaN;
            }
            long addr = mem.addressOf(genSidecarOffset(includeIdx) + 4 + (long) cachedSidecarIdx * Float.BYTES);
            return Unsafe.getFloat(addr);
        }

        private int getRawSidecarInt(int includeIdx) {
            if (cachedSidecarIdx < 0) {
                return Numbers.INT_NULL;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return Numbers.INT_NULL;
            }
            long addr = mem.addressOf(genSidecarOffset(includeIdx) + 4 + (long) cachedSidecarIdx * Integer.BYTES);
            return Unsafe.getInt(addr);
        }

        private long getRawSidecarLong(int includeIdx) {
            if (cachedSidecarIdx < 0) {
                return Numbers.LONG_NULL;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return Numbers.LONG_NULL;
            }
            long addr = mem.addressOf(genSidecarOffset(includeIdx) + 4 + (long) cachedSidecarIdx * Long.BYTES);
            return Unsafe.getLong(addr);
        }

        private long getRawSidecarMultiLong(int includeIdx, int valueSize, int longIndex) {
            if (cachedSidecarIdx < 0) {
                return Numbers.LONG_NULL;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return Numbers.LONG_NULL;
            }
            long addr = mem.addressOf(
                    genSidecarOffset(includeIdx) + 4
                            + (long) cachedSidecarIdx * valueSize
                            + (long) longIndex * Long.BYTES
            );
            return Unsafe.getLong(addr);
        }

        private short getRawSidecarShort(int includeIdx) {
            if (cachedSidecarIdx < 0) {
                return 0;
            }
            MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            if (mem.size() == 0) {
                return 0;
            }
            long addr = mem.addressOf(genSidecarOffset(includeIdx) + 4 + (long) cachedSidecarIdx * Short.BYTES);
            return Unsafe.getShort(addr);
        }

        private int getSparseGenKeyCount(int gen) {
            int minKey = owner.genLookup.getGenMinKey(gen);
            int maxKey = owner.genLookup.getGenMaxKey(gen);
            if (requestedKey < minKey || requestedKey > maxKey) {
                return 0;
            }
            long genFileOffset = owner.genLookup.getGenFileOffset(gen);
            long prefixSumAddr = owner.valueMem.addressOf(owner.genLookup.getGenPrefixSumOffset(gen, owner.valueMem));
            int k = requestedKey - minKey;
            int start = Unsafe.getInt(prefixSumAddr + (long) k * Integer.BYTES);
            int end = Unsafe.getInt(prefixSumAddr + (long) (k + 1) * Integer.BYTES);
            if (start >= end) {
                return 0;
            }
            int activeKeyCount = -owner.genLookup.getGenKeyCount(gen);
            long countsBase = owner.valueMem.addressOf(genFileOffset) + (long) activeKeyCount * Integer.BYTES;
            return Unsafe.getInt(countsBase + (long) start * Integer.BYTES);
        }

        private ArrayView getVarSidecarArray(int includeIdx, int columnType) {
            if (!resolveVarSidecar(includeIdx)) {
                if (text.address == 0) {
                    return null;
                }
                final BorrowedArray array = arrayView(includeIdx);
                array.ofNull();
                return array;
            }
            final int dims = ColumnType.decodeArrayDimensionality(columnType);
            final int elemSize = ColumnType.sizeOf(ColumnType.decodeArrayElementType(columnType));
            final long room = varValueSize - (long) dims * Integer.BYTES;
            long cardinality = 1;
            for (int d = 0; d < dims && room >= 0; d++) {
                final long length = Unsafe.getInt(varValueAddr + (long) d * Integer.BYTES) & 0xFFFFFFFFL;
                cardinality = Math.min(cardinality * length, Integer.MAX_VALUE);
            }
            if (cardinality * elemSize > room) {
                throw corruptSidecar("bytes of an array", varValueSize);
            }
            final int valueSize = (int) (cardinality * elemSize);
            return arrayView(includeIdx).of(columnType, varValueAddr, varValueAddr + varValueSize - valueSize, valueSize);
        }

        private BinarySequence getVarSidecarBin(int includeIdx) {
            final long len = getVarSidecarBinLen(includeIdx);
            return len < 0 ? null : binView(includeIdx).of(varValueAddr + Long.BYTES, len);
        }

        private long getVarSidecarBinLen(int includeIdx) {
            if (!resolveVarSidecar(includeIdx)) {
                return -1;
            }
            final long len = varValueSize < Long.BYTES ? 0 : Unsafe.getLong(varValueAddr);
            if (Math.max(len, 0) != varValueSize - Long.BYTES) {
                throw corruptSidecar("bytes of a BINARY", varValueSize);
            }
            return len;
        }

        private CharSequence getVarSidecarStr(int includeIdx, DirectString view) {
            if (!resolveVarSidecar(includeIdx)) {
                return null;
            }
            final int len = varValueSize < Integer.BYTES ? 0 : Unsafe.getInt(varValueAddr);
            if ((long) Math.max(len, 0) * Character.BYTES != varValueSize - Integer.BYTES) {
                throw corruptSidecar("bytes of a STRING", varValueSize);
            }
            return len < 0 ? null : view.of(varValueAddr + Integer.BYTES, len);
        }

        private Utf8Sequence getVarSidecarUtf8(int includeIdx, DirectUtf8String view) {
            // Strip the 1-byte non-null sentinel emitted by writeVarcharValue
            // (see comment there). VARCHAR has no length prefix, so we need
            // an explicit marker to tell empty apart from NULL on read.
            return resolveVarSidecar(includeIdx) ? view.of(varValueAddr + 1, varValueAddr + varValueSize) : null;
        }

        private long keyBlock(int includeIdx) {
            final long address = keyBlockAddrs == null ? 0 : keyBlockAddrs[includeIdx];
            if (address == DAMAGED_BLOCK) {
                throw corruptBlock(includeIdx);
            }
            return address;
        }

        // Finds texts of the current generation from the place on, or as many of them as lie side by side. The file says itself
        // where its texts are, so a read fails unless they lie inside its mapping.
        private void locateTexts(int includeIdx, int first, int count, boolean isBackward, CoveredValues target) {
            target.ofNulls(count);
            final MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            final long blockBase = mem.size() == 0 ? -1
                    : isCurrentGenDense ? findDenseVarBlockBase(includeIdx) : genSidecarOffset(includeIdx);
            if (blockBase < 0) {
                return;
            }
            // the block has one offset at least behind its count
            if (blockBase + Long.BYTES > mem.size()) {
                throw corruptBlock(includeIdx);
            }
            final int rawCount = Unsafe.getInt(mem.addressOf(blockBase));
            final boolean isLong = (rawCount & PostingIndexUtils.LONG_OFFSETS_FLAG) != 0;
            final int blockCount = rawCount & ~(FSSTNative.FSST_BLOCK_FLAG | PostingIndexUtils.LONG_OFFSETS_FLAG);
            final int start = first + (isCurrentGenDense ? denseVarKeyStartCount : 0);
            if (start < 0 || (isBackward ? start : start + count - 1) >= blockCount) {
                throw corruptSidecar("texts of a block", blockCount);
            }
            if ((rawCount & FSSTNative.FSST_BLOCK_FLAG) != 0) {
                decodeFsstChunk(mem, blockBase, blockCount, start, includeIdx, isLong);
                // the texts that the chunk of the first one has
                final int chunkStart = (int) fsstCachedChunkStarts[includeIdx];
                final int chunkEnd = Math.min(chunkStart + FSST_DECODE_CHUNK_SIZE, blockCount);
                target.count = Math.min(count, isBackward ? start - chunkStart + 1 : chunkEnd - start);
                target.address = fsstDstAddrs[includeIdx];
                target.size = fsstDstCapacities[includeIdx];
                target.offsetSize = Long.BYTES;
                target.offsets = fsstOffsetsAddrs[includeIdx] - (long) chunkStart * Long.BYTES;
            } else {
                final long offsetsBase = blockBase + Integer.BYTES;
                final long dataBase = offsetsBase + varBlockOffsetsSize(blockCount, isLong);
                if (dataBase > mem.size()) {
                    throw corruptSidecar("end of the texts' offsets", dataBase);
                }
                target.address = mem.addressOf(0) + dataBase;
                target.size = mem.size() - dataBase;
                target.offsetSize = isLong ? Long.BYTES : Integer.BYTES;
                target.offsets = mem.addressOf(offsetsBase);
            }
            final int lowest = isBackward ? start - target.count + 1 : start;
            if (lowest < 0 || lowest + target.count > blockCount) {
                throw corruptSidecar("texts of a block", blockCount);
            }
            final boolean isLongOffset = target.offsetSize == Long.BYTES;
            final long lo = readVarBlockOffset(target.offsets, lowest, isLongOffset);
            final long hi = readVarBlockOffset(target.offsets, lowest + target.count, isLongOffset);
            checkTextRange(lo, hi, target.size);
            if ((rawCount & FSSTNative.FSST_BLOCK_FLAG) == 0) {
                long prev = lo;
                for (int i = 1; i < target.count; i++) {
                    final long next = readVarBlockOffset(target.offsets, lowest + i, isLongOffset);
                    checkTextRange(prev, next, hi);
                    prev = next;
                }
            }
            target.textSize = hi - lo;
            target.offsets += (long) lowest * target.offsetSize;
        }

        private long peekDenseKeyMaxValueUpperBound(int gen, int genKeyCount) {
            if (requestedKey >= genKeyCount) {
                return -1L;
            }
            int stride = requestedKey / PostingIndexUtils.DENSE_STRIDE;
            int localKey = requestedKey % PostingIndexUtils.DENSE_STRIDE;
            long genFileOffset = owner.genLookup.getGenFileOffset(gen);
            long genAddr = owner.valueMem.addressOf(genFileOffset);
            long strideOff = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
            long nextStrideOff = Unsafe.getLong(genAddr + (long) (stride + 1) * Long.BYTES);
            if (nextStrideOff == strideOff) {
                return -1L;
            }
            int siSize = PostingIndexUtils.strideIndexSize(genKeyCount);
            long strideAddr = genAddr + siSize + strideOff;
            long strideFileOffset = genFileOffset + siSize + strideOff;
            byte mode = Unsafe.getByte(strideAddr);
            int ks = PostingIndexUtils.keysInStride(genKeyCount, stride);
            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                int start = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                int end = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
                if (end == start) {
                    return -1L;
                }
                if (bitWidth == 0) {
                    return baseValue;
                }
                long dataAddr = strideAddr + PostingIndexUtils.strideFlatHeaderSize(ks);
                return BitpackUtils.unpackValue(dataAddr, end - 1, bitWidth, baseValue);
            }
            if (mode != PostingIndexUtils.STRIDE_MODE_DELTA) {
                throw CairoException.critical(0).put(INDEX_CORRUPT).put(" [bad stride mode=").put(mode).put(']');
            }
            long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
            int totalCount = Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
            if (totalCount == 0) {
                return -1L;
            }
            long offsetsBase = countsAddr + (long) ks * Integer.BYTES;
            long dataOffset = Unsafe.getLong(offsetsBase + (long) localKey * Long.BYTES);
            long encodedOffset = strideFileOffset + PostingIndexUtils.strideDeltaHeaderSize(ks) + dataOffset;
            long baseAddr = owner.valueMem.addressOf(0);
            return peekDeltaKeyMaxValueUpperBound(baseAddr, encodedOffset);
        }

        private long peekDenseKeyMinValue(int gen, int genKeyCount) {
            if (requestedKey >= genKeyCount) {
                return -1L;
            }
            int stride = requestedKey / PostingIndexUtils.DENSE_STRIDE;
            int localKey = requestedKey % PostingIndexUtils.DENSE_STRIDE;
            long genFileOffset = owner.genLookup.getGenFileOffset(gen);
            long genAddr = owner.valueMem.addressOf(genFileOffset);
            long strideOff = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
            long nextStrideOff = Unsafe.getLong(genAddr + (long) (stride + 1) * Long.BYTES);
            if (nextStrideOff == strideOff) {
                return -1L;
            }
            int siSize = PostingIndexUtils.strideIndexSize(genKeyCount);
            long strideAddr = genAddr + siSize + strideOff;
            long strideFileOffset = genFileOffset + siSize + strideOff;
            byte mode = Unsafe.getByte(strideAddr);
            int ks = PostingIndexUtils.keysInStride(genKeyCount, stride);
            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                int start = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                int end = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
                if (end == start) {
                    return -1L;
                }
                if (bitWidth == 0) {
                    return baseValue;
                }
                long dataAddr = strideAddr + PostingIndexUtils.strideFlatHeaderSize(ks);
                return BitpackUtils.unpackValue(dataAddr, start, bitWidth, baseValue);
            }
            if (mode != PostingIndexUtils.STRIDE_MODE_DELTA) {
                throw CairoException.critical(0).put(INDEX_CORRUPT).put(" [bad stride mode=").put(mode).put(']');
            }
            long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
            int totalCount = Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
            if (totalCount == 0) {
                return -1L;
            }
            long offsetsBase = countsAddr + (long) ks * Integer.BYTES;
            long dataOffset = Unsafe.getLong(offsetsBase + (long) localKey * Long.BYTES);
            long encodedOffset = strideFileOffset + PostingIndexUtils.strideDeltaHeaderSize(ks) + dataOffset;
            long baseAddr = owner.valueMem.addressOf(0);
            return peekDeltaKeyMinValue(baseAddr, encodedOffset);
        }

        private long peekSparseKeyMaxValueUpperBound(int gen, int activeKeyCount) {
            int minKey = owner.genLookup.getGenMinKey(gen);
            int maxKey = owner.genLookup.getGenMaxKey(gen);
            if (requestedKey < minKey || requestedKey > maxKey) {
                return -1L;
            }
            long genFileOffset = owner.genLookup.getGenFileOffset(gen);
            long prefixSumAddr = owner.valueMem.addressOf(owner.genLookup.getGenPrefixSumOffset(gen, owner.valueMem));
            int k = requestedKey - minKey;
            int start = Unsafe.getInt(prefixSumAddr + (long) k * Integer.BYTES);
            int end = Unsafe.getInt(prefixSumAddr + (long) (k + 1) * Integer.BYTES);
            if (start >= end) {
                return -1L;
            }
            long genAddr = owner.valueMem.addressOf(genFileOffset);
            long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;
            long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
            int totalCount = Unsafe.getInt(countsBase + (long) start * Integer.BYTES);
            if (totalCount == 0) {
                return -1L;
            }
            long dataOffset = Unsafe.getLong(offsetsBase + (long) start * Long.BYTES);
            long encodedOffset = genFileOffset + PostingIndexUtils.genHeaderSizeSparse(activeKeyCount) + dataOffset;
            long baseAddr = owner.valueMem.addressOf(0);
            return peekDeltaKeyMaxValueUpperBound(baseAddr, encodedOffset);
        }

        private long peekSparseKeyMinValue(int gen, int activeKeyCount) {
            int minKey = owner.genLookup.getGenMinKey(gen);
            int maxKey = owner.genLookup.getGenMaxKey(gen);
            if (requestedKey < minKey || requestedKey > maxKey) {
                return -1L;
            }
            long genFileOffset = owner.genLookup.getGenFileOffset(gen);
            long prefixSumAddr = owner.valueMem.addressOf(owner.genLookup.getGenPrefixSumOffset(gen, owner.valueMem));
            int k = requestedKey - minKey;
            int start = Unsafe.getInt(prefixSumAddr + (long) k * Integer.BYTES);
            int end = Unsafe.getInt(prefixSumAddr + (long) (k + 1) * Integer.BYTES);
            if (start >= end) {
                return -1L;
            }
            long genAddr = owner.valueMem.addressOf(genFileOffset);
            long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;
            long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
            int totalCount = Unsafe.getInt(countsBase + (long) start * Integer.BYTES);
            if (totalCount == 0) {
                return -1L;
            }
            long dataOffset = Unsafe.getLong(offsetsBase + (long) start * Long.BYTES);
            long encodedOffset = genFileOffset + PostingIndexUtils.genHeaderSizeSparse(activeKeyCount) + dataOffset;
            long baseAddr = owner.valueMem.addressOf(0);
            return peekDeltaKeyMinValue(baseAddr, encodedOffset);
        }

        // Finds the text at the current row. False where it is NULL.
        private boolean resolveVarSidecar(int includeIdx) {
            if (cachedSidecarIdx < 0) {
                text.ofNulls(1);
                varValueSize = 0;
                varValueAddr = 0;
                return false;
            }
            locateTexts(includeIdx, cachedSidecarIdx, 1, false, text);
            varValueSize = text.textSize;
            varValueAddr = varValueSize > 0 ? text.address + readVarBlockOffset(text.offsets, 0, text.offsetSize == Long.BYTES) : 0;
            return varValueSize > 0;
        }

        protected final void setNullRunState(int size) {
            cachedSidecarIdx = -1;
            runFirst = -1;
            runSize = size;
            runStep = 0;
        }

        protected final void setSingleRunState(int sidecarIdx) {
            cachedSidecarIdx = sidecarIdx;
            runFirst = sidecarIdx;
            runSize = 1;
            runStep = 1;
        }

        protected final void cacheSidecarKeyAddrsForSingle(int stride, int localKey) {
            if (isSkippingSidecarCache || owner.coverCount == 0 || sealedGenKeyCount <= 0) {
                return;
            }
            if (keyBlockAddrs == null || keyBlockAddrs.length < owner.coverCount) {
                keyBlockAddrs = new long[owner.coverCount];
            }
            if (owner.isFrozen() && stride == singleCachedStride && sealedGenKeyCount == singleCachedGenKeyCount
                    && singleKeyOffsetsAddrs != null
                    && (activeCoverColumns == singleCachedCoverColumns || Arrays.equals(activeCoverColumns, singleCachedCoverColumns))) {
                if (localKey >= singleStrideKs) {
                    Arrays.fill(keyBlockAddrs, 0, owner.coverCount, 0L);
                    return;
                }
                if (activeCoverColumns != null) {
                    for (int i = 0, n = activeCoverColumns.length; i < n; i++) {
                        final int c = activeCoverColumns[i];
                        if (c >= 0 && c < owner.coverCount) {
                            keyBlockAddrs[c] = resolveSingleKeyBlock(c, localKey);
                        }
                    }
                } else {
                    for (int c = 0; c < owner.coverCount; c++) {
                        keyBlockAddrs[c] = resolveSingleKeyBlock(c, localKey);
                    }
                }
                cachedKeyBlockStride = stride;
                return;
            }
            final int sc = PostingIndexUtils.strideCount(sealedGenKeyCount);
            if (stride >= sc) {
                Arrays.fill(keyBlockAddrs, 0, owner.coverCount, 0L);
                return;
            }
            final int siSize = PostingIndexUtils.strideIndexSize(sealedGenKeyCount);
            final int ks = PostingIndexUtils.keysInStride(sealedGenKeyCount, stride);
            if (localKey >= ks) {
                Arrays.fill(keyBlockAddrs, 0, owner.coverCount, 0L);
                return;
            }
            if (owner.isFrozen()) {
                if (singleKeyOffsetsAddrs == null || singleKeyOffsetsAddrs.length < owner.coverCount) {
                    singleKeyOffsetsAddrs = new long[owner.coverCount];
                    singleDataBaseAddrs = new long[owner.coverCount];
                    singleDataLimits = new long[owner.coverCount];
                    singleColTypes = new int[owner.coverCount];
                }
                if (activeCoverColumns != null) {
                    for (int i = 0, n = activeCoverColumns.length; i < n; i++) {
                        final int c = activeCoverColumns[i];
                        if (c >= 0 && c < owner.coverCount) {
                            populateSingleStrideCache(c, stride, siSize, ks);
                            keyBlockAddrs[c] = resolveSingleKeyBlock(c, localKey);
                        }
                    }
                } else {
                    for (int c = 0; c < owner.coverCount; c++) {
                        populateSingleStrideCache(c, stride, siSize, ks);
                        keyBlockAddrs[c] = resolveSingleKeyBlock(c, localKey);
                    }
                }
                singleCachedStride = stride;
                singleCachedGenKeyCount = sealedGenKeyCount;
                singleCachedCoverColumns = activeCoverColumns;
                singleStrideKs = ks;
                cachedKeyBlockStride = stride;
                return;
            }
            cachedKeyBlockStride = -1;
            cacheSidecarKeyAddrs(stride, localKey);
        }

        private void populateSingleStrideCache(int includeIdx, int stride, int siSize, int ks) {
            final MemoryMR mem = owner.sidecarMems.getQuick(includeIdx);
            final int columnType = owner.sidecarColumnTypes.getQuick(includeIdx);
            singleColTypes[includeIdx] = columnType;
            final long strideIdxOffset = PostingIndexUtils.PC_HEADER_SIZE + (long) stride * Long.BYTES;
            if (ColumnType.isVarSize(columnType) || strideIdxOffset + 2 * Long.BYTES > mem.size()) {
                singleKeyOffsetsAddrs[includeIdx] = 0;
                return;
            }
            final long strideOff = mem.getLong(strideIdxOffset);
            if (mem.getLong(strideIdxOffset + Long.BYTES) == strideOff) {
                singleKeyOffsetsAddrs[includeIdx] = 0;
                return;
            }
            final long keyOffsetsSize = (long) ks * Long.BYTES;
            if (isBlockOutside(strideOff, mem.size() - siSize - keyOffsetsSize)) {
                singleKeyOffsetsAddrs[includeIdx] = DAMAGED_BLOCK;
                return;
            }
            final long keyOffsetsStart = siSize + strideOff;
            singleKeyOffsetsAddrs[includeIdx] = mem.addressOf(keyOffsetsStart);
            singleDataBaseAddrs[includeIdx] = mem.addressOf(keyOffsetsStart + keyOffsetsSize);
            singleDataLimits[includeIdx] = mem.size() - keyOffsetsStart - keyOffsetsSize;
        }

        private long resolveSingleKeyBlock(int includeIdx, int localKey) {
            final long offsetsAddr = singleKeyOffsetsAddrs[includeIdx];
            if (offsetsAddr == 0 || offsetsAddr == DAMAGED_BLOCK) {
                return offsetsAddr;
            }
            final long keyBlockOff = Unsafe.getLong(offsetsAddr + (long) localKey * Long.BYTES);
            final long limit = singleDataLimits[includeIdx];
            if (isBlockOutside(keyBlockOff, limit)) {
                return DAMAGED_BLOCK;
            }
            final long address = singleDataBaseAddrs[includeIdx] + keyBlockOff;
            return CoveringCompressor.isBlock(address, limit - keyBlockOff, singleColTypes[includeIdx]) ? address : DAMAGED_BLOCK;
        }

        protected void cacheSidecarKeyAddrs(int stride, int localKey) {
            if (isSkippingSidecarCache || owner.coverCount == 0 || sealedGenKeyCount <= 0) {
                return;
            }
            if (stride == cachedKeyBlockStride) {
                return; // already cached for this stride
            }
            int sc = PostingIndexUtils.strideCount(sealedGenKeyCount);
            if (stride >= sc) {
                return;
            }
            int siSize = PostingIndexUtils.strideIndexSize(sealedGenKeyCount);
            int ks = PostingIndexUtils.keysInStride(sealedGenKeyCount, stride);
            if (localKey >= ks) {
                return;
            }

            if (keyBlockAddrs == null || keyBlockAddrs.length < owner.coverCount) {
                keyBlockAddrs = new long[owner.coverCount];
            }

            if (activeCoverColumns != null) {
                for (int i = 0, n = activeCoverColumns.length; i < n; i++) {
                    int c = activeCoverColumns[i];
                    if (c >= 0 && c < owner.coverCount) {
                        keyBlockAddrs[c] = findKeyBlock(c, stride, localKey, siSize, ks);
                    }
                }
            } else {
                for (int c = 0; c < owner.coverCount; c++) {
                    keyBlockAddrs[c] = findKeyBlock(c, stride, localKey, siSize, ks);
                }
            }
            cachedKeyBlockStride = stride;
        }

        // Single place that decides whether close() may return this cursor to
        // its reader's free-cursor pool; see isOperatingThread() for why the
        // operating-thread term is load-bearing. Every cursor close() must
        // route its pooling branch through this gate -- a close that bypasses
        // it re-introduces the unsynchronized freeCursors mutation off the
        // stamping thread.
        protected final boolean canRepool(int poolSize) {
            return !isPooled && owner.isOperatingThread() && owner.isOpen() && poolSize < MAX_CACHED_FREE_CURSORS;
        }

        protected void closeCoveringResources() {
            if (colCacheAddrs != null) {
                for (int i = 0; i < colCacheAddrs.length; i++) {
                    if (colCacheAddrs[i] != 0) {
                        Unsafe.free(colCacheAddrs[i], colCacheCapacities[i], MemoryTag.NATIVE_INDEX_READER);
                        colCacheAddrs[i] = 0;
                        colCacheCapacities[i] = 0;
                    }
                    colCacheBlockAddrs[i] = 0;
                }
            }
            if (decodeWorkspaceAddr != 0) {
                Unsafe.free(decodeWorkspaceAddr, (long) decodeWorkspaceCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                decodeWorkspaceAddr = 0;
                decodeWorkspaceCapacity = 0;
            }
            freeFsstCache();
        }

        protected void computePerColumnSidecarOffsets(int gen) {
            if (owner.coverCount == 0) {
                return;
            }
            currentGenSidecarOffsets.setPos(owner.coverCount);
            // For dense gens the header slot is 0 (never written, mmap zero-filled).
            // Dense reads go through stride_index (findDenseVarBlockBase), so the
            // 0 here is harmless — sparse reads are the only consumer of this cache.
            for (int c = 0; c < owner.coverCount; c++) {
                MemoryMR mem = owner.sidecarMems.getQuick(c);
                long offset = 0;
                if (mem.size() > 0) {
                    final long slotOffset = (long) gen * Long.BYTES;
                    if (slotOffset < 0 || slotOffset + Long.BYTES > mem.size()) {
                        offset = DAMAGED_BLOCK;
                    } else {
                        offset = mem.getLong(slotOffset);
                        if (isBlockOutside(offset, mem.size())) {
                            offset = DAMAGED_BLOCK;
                        }
                    }
                }
                currentGenSidecarOffsets.setQuick(c, offset);
            }
        }

        /**
         * Lazy per-column decode cache. Returns true when the column's block
         * has been bulk-decoded into colCacheAddrs[includeIdx]. On the first
         * access to a new block the method returns false (caller should use
         * point read). On the second access to the same block it bulk-decodes
         * and returns true. Scan cursors auto-promote after one point read;
         * point queries never pay the bulk-decode cost.
         */
        protected boolean ensureColumnDecoded(int includeIdx) {
            if (isSingleRow) {
                return false;
            }
            if (colCacheBlockAddrs == null) {
                colCacheAddrs = new long[owner.coverCount];
                colCacheBlockAddrs = new long[owner.coverCount];
                colCacheCapacities = new int[owner.coverCount];
                colPointBlockAddrs = new long[owner.coverCount];
            } else if (colCacheBlockAddrs.length < owner.coverCount) {
                colCacheAddrs = Arrays.copyOf(colCacheAddrs, owner.coverCount);
                colCacheBlockAddrs = Arrays.copyOf(colCacheBlockAddrs, owner.coverCount);
                colCacheCapacities = Arrays.copyOf(colCacheCapacities, owner.coverCount);
                colPointBlockAddrs = Arrays.copyOf(colPointBlockAddrs, owner.coverCount);
            }
            long blockAddr = keyBlockAddrs[includeIdx];
            if (blockAddr == 0) {
                return false;
            }
            if (colCacheBlockAddrs[includeIdx] == blockAddr) {
                return true;
            }
            if (colPointBlockAddrs[includeIdx] != blockAddr) {
                colPointBlockAddrs[includeIdx] = blockAddr;
                return false;
            }
            int rawCount = Unsafe.getInt(blockAddr);
            int count = rawCount & ~CoveringCompressor.RAW_BLOCK_FLAG;
            if (count == 0) {
                colCacheBlockAddrs[includeIdx] = blockAddr;
                return true;
            }
            int colType = owner.sidecarColumnTypes.getQuick(includeIdx);
            int elemSize = ColumnType.sizeOf(colType);
            // Widen: an int product wraps negative past 2^31 bytes, which fails the capacity test
            // below, skips the realloc, and leaves the decode writing into the previous, smaller
            // buffer. The writer refuses to seal a block this large, so reaching it means the
            // sidecar is corrupt.
            long needed = (long) count * elemSize;
            if (needed > Integer.MAX_VALUE) {
                throw CairoException.critical(0).put(INDEX_CORRUPT)
                        .put(": sidecar block exceeds 2^31 bytes [valueCount=").put(count)
                        .put(", columnType=").put(ColumnType.nameOf(colType))
                        .put(']');
            }
            if (needed > colCacheCapacities[includeIdx]) {
                colCacheAddrs[includeIdx] = Unsafe.realloc(
                        colCacheAddrs[includeIdx], colCacheCapacities[includeIdx],
                        needed, MemoryTag.NATIVE_INDEX_READER);
                colCacheCapacities[includeIdx] = (int) needed;
            }
            ensureDecodeWorkspaceCapacity(count);
            switch (ColumnType.tagOf(colType)) {
                case ColumnType.DOUBLE ->
                        CoveringCompressor.decompressDoublesToAddr(blockAddr, colCacheAddrs[includeIdx], decodeWorkspaceAddr);
                case ColumnType.FLOAT ->
                        CoveringCompressor.decompressFloatsToAddr(blockAddr, colCacheAddrs[includeIdx], decodeWorkspaceAddr);
                case ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DATE, ColumnType.GEOLONG, ColumnType.DECIMAL64 ->
                        CoveringCompressor.decompressLongsToAddr(blockAddr, colCacheAddrs[includeIdx], decodeWorkspaceAddr);
                case ColumnType.INT, ColumnType.IPv4, ColumnType.GEOINT, ColumnType.SYMBOL, ColumnType.DECIMAL32 ->
                        CoveringCompressor.decompressIntsToAddr(blockAddr, colCacheAddrs[includeIdx], decodeWorkspaceAddr);
                case ColumnType.SHORT, ColumnType.CHAR, ColumnType.GEOSHORT, ColumnType.DECIMAL16 ->
                        CoveringCompressor.decompressShortsToAddr(blockAddr, colCacheAddrs[includeIdx], decodeWorkspaceAddr);
                case ColumnType.BYTE, ColumnType.BOOLEAN, ColumnType.GEOBYTE, ColumnType.DECIMAL8 ->
                        CoveringCompressor.decompressBytesToAddr(blockAddr, colCacheAddrs[includeIdx], decodeWorkspaceAddr);
                case ColumnType.LONG128, ColumnType.UUID, ColumnType.DECIMAL128, ColumnType.LONG256,
                     ColumnType.DECIMAL256 ->
                        Unsafe.copyMemory(blockAddr + 4, colCacheAddrs[includeIdx], (long) count * elemSize);
            }
            colCacheBlockAddrs[includeIdx] = blockAddr;
            return true;
        }

        protected void ensureDecodeWorkspaceCapacity(int count) {
            if (count > decodeWorkspaceCapacity) {
                decodeWorkspaceAddr = Unsafe.realloc(
                        decodeWorkspaceAddr,
                        (long) decodeWorkspaceCapacity * Long.BYTES,
                        (long) count * Long.BYTES,
                        MemoryTag.NATIVE_INDEX_READER
                );
                decodeWorkspaceCapacity = count;
            }
        }

        protected void resetCoveringState() {
            this.sidecarOrdinal = 0;
            this.sidecarStrideKeyStart = 0;
            this.cachedKeyBlockStride = -1;
            this.singleCachedStride = -1;
            this.singleCachedGenKeyCount = -1;
            this.singleCachedCoverColumns = null;
            this.cachedSidecarIdx = 0;
            this.isCurrentGenDense = false;
            if (colCacheBlockAddrs != null) {
                for (int i = 0; i < colCacheBlockAddrs.length; i++) {
                    colCacheBlockAddrs[i] = 0;
                    colPointBlockAddrs[i] = 0;
                }
            }
        }
    }

    /**
     * Test hook that fires on the first {@link SparseGenSidecarPrefixSum#baseOrdinal} call a frozen reader
     * makes and then clears itself, whether or not that call builds a memo row: the callback sits ahead of
     * the {@code slot == 0} shortcut, ahead of {@code ensureSnapshot} and ahead of both primed-memo hits.
     * A test installs it with {@link AbstractPostingIndexReader#setFrozenBaseOrdinalObserverForTesting} and
     * {@link AbstractPostingIndexReader#populateCacheForKey} captures it into the reader the frozen workers
     * share, so the test can prove the parallel covered-decode path really reached a frozen worker. It is a
     * positive-path probe, not a violation detector: when {@code isFrozen} is true,
     * {@link SparseGenSidecarPrefixSum#baseOrdinal} never mutates memo state and falls back to a
     * lock-free read-only scan for any unprimed key.
     * {@code baseOrdinal} and {@code ensureSnapshot} enforce the priming invariant.
     */
    @TestOnly
    public interface FrozenBaseOrdinalObserver {
        void onFrozenBaseOrdinal();
    }

    /**
     * Reader-scoped memo of the per-slot sidecar prefix sum of every SPARSE gen.
     * <p>
     * For a sparse gen, a key's sidecar base ordinal is {@code sum(counts[0..slot))},
     * where {@code counts[i]} is the covered-value count of slot {@code i} and
     * {@code slot} is the key's dense slot in the gen. Both {@code loadSparseGen*}
     * methods in the fwd/bwd readers used to recompute this with an O(slot)
     * accumulation loop on <em>every</em> cursor open. A broad key set opens a
     * cursor for every active key in every partition (hundreds of thousands of
     * opens), and each open re-scanned the same counts array up to slot ≈
     * activeKeyCount/2, making covered reads effectively O(N²) per gen. The prefix
     * sum is identical for every key in a gen, so we build it once per gen and
     * index it O(1): overall O(N²) -&gt; O(N) per gen.
     * <p>
     * <b>Version guard (correctness critical).</b> A stale prefix would yield the
     * wrong sidecar offset and therefore the WRONG covered value — silent data
     * corruption. The memo is tied to {@link PostingGenLookup#getCacheVersion()},
     * which is bumped by {@code invalidateCache()} on every gen-metadata snapshot
     * swap ({@code readIndexMetadataFromChain} -&gt; {@code commitSnapshot} +
     * {@code invalidateCache}, i.e. every O3 split / seal / extendHead / pin change
     * / reopen). Whenever that token moves we drop the whole memo and rebuild each
     * gen lazily from the fresh mapped bytes. Between bumps a published gen's
     * counts bytes are immutable, so the memo is exactly what the loop would
     * recompute. The memo stores only integer prefix sums — never a native
     * address — so a resized/remapped valueMem can never leave a dangling pointer.
     * <p>
     * Concurrency: the memo is primed single-threaded before freezing. Before freezing,
     * {@link AbstractPostingIndexReader#prepareForDetachedReads} calls
     * {@link SparseGenSidecarPrefixSum#prepareForFreeze} so the version snapshot is aligned and
     * primes the requested keys ({@link AbstractPostingIndexReader#populateCacheForKey} /
     * {@link AbstractPostingIndexReader#warmForKeys}). While frozen, worker cursors read primed
     * entries in O(1) without allocation; on the first unprimed lookup for a gen, one worker
     * builds an immutable full prefix array under lock and publishes it via {@code frozenFullPrefixes}
     * so all subsequent concurrent lookups stay O(1) and lock-free.
     * <p>
     * <b>Memory.</b> Deliberately unbudgeted. A row costs at most two ints per
     * active key before promotion and exactly one after — a quarter of the
     * 16-bytes/key gen header ({@link PostingIndexUtils#genHeaderSizeSparse}) the
     * reader maps anyway. Rows drop whole on every version bump and on close. A
     * drop-past-budget gate would silently reintroduce the O(slot) per-open scan
     * on the parallel-decode path this memo removes.
     */
    public static final class SparseGenSidecarPrefixSum {
        private static final AtomicLongFieldUpdater<SparseGenSidecarPrefixSum> COMPUTE_ORDINAL_CALLS_UPDATER =
                AtomicLongFieldUpdater.newUpdater(SparseGenSidecarPrefixSum.class, "computeOrdinalCalls");
        private static final int FULL_PREFIX_PROMOTION_SLOTS = 16;
        private static final int MAX_ACTIVE_KEY_COUNT = 1 << 29;
        // Gated off in production so normal queries execute zero atomic RMWs; enabled when test diagnostics inspect it.
        private static volatile boolean trackComputeOrdinalCalls;
        // Sparse rows hold (slot, ordinal) pairs. After enough distinct requests, a row is promoted
        // to a full prefix array. This keeps a selective slot-zero lookup bounded and allocation-small.
        private volatile long computeOrdinalCalls;
        private volatile @Nullable FrozenBaseOrdinalObserver frozenBaseOrdinalObserver;
        // Lazily promoted immutable full prefix arrays created on the first unprimed lookup while frozen.
        // Stays null when all lookups hit primed slots, preserving zero allocation for tiny selective probes.
        private volatile @Nullable AtomicReferenceArray<int[]> frozenFullPrefixes;
        private boolean[] isFullPrefix;
        private int[][] perGen;
        private int[] slotCounts;
        // getCacheVersion() the memo was last (re)built against. A mismatch drops every cached row.
        private long version = -1;

        @TestOnly
        public static void setTrackComputeOrdinalCallsForTesting(boolean enabled) {
            trackComputeOrdinalCalls = enabled;
        }

        public int baseOrdinal(
                long cacheVersion,
                int genCount,
                int gen,
                int slot,
                long countsBase,
                int activeKeyCount,
                boolean isFrozen
        ) {
            if (isFrozen && frozenBaseOrdinalObserver != null) {
                final FrozenBaseOrdinalObserver observer;
                synchronized (this) {
                    observer = frozenBaseOrdinalObserver;
                    frozenBaseOrdinalObserver = null;
                }
                if (observer != null) {
                    observer.onFrozenBaseOrdinal();
                }
            }
            if (slot == 0) {
                return 0;
            }
            if (slot < 0 || gen < 0 || activeKeyCount <= 0 || activeKeyCount >= MAX_ACTIVE_KEY_COUNT || slot >= activeKeyCount) {
                throw CairoException.critical(0)
                        .put("corrupt posting index: invalid sparse sidecar slot [gen=").put(gen)
                        .put(", slot=").put(slot)
                        .put(", activeKeyCount=").put(activeKeyCount).put(']');
            }
            if (isFrozen) {
                if (version == cacheVersion && perGen != null && gen < perGen.length) {
                    final int[] memo = perGen[gen];
                    if (memo != null && isFullPrefix[gen]) {
                        return readPrefixAt(memo, gen, slot);
                    }
                    final AtomicReferenceArray<int[]> promoted = frozenFullPrefixes;
                    if (promoted != null && gen < promoted.length()) {
                        final int[] full = promoted.get(gen);
                        if (full != null) {
                            return readPrefixAt(full, gen, slot);
                        }
                    }
                    if (memo != null) {
                        for (int i = 0, n = slotCounts[gen]; i < n; i++) {
                            if (memo[2 * i] == slot) {
                                return memo[2 * i + 1];
                            }
                        }
                    }
                    return promoteFrozenGen(cacheVersion, genCount, gen, slot, countsBase, activeKeyCount);
                }
                recordComputeOrdinalCall();
                return computeOrdinal(slot, countsBase);
            }
            ensureSnapshot(cacheVersion, genCount, false);
            int[] memo = perGen[gen];
            if (memo != null && isFullPrefix[gen]) {
                return readPrefixAt(memo, gen, slot);
            }
            final AtomicReferenceArray<int[]> promoted = frozenFullPrefixes;
            if (promoted != null && gen < promoted.length()) {
                final int[] full = promoted.get(gen);
                if (full != null) {
                    perGen[gen] = full;
                    isFullPrefix[gen] = true;
                    slotCounts[gen] = full.length;
                    return readPrefixAt(full, gen, slot);
                }
            }
            if (memo != null) {
                for (int i = 0, n = slotCounts[gen]; i < n; i++) {
                    if (memo[2 * i] == slot) {
                        return memo[2 * i + 1];
                    }
                }
            }

            recordComputeOrdinalCall();
            final int ordinal = computeOrdinal(slot, countsBase);
            final int slotCount = slotCounts[gen];
            if (slotCount + 1 >= Math.min(activeKeyCount, FULL_PREFIX_PROMOTION_SLOTS)) {
                int[] prefix = new int[activeKeyCount];
                int acc = 0;
                for (int i = 0; i < activeKeyCount; i++) {
                    prefix[i] = acc;
                    acc += Unsafe.getInt(countsBase + (long) i * Integer.BYTES);
                }
                perGen[gen] = prefix;
                isFullPrefix[gen] = true;
                slotCounts[gen] = activeKeyCount;
            } else {
                if (memo == null) {
                    memo = new int[Math.min(8, 2 * activeKeyCount)];
                } else if (2 * (slotCount + 1) > memo.length) {
                    memo = Arrays.copyOf(memo, Math.min(2 * activeKeyCount, memo.length * 2));
                }
                memo[2 * slotCount] = slot;
                memo[2 * slotCount + 1] = ordinal;
                perGen[gen] = memo;
                slotCounts[gen] = slotCount + 1;
            }
            return ordinal;
        }

        public void clear() {
            frozenBaseOrdinalObserver = null;
            frozenFullPrefixes = null;
            if (perGen != null) {
                Arrays.fill(perGen, null);
                Arrays.fill(isFullPrefix, false);
                Arrays.fill(slotCounts, 0);
            }
            version = -1;
        }

        @TestOnly
        public long getComputeOrdinalCalls() {
            trackComputeOrdinalCalls = true;
            return computeOrdinalCalls;
        }

        @TestOnly
        public boolean isFullPrefix(int gen) {
            if (isFullPrefix != null && gen >= 0 && gen < isFullPrefix.length && isFullPrefix[gen]) {
                return true;
            }
            final AtomicReferenceArray<int[]> promoted = frozenFullPrefixes;
            return promoted != null && gen >= 0 && gen < promoted.length() && promoted.get(gen) != null;
        }

        @TestOnly
        public boolean isPrimed(int gen) {
            return perGen != null && gen >= 0 && gen < perGen.length && perGen[gen] != null;
        }

        // Retained row bytes; pins the documented bound (<= 2 ints/key un-promoted, 1 int/key promoted).
        @TestOnly
        public long rowBytesRetained() {
            long bytes = 0;
            final AtomicReferenceArray<int[]> promoted = frozenFullPrefixes;
            if (perGen != null) {
                for (int i = 0, n = perGen.length; i < n; i++) {
                    final int[] full = promoted != null && i < promoted.length() ? promoted.get(i) : null;
                    if (full != null) {
                        bytes += (long) full.length * Integer.BYTES;
                    } else {
                        final int[] row = perGen[i];
                        if (row != null) {
                            bytes += (long) row.length * Integer.BYTES;
                        }
                    }
                }
            }
            return bytes;
        }

        void setFrozenBaseOrdinalObserver(@Nullable FrozenBaseOrdinalObserver observer) {
            frozenBaseOrdinalObserver = observer;
        }

        public void prepareForFreeze(long cacheVersion, int genCount, @Nullable FrozenBaseOrdinalObserver observer) {
            frozenBaseOrdinalObserver = observer;
            ensureSnapshot(cacheVersion, genCount, false);
            foldFrozenPromotions();
        }

        void prime(long cacheVersion, int genCount, int gen, int slot, long countsBase, int activeKeyCount) {
            baseOrdinal(cacheVersion, genCount, gen, slot, countsBase, activeKeyCount, false);
        }

        private static int computeOrdinal(int slot, long countsBase) {
            int ordinal = 0;
            for (int i = 0; i < slot; i++) {
                ordinal += Unsafe.getInt(countsBase + (long) i * Integer.BYTES);
            }
            return ordinal;
        }

        private static int readPrefixAt(int[] prefix, int gen, int slot) {
            if (slot < 0 || slot >= prefix.length) {
                throw CairoException.critical(0)
                        .put("corrupt posting index: sparse sidecar prefix length mismatch [gen=").put(gen)
                        .put(", slot=").put(slot)
                        .put(", len=").put(prefix.length).put(']');
            }
            return prefix[slot];
        }

        private void ensureSnapshot(long cacheVersion, int genCount, boolean isFrozen) {
            if (version != cacheVersion) {
                assert !isFrozen : "sidecar memo version changed while frozen";
                frozenFullPrefixes = null;
                if (perGen != null) {
                    Arrays.fill(perGen, null);
                    Arrays.fill(isFullPrefix, false);
                    Arrays.fill(slotCounts, 0);
                }
                version = cacheVersion;
            }
            if (perGen == null || perGen.length < genCount) {
                assert !isFrozen : "sidecar memo grown while frozen";
                perGen = perGen == null ? new int[genCount][] : Arrays.copyOf(perGen, genCount);
                isFullPrefix = isFullPrefix == null ? new boolean[genCount] : Arrays.copyOf(isFullPrefix, genCount);
                slotCounts = slotCounts == null ? new int[genCount] : Arrays.copyOf(slotCounts, genCount);
                foldFrozenPromotions();
            }
        }

        private void foldFrozenPromotions() {
            final AtomicReferenceArray<int[]> promoted = frozenFullPrefixes;
            if (promoted != null) {
                for (int g = 0, n = Math.min(promoted.length(), perGen.length); g < n; g++) {
                    final int[] full = promoted.get(g);
                    if (full != null) {
                        perGen[g] = full;
                        isFullPrefix[g] = true;
                        slotCounts[g] = full.length;
                    }
                }
                frozenFullPrefixes = null;
            }
        }

        private int promoteFrozenGen(
                long cacheVersion,
                int genCount,
                int gen,
                int slot,
                long countsBase,
                int activeKeyCount
        ) {
            synchronized (this) {
                if (version != cacheVersion || perGen == null || gen >= perGen.length || slot >= activeKeyCount) {
                    recordComputeOrdinalCall();
                    return computeOrdinal(slot, countsBase);
                }
                if (isFullPrefix[gen]) {
                    return readPrefixAt(perGen[gen], gen, slot);
                }
                AtomicReferenceArray<int[]> promoted = frozenFullPrefixes;
                if (promoted == null) {
                    promoted = new AtomicReferenceArray<>(Math.max(genCount, perGen.length));
                    frozenFullPrefixes = promoted;
                }
                assert gen < promoted.length() : "frozenFullPrefixes shorter than perGen";
                int[] full = promoted.get(gen);
                if (full != null) {
                    return readPrefixAt(full, gen, slot);
                }
                full = new int[activeKeyCount];
                int acc = 0;
                for (int i = 0; i < activeKeyCount; i++) {
                    full[i] = acc;
                    acc += Unsafe.getInt(countsBase + (long) i * Integer.BYTES);
                }
                promoted.set(gen, full);
                return full[slot];
            }
        }

        private void recordComputeOrdinalCall() {
            if (trackComputeOrdinalCalls) {
                COMPUTE_ORDINAL_CALLS_UPDATER.incrementAndGet(this);
            }
        }
    }
}
