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

package io.questdb.griffin.engine.table;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.CompositeAwarePartitionFrameCursor;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.ScannedColumnTopProbe;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.CoveringIndexCursor;
import io.questdb.cairo.idx.CoveringRow;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.SourceRowCursor;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.CoveredColumnDecoder;
import io.questdb.cairo.sql.DataSource;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordBlock;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.IntLongSortedList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.Arrays;

/**
 * A RecordCursorFactory that reads covered column values directly from the
 * posting index sidecar files, bypassing column files entirely.
 * <p>
 * Applicable when ALL selected columns are either:
 * - The indexed symbol column (value known from the WHERE key)
 * - Included in the INCLUDE list (values stored in .pc0, .pc1, ... sidecar files)
 * <p>
 * Supports single-key (WHERE sym = 'A'), bind variable (WHERE sym = $1),
 * and multi-key (WHERE sym IN ('A', 'B')) queries.
 * It also serves a positive symbol pattern ({@code LIKE}/{@code ILIKE}/{@code ~}) over a covered
 * projection: {@link AdaptiveSymbolPatternRecordCursorFactory} refreshes the matched symbol keys
 * into the {@code patternKeys} list it owns before opening this delegate, and {@code multiKeys}
 * then reads that list.
 */
public class CoveringIndexRecordCursorFactory implements RecordCursorFactory {
    /**
     * Tests: covered frames produced lean (see CoveringPageFrameCursor.fillFrameForKeyLean()), and
     * the (key, partition) fills the lean production left to the covering cursor, since the last reset.
     */
    @TestOnly
    public static long[] getLeanCoveredFramesForTesting() {
        return new long[]{CoveringPageFrameCursor.leanFramesForTesting, CoveringPageFrameCursor.leanFallbacksForTesting};
    }

    @TestOnly
    public static void resetLeanCoveredFramesForTesting() {
        CoveringPageFrameCursor.leanFramesForTesting = 0;
        CoveringPageFrameCursor.leanFallbacksForTesting = 0;
    }

    // Above this many resolved keys the multi-key covering cursors merge the
    // per-key heads with an O(log N) heap poll (like HeapRowCursorFactory on the
    // non-covering path) instead of the linear O(N) min-scan; at or below it the
    // linear scan wins for the small IN-lists it usually serves. See
    // MultiKeyCoveringCursor and effectiveHeapMergeMinKeys().
    static final int HEAP_MERGE_MIN_KEYS = 16;
    // Strict upper bound on the page frames one covering execution may emit, in every frame mode.
    //
    // PageFrameMemoryRecord.getRowId() packs the frame's index within the
    // PageFrameSequence into Rows.toRowID(frameIndex, rowIndex) = (frameIndex << 44) + rowIndex,
    // and PageFrameSequence.buildAddressCache() increments that index once per emitted frame with
    // no cap of its own. Past frame index 2^19 the shifted value overflows into the sign bit, and
    // AT exactly 2^19 it equals Long.MIN_VALUE == Numbers.LONG_NULL -- which first()/last() and
    // their siblings use as the "accumulator is empty" sentinel. Both mechanisms turn a signed
    // row-id comparison into a silently wrong aggregate; past 2^20 the index no longer fits at
    // all, and recordAt() reads a row of another frame. So the count must stay strictly below
    // Rows.MAX_SAFE_PARTITION_INDEX. Strictly below, not at it: live views already reserve the
    // top index as a slot sentinel (LiveViewPageFrameCursor.SLOT_PARTITION_INDEX,
    // LiveViewRecordCursor.SLOT_FRAME_INDEX), leaving 0 .. MAX_SAFE_PARTITION_INDEX - 1 usable.
    //
    // Every mode reaches it through its row cap: a scan emits one frame per cap's worth of each
    // (key, partition frame) pair's rows, so 2^19 frames of the default 65,536 rows are 34B rows,
    // and a lowered cairo.sql.parallel.covering.frame.rows reaches it with far fewer. Per-key mode
    // also reaches it through its pairs, the key count times the partition frames: 30 symbols over
    // two years of hourly partitions is 525,600 (key, partition) pairs, and 1,024 symbols over 520
    // daily windows is 532,480. Three mechanisms hold it: admitsPerKeyMode() takes per-key mode
    // only for shapes whose frame bound is below it; CoveringPageFrameCursor.widenFramesUnderLimit()
    // grows the row cap of a scan that has emitted FRAME_BUDGET_CHECK_FRAMES frames so that the
    // rest of it fits; and CoveringPageFrameCursor.finalizeFrame() fails the query rather than emit
    // a frame at the limit, which only a scan whose partition frames leave the widening no room,
    // or one of trillions of rows, can reach. This is a correctness invariant derived from the
    // row-id encoding, NOT a tuned constant, so it carries no test override.
    static final int MAX_PAGE_FRAMES = Rows.MAX_SAFE_PARTITION_INDEX;
    // The frames a covering execution emits before it checks that the rest of its scan fits
    // under MAX_PAGE_FRAMES, see CoveringPageFrameCursor.widenFramesUnderLimit(): an eighth of the
    // limit. An execution emits at most one frame per partition frame plus one per row cap's worth
    // of its rows, so one that emits fewer, which at the default 65,536 rows per frame takes billions
    // of selected rows, never computes the bound and keeps its configured frames; one that emits
    // more leaves at least 7/8 of the limit to the rest of its scan.
    static final int FRAME_BUDGET_CHECK_FRAMES = MAX_PAGE_FRAMES >> 3;
    // The density below which per-key mode is a pessimisation, in rows per
    // (key, partition-frame) pair, PER PASS THE CONSUMER MAKES OVER EACH FRAME.
    //
    // Per-key costs a FIXED cost per frame, independent of how many rows the frame carries, and
    // emits one frame per non-empty pair, so its win is entirely a function of how many rows
    // each pair holds. The crossover is that fixed cost divided by the per-row saving:
    //
    //     rowsPerPair* = fixedFrameCost / perRowSaving
    //
    // and the numerator belongs to the CONSUMER, not to this scan. That is why this is a base
    // rather than the whole answer. The vectorized Rosti group by publishes one task per
    // (frame, aggregate) pair -- see the nested `for (frameIndex) for (vafIndex)` dispatch in
    // griffin/engine/groupby/vect/GroupByRecordCursorFactory.buildRosti() -- so its per-frame
    // cost is proportional to the number of aggregate VALUES. The async group bys publish one
    // task per frame and update every aggregate in a single row-wise pass, so theirs is not.
    // Aggregate count still adds per-ROW cost there, but per-row cost is paid by BOTH modes and
    // cancels out of the ratio above. So the crossover moves ~4x between a one-aggregate and a
    // four-aggregate vectorized group by, and does not move at all between the same two on the
    // async sites. A single constant cannot be right for both.
    //
    // Hence: effectivePerKeyMinRowsPerPair() = this x the consumer's declared passes per frame,
    // which tryDisableTimestampOrdering() is told and this factory remembers.
    //
    // MEASURED, with the mode DRIVEN through setMinRowsPerKeyPartitionForTesting rather than
    // inferred from the data, both arms over the same bytes in the same engine, each block
    // checked against the mode counters and bookended by re-running the first arm, over all
    // THREE offer sites and at one and four aggregates (K=16xP=128 and K=4xP=512, 8 workers,
    // host load 24-30, best-of-15 after 5 warm-ups). Crossover, in rows per pair:
    //
    //     vectorized, 4 aggregates   330 - 350      (4 passes -> this x 4 = 256)
    //     vectorized, 1 aggregate     75 -  90      (1 pass  -> this x 1 =  64)
    //     async keyed, 4 aggregates   40 -  66      (1 pass)
    //     async keyed, 1 aggregate   <32 -  80      (1 pass)
    //     async not-keyed             36 -  58      (1 pass)
    //
    // Divided by the pass count, every one of those lands in 32-90, which is the claim this
    // constant rests on: the pass count is what the crossover actually scales with, and once it
    // is divided out a single base fits all five shapes. 64 is the largest power of two at or
    // below every measured crossover per pass. The residual error is bounded and stated: the
    // band a shape loses in is the gap between 64 x passes and that shape's own crossover, and
    // the worst measured case is a one-aggregate query at 64-90 rows per pair, where per-key
    // runs up to 1.31x SLOWER. Above the constant the win is large and grows: 2.2-4.4x at
    // 192-384 rows per pair on four of the five shapes.
    //
    // The previous single value of 256 was this base x 4 with the x4 hidden: it was swept on a
    // four-aggregate vectorized group by, the only shape for which it is right. On the other
    // four it declined per-key where per-key measured 2.2-3.4x FASTER, including on this PR's
    // own headline max() benchmark. 32, the value before that, is this base divided by 2 and was
    // wrong in the other direction on every shape.
    //
    // Unlike MAX_PAGE_FRAMES this IS a tuned constant: getting it wrong costs speed,
    // never correctness. That is exactly why it carries a test override and the ceiling does
    // not, and why the two are separate gates rather than one predicate -- a correctness
    // invariant must not be able to move when someone retunes a benchmark number. It is also
    // why framePassesPerFrame may be a hint: a consumer that under-states it only makes this
    // scan more willing to accept, which costs speed and nothing else.
    //
    // CoveringIndexPerKeyCrossoverPerfTest is the sweep, parameterised over the consumer shape,
    // and re-runs on demand.
    static final int PER_KEY_MIN_ROWS_PER_PAIR_BASE = 64;
    // Test-only crossover override; -1 means "use HEAP_MERGE_MIN_KEYS".
    @TestOnly
    static int heapMergeMinKeysOverride = -1;
    // Test-only count of opens that granted per-key mode / fell back to the merge. Neither the
    // plan nor the rows distinguish the two: the plan prints the plan-stable PERMISSION (see
    // toPlan), the advertised scan direction is the union over both modes, and a merged answer is
    // also the correct answer -- so a gate that wrongly fell back would leave every result
    // assertion passing. These counters are how a TEST reads the mode an execution chose; a user
    // reads the same fact, with the numbers behind it, from the debug record logFrameMode() writes.
    // Reset with resetModeSelectionsForTesting().
    @TestOnly
    static volatile long mergedModeOpensForTesting;
    @TestOnly
    static volatile long perKeyModeOpensForTesting;
    // Test-only snapshot of the last frame-mode decision, the fields of its debug record (see
    // logFrameMode()), which tests do not see. Plain stores: written once per per-key-eligible
    // open, read by the test thread after the query. Cleared by resetModeSelectionsForTesting().
    @TestOnly
    static int lastFrameModeCrossover;
    @TestOnly
    static long lastFrameModeFramesUpper;
    @TestOnly
    static long lastFrameModeKeys;
    @TestOnly
    static long lastFrameModePartitionsUpper;
    @TestOnly
    static boolean lastFrameModePerKey;
    @TestOnly
    static String lastFrameModeReason;
    @TestOnly
    static long lastFrameModeRowsPerPair;
    @TestOnly
    static CharSequence lastFrameModeTable;
    // Test-only crossover override, as an ABSOLUTE rows-per-pair value: it replaces the whole of
    // effectivePerKeyMinRowsPerPair(), pass count included, so a test that forces a mode gets the
    // mode it asked for whatever consumer it happens to be driving. -1 means "derive it", 0 means
    // "admit any density", which is how a test that is about the CEILING switches the heuristic
    // out of the way. There is deliberately no equivalent for the ceiling.
    @TestOnly
    static int perKeyMinRowsPerPairOverride = -1;
    // under this many scanned rows per (key, partition) seek, a small scan is read instead of the covering
    // plan, see estimateSelection()
    static final long COVERING_MIN_ROWS_PER_KEY_SEEK = 16_384;
    // under this many scanned rows and COVERING_SEEK_RULE_MIN_SEEKS seeks either plan is quick, and the
    // covering plan stays
    static final long COVERING_SEEK_RULE_MIN_SCANNED_ROWS = 100_000;
    static final long COVERING_SEEK_RULE_MIN_SEEKS = 16;
    private static final Log LOG = LogFactory.getLog(CoveringIndexRecordCursorFactory.class);
    private static final ThreadLocal<MergeObserver> TEST_MERGE_OBSERVER = new ThreadLocal<>();
    // The plan this query would have got with /*+ no_covering *//*, held so a NULL key over a
    // partition that carries a column top can be served by it instead. Non-null only when the
    // key can be NULL, which the compiler knows: see SqlCodeGenerator's covering sites. A
    // factory that carries one advertises no page-frame cursor, because no index-scan backup
    // exposes frames.
    private final RecordCursorFactory backup;
    // the rows of a large scan decoded on the workers, see setParallelRows()
    static final long PARALLEL_ROWS_MIN = 262_144;
    private final long[] parallelRowsEstimate = new long[2];
    // the estimates' sample, see estimateSelection() and estimateRowsPerPair(), and their keys:
    // the symbol keys a selection estimate resolves, and the sorted index keys both count
    private final PostingEstimateSample estimateSample = new PostingEstimateSample();
    private final IntList estimateIndexKeys = new IntList();
    private final IntList estimateSymbolKeys = new IntList();
    private RecordCursorFactory parallelRows;
    private long parallelRowsOpens;
    private final IntList columnIndexes;
    private final CompositeAwarePartitionFrameCursor compositeFrameCursor = new CompositeAwarePartitionFrameCursor();

    private final PartitionFrameCursorFactory dfcFactory;
    private final int indexColumnIndex;
    // Set when /*+ force_use_covering *//* suppressed a backup this factory would otherwise
    // carry. The hint promises no column top on any partition the scan reads; checkHintPromise()
    // checks that per open rather than trusting it.
    private final boolean isBackupSuppressedByHint;
    // Whether this factory frees symbolFunction / keyValueFuncs itself. False when the backup
    // was built from them and so already owns them.
    private final boolean isKeyFunctionOwner;
    private final int keyQueryPosition;
    private final ObjList<Function> keyValueFuncs;
    private final IntList keyValueKeyCache;
    // Runtime-owned key list for adaptive symbol-pattern routing. The adaptive factory refreshes this
    // list before opening this delegate and retains ownership; this factory only reads it.
    private final IntList patternKeys;
    private final boolean latestBy;
    private final Function latestByFilter;
    private final RecordMetadata metadata;
    private final MultiKeyCoveringCursor multiKeyCursor;
    private final MultiKeyCoveringPageFrameCursor multiKeyPageFrameCursor;
    private final int[] queryColToIncludeIdx;
    private final SingleKeyCoveringCursor singleKeyCursor;
    private final SingleKeyCoveringPageFrameCursor singleKeyPageFrameCursor;
    private final Function symbolFunction;
    // PERMISSION, not mode. True once a consumer has proved it needs no
    // designated-timestamp order and has therefore released this factory from the
    // guarantee, via tryDisableTimestampOrdering(). It is written once, during code
    // generation, and is stable for the life of the (cached) plan, so every plan-time
    // answer -- getScanDirection(), toPlan(), producesMaterializedPageFrames() -- reads
    // THIS field.
    // <p>
    // Whether a given execution actually exercises the permission is a separate,
    // per-execution decision taken in getPageFrameCursor() and recorded on
    // MultiKeyCoveringPageFrameCursor.tsOrderedFrames. The permission is the union over
    // both modes: merged is strictly MORE ordered than "no guarantee", so advertising the
    // weaker answer and delivering the stronger one is pessimistic, never wrong.
    // Always false for single-key and latestBy, which never merge in the first place.
    // <p>
    // The permission never outruns the CAPABILITY: tryDisableTimestampOrdering() refuses unless
    // supportsPageFrameCursor() is true, so this field cannot be set on a factory that has no
    // page-frame path to run per-key on. Without that check a backup-carrying factory -- which
    // advertises no page frames at all -- could be granted the permission and would then report
    // SCAN_DIRECTION_OTHER and print "frames: per-key (unordered)" for a mode it can never run.
    // <p>
    // A factory is always BORN timestamp-ordered: the field has no constructor argument, so
    // tryDisableTimestampOrdering() is the only thing that can ever set it. That is what makes
    // "unordered implies a consumer asked for it" structural rather than a convention every
    // construction site happens to follow. There used to be a tsOrderedFrames constructor
    // parameter, passed true at all five sites; it is gone because a knob nobody turns states
    // a contract the code does not actually rely on.
    private boolean unorderedFramesPermitted;
    // How many passes the consumer that took the ordering opt-out makes over each page frame --
    // its per-frame cost multiplier, and therefore this scan's crossover multiplier. See
    // PER_KEY_MIN_ROWS_PER_PAIR_BASE.
    //
    // Written only by tryDisableTimestampOrdering(), beside unorderedFramesPermitted, and read
    // only from effectivePerKeyMinRowsPerPair(). That pairing is what makes it safe to hold on
    // the factory: the value is a property of the CONSUMER, which is fixed for the life of a
    // compiled plan, unlike the density, which is a property of the DATA and so must be re-read
    // per open. Born 1, and only ever read on a path that unorderedFramesPermitted already
    // gates, so the born value is reachable only as the neutral multiplier.
    private int framePassesPerFrame = 1;
    private int symbolKeyCache = SymbolTable.VALUE_NOT_FOUND;

    public CoveringIndexRecordCursorFactory(
            @NotNull RecordMetadata metadata,
            @NotNull PartitionFrameCursorFactory dfcFactory,
            int indexColumnIndex,
            Function symbolFunction,
            @NotNull IntList columnIndexes,
            int @NotNull [] queryColToIncludeIdx,
            @Nullable ObjList<Function> keyValueFuncs,
            boolean latestBy,
            @Nullable Function latestByFilter,
            @Nullable IntList patternKeys,
            @Nullable RecordCursorFactory backup,
            boolean isBackupSuppressedByHint
    ) {
        // keyValueFuncs (IN/= key list) and patternKeys (positive pattern's matched key set) are two
        // mutually exclusive ways to drive the multi-key merge; never both.
        assert keyValueFuncs == null || patternKeys == null;
        this.metadata = metadata;
        this.backup = backup;
        this.isKeyFunctionOwner = backup == null;
        this.isBackupSuppressedByHint = isBackupSuppressedByHint;
        this.dfcFactory = dfcFactory;
        this.indexColumnIndex = indexColumnIndex;
        this.keyQueryPosition = findQueryPosition(columnIndexes, indexColumnIndex);
        this.symbolFunction = symbolFunction;
        this.columnIndexes = columnIndexes;
        this.latestBy = latestBy;
        this.latestByFilter = latestByFilter;
        this.patternKeys = patternKeys;
        this.queryColToIncludeIdx = queryColToIncludeIdx;
        // Defensive copy. The caller passes intrinsicModel.keyValueFuncs, which is a
        // POOLED ObjList owned by the compiler's WhereClauseParser (ObjectPool<IntrinsicModel>).
        // SqlCompilers are pooled and shared across threads/connections, so when another
        // thread borrows the same compiler and recompiles, models.next() -> IntrinsicModel.clear()
        // -> keyValueFuncs.clear() nulls the backing array (Arrays.fill BEFORE pos=0). A concurrent
        // getCursor() on this still-cached factory would then read a stale size() (> 0) and a null
        // slot in Function.init(...), producing the intermittent NPE in issue #7294. We keep our own
        // list of the same Function instances -- which this factory owns and frees in close() (the
        // pooled model only clears references, never frees) -- to decouple from the model's lifecycle.
        this.keyValueFuncs = keyValueFuncs != null ? new ObjList<>(keyValueFuncs) : null;
        if (this.keyValueFuncs != null) {
            this.keyValueKeyCache = new IntList(this.keyValueFuncs.size());
            keyValueKeyCache.setAll(this.keyValueFuncs.size(), SymbolTable.VALUE_NOT_FOUND);
        } else {
            this.keyValueKeyCache = null;
        }
        int[] requiredIncludeIndices = buildRequiredIncludeIndices(queryColToIncludeIdx);

        int[] symInclCols = findSymbolIncludeCols(queryColToIncludeIdx, metadata);
        // Read the owned defensive copy (this.keyValueFuncs), never the pooled parameter. The two are
        // content-identical here (compiling thread owns the model exclusively during construction), but
        // the copy is the reference this factory owns and frees in close(); using it consistently avoids
        // a refactor hazard if the defensive copy above is ever changed or removed.
        final ObjList<Function> keyValueFuncsCopy = this.keyValueFuncs;
        if (keyValueFuncsCopy != null || patternKeys != null) {
            final int multiKeyCapacity = patternKeys != null ? 16 : keyValueFuncsCopy.size();
            final MergeObserver mergeObserver = TEST_MERGE_OBSERVER.get();
            this.multiKeyCursor = new MultiKeyCoveringCursor(indexColumnIndex, multiKeyCapacity, queryColToIncludeIdx, requiredIncludeIndices, symInclCols, columnIndexes, latestBy, metadata, mergeObserver);
            this.singleKeyCursor = null;
            this.multiKeyPageFrameCursor = !latestBy
                    ? new MultiKeyCoveringPageFrameCursor(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, metadata, columnIndexes, mergeObserver)
                    : null;
            this.singleKeyPageFrameCursor = null;
        } else {
            this.singleKeyCursor = new SingleKeyCoveringCursor(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, symInclCols, columnIndexes, latestBy, metadata);
            this.multiKeyCursor = null;
            this.singleKeyPageFrameCursor = !latestBy
                    ? new SingleKeyCoveringPageFrameCursor(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, metadata, columnIndexes)
                    : null;
            this.multiKeyPageFrameCursor = null;
        }
    }

    /**
     * Test-only hook that overrides the per-frame row cap so multi-frame /
     * resume code paths in {@link CoveringPageFrameCursor} can be exercised
     * with small inputs. Pass {@code -1} to clear the override and revert
     * to the engine configuration value.
     */
    @TestOnly
    public static void setMaxRowsPerFrameForTesting(int newCap) {
        CoveringPageFrameCursor.maxRowsPerFrameOverride = newCap;
    }

    /**
     * The effective multi-key merge crossover: the test override when set,
     * otherwise {@link #HEAP_MERGE_MIN_KEYS}. When the number of resolved keys
     * exceeds this, the multi-key cursors merge the per-key heads with a heap
     * ({@code O(log N)} per row) instead of the linear min-scan ({@code O(N)}).
     */
    static int effectiveHeapMergeMinKeys() {
        return heapMergeMinKeysOverride >= 0 ? heapMergeMinKeysOverride : HEAP_MERGE_MIN_KEYS;
    }

    /**
     * The effective per-key density crossover for THIS factory's consumer: the test override when
     * set, otherwise {@link #PER_KEY_MIN_ROWS_PER_PAIR_BASE} scaled by the passes that consumer
     * makes over each frame. Zero admits any density, which switches the performance heuristic
     * off without touching the correctness ceiling.
     * <p>
     * An instance method, not a static one, because the crossover is a function of the consumer
     * and a covering scan has exactly one: whoever took the ordering opt-out. Saturating on the
     * multiply, so a consumer reporting an absurd pass count declines per-key rather than
     * wrapping negative and admitting everything -- the safe direction for a performance hint
     * that arrives from outside.
     */
    int effectivePerKeyMinRowsPerPair() {
        if (perKeyMinRowsPerPairOverride >= 0) {
            return perKeyMinRowsPerPairOverride;
        }
        final long scaled = (long) PER_KEY_MIN_ROWS_PER_PAIR_BASE * framePassesPerFrame;
        return scaled > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) scaled;
    }

    /**
     * Test-only count of covered rows EAGERLY materialized at frame production
     * (via the cursor's {@code writeCoveredRow}). The single-key path is
     * metadata-only (decode runs on the workers), so this stays 0 for a
     * single-key-only query; the multi-key merge still materializes eagerly, so
     * it is &gt; 0 there. Reset with {@link #resetCoveredRowsWrittenForTesting()}.
     */
    @TestOnly
    public static long getCoveredRowsWrittenForTesting() {
        return CoveringPageFrameCursor.coveredRowsWrittenForTesting;
    }

    @TestOnly
    public static void resetCoveredRowsWrittenForTesting() {
        CoveringPageFrameCursor.coveredRowsWrittenForTesting = 0;
    }

    /**
     * Test-only view of {@link #hasAnyColumnTop} over the WHOLE table, so a test can compare the
     * answer against an independent oracle without going through a query.
     */
    @TestOnly
    public static boolean hasAnyColumnTopForTesting(TableReader reader, int writerIndex) {
        return hasAnyColumnTop(reader, writerIndex, null);
    }

    /**
     * Test-only count of {@code resumeKeyDrain()} calls since the last reset: how
     * many times a (key, partition) drain was continued because the preceding
     * frame hit {@code maxRowsPerFrame} rather than exhausting the key. Zero means
     * every key fit in a single frame and the multi-chunk resume branch never ran
     * -- which is the default for realistic row counts against the 1,000,000-row
     * frame cap, and is exactly what a test using
     * {@link #setMaxRowsPerFrameForTesting(int)} must rule out. Reset with
     * {@link #resetKeyDrainResumesForTesting()}.
     */
    @TestOnly
    public static long getKeyDrainResumesForTesting() {
        return CoveringPageFrameCursor.keyDrainResumesForTesting;
    }

    @TestOnly
    public static void resetKeyDrainResumesForTesting() {
        CoveringPageFrameCursor.keyDrainResumesForTesting = 0;
    }

    @TestOnly
    public static void clearMergeObserverForTesting() {
        TEST_MERGE_OBSERVER.remove();
    }

    /**
     * Test-only count of page-frame opens that were PERMITTED to run unordered and fell back
     * to the timestamp-ordered merge anyway. See {@link #mergedModeOpensForTesting} for why
     * nothing else can observe the decision. Reset with
     * {@link #resetModeSelectionsForTesting()}.
     */
    @TestOnly
    public static long getMergedModeOpensForTesting() {
        return mergedModeOpensForTesting;
    }

    /**
     * Test-only count of page-frame opens that actually ran the per-key (unordered) scan.
     * A test asserting that a shape still WINS per-key mode must assert on this and not on
     * the plan: the plan prints the plan-stable permission and says nothing about the mode
     * an execution chose, and a plan assertion has already survived three mutations that broke
     * per-key mode outright.
     */
    @TestOnly
    public static long getPerKeyModeOpensForTesting() {
        return perKeyModeOpensForTesting;
    }

    /**
     * Test-only read of {@link #PER_KEY_MIN_ROWS_PER_PAIR_BASE}, which is package-private in
     * {@code io.questdb.griffin.engine.table} and so unreadable from the test package.
     * <p>
     * It exists so the density fixtures can be STATED as multiples of the shipped base instead of
     * duplicating its value. A test that hard-codes the number instead is not pinned to it: it
     * silently stops meaning what its javadoc says the moment the base moves, which is exactly
     * what happened to the fixtures in this package when the crossover last changed. Multiply by
     * the passes the test's own query makes over each frame to get the crossover that query
     * actually faces -- see {@code effectivePerKeyMinRowsPerPair()}.
     */
    @TestOnly
    public static int getPerKeyMinRowsPerPairBaseForTesting() {
        return PER_KEY_MIN_ROWS_PER_PAIR_BASE;
    }

    @TestOnly
    public static void resetModeSelectionsForTesting() {
        perKeyModeOpensForTesting = 0;
        mergedModeOpensForTesting = 0;
        lastFrameModeReason = null;
    }

    /**
     * Test-only hook that lowers the multi-key merge crossover so the O(log N)
     * heap k-way merge (see {@link MultiKeyCoveringCursor}) can be exercised with
     * small IN-lists that would otherwise stay on the linear min-scan. Pass
     * {@code -1} to clear the override and revert to {@link #HEAP_MERGE_MIN_KEYS}.
     */
    @TestOnly
    public static void setHeapMergeMinKeysForTesting(int n) {
        heapMergeMinKeysOverride = n;
    }

    /**
     * Test-only hook that moves the per-key density crossover (see
     * {@link #PER_KEY_MIN_ROWS_PER_PAIR_BASE} and the consumer's pass count). The value is
     * ABSOLUTE: it replaces the derived crossover outright, pass count included, so a test that
     * forces a mode does not have to know which consumer it is driving. Pass {@code 0} to admit
     * any density -- what a test
     * about the frame-count CEILING wants, since a sparse ceiling-probing fixture would
     * otherwise be rejected by the heuristic and prove nothing about the bound. Pass
     * {@code -1} to clear the override.
     */
    @TestOnly
    public static void setMinRowsPerKeyPartitionForTesting(int n) {
        perKeyMinRowsPerPairOverride = n;
    }

    @TestOnly
    public static void setMergeObserverForTesting(MergeObserver observer) {
        TEST_MERGE_OBSERVER.set(observer);
    }

    @Override
    public void close() {
        parallelRows = Misc.free(parallelRows);
        // The backup runs the same scan over the same table with the same key, so the two
        // share the partition-frame factory, the LATEST ON filter and the key functions rather
        // than duplicating them. The BACKUP owns that shared set -- there is no non-owning
        // wrapper for any of them -- so freeing it here frees them, and we must not free them
        // again below. With no backup this factory is the sole owner and frees them itself.
        if (backup != null) {
            Misc.free(backup);
        } else {
            Misc.free(dfcFactory);
            Misc.free(latestByFilter);
        }
        // The composite wrapper is this factory's own, never shared with the backup.
        Misc.free(compositeFrameCursor);
        if (isKeyFunctionOwner) {
            Misc.free(symbolFunction);
            Misc.freeObjList(keyValueFuncs);
        }
        Misc.free(singleKeyCursor);
        Misc.free(multiKeyCursor);
        Misc.free(singleKeyPageFrameCursor);
        Misc.free(multiKeyPageFrameCursor);
    }

    /**
     * Whether this open must run the {@link #backup} plan instead of the covering one.
     * <p>
     * The sidecar holds one entry per posting and the chain holds no posting for a row below
     * the indexed column's top, so a NULL key over a partition that carries a top has nothing
     * to decode. Every other combination the sidecar answers correctly: a non-NULL key matches
     * only rows at or above the top, which do have postings, and an explicit NULL above the top
     * has one too.
     * <p>
     * The column-top half cannot be answered at compile time -- a top lives in {@code _cv},
     * which changes without a metadata-version bump that would invalidate this cached factory
     * -- so it is answered here, from the reader this open resolved.
     */
    private boolean mustUseBackup(PartitionFrameCursor frameCursor, boolean anyKeyIsNull) {
        if (backup == null) {
            // No backup to defer to. Either none was ever needed, or the hint suppressed one --
            // and a suppressed one is a promise that has to hold.
            checkHintPromise(frameCursor, anyKeyIsNull);
            return false;
        }
        if (!anyKeyIsNull) {
            return false;
        }
        final TableReader reader = frameCursor.getTableReader();
        return hasAnyColumnTop(reader, reader.getMetadata().getWriterIndex(indexColumnIndex), scannedIntervals(frameCursor));
    }

    /**
     * The designated-timestamp intervals the scan confines itself to, or null when it reads the
     * whole table -- or applies a filter it cannot describe, which the probe must treat the same
     * way. A partition outside them contributes no row, so its column top cannot make the scan
     * wrong.
     */
    private static @Nullable LongList scannedIntervals(PartitionFrameCursor frameCursor) {
        return frameCursor.hasIntervalFilter() ? frameCursor.getIntervals() : null;
    }

    /**
     * Enforces the {@code force_use_covering} promise: the resolved key is not NULL, or no
     * partition the scan READS carries a column top. Over a scanned top there is no posting to
     * decode, so the scan would drop rows or fabricate NULLs -- throw instead. An interval filter
     * admitting only top-free partitions keeps the promise; see {@link #scannedIntervals}.
     * <p>
     * A real exception, not an {@code assert}: it has to fire with {@code -ea} off, because the
     * alternative is the silent wrong answer the backup exists to remove.
     */
    private void checkHintPromise(PartitionFrameCursor frameCursor, boolean anyKeyIsNull) {
        if (!isBackupSuppressedByHint || !anyKeyIsNull) {
            return;
        }
        final TableReader reader = frameCursor.getTableReader();
        final TableReaderMetadata readerMetadata = reader.getMetadata();
        if (hasAnyColumnTop(reader, readerMetadata.getWriterIndex(indexColumnIndex), scannedIntervals(frameCursor))) {
            throw CairoException.nonCritical()
                    .put("key resolved to NULL over a column top, which the covering index cannot serve [hint=")
                    .put(SqlHints.FORCE_USE_COVERING_HINT)
                    .put(", column=").put(readerMetadata.getColumnName(indexColumnIndex))
                    .put("]; drop the hint, or keep the key non-NULL");
        }
    }

    /**
     * Whether any partition the scan reads lacks values for {@code writerIndex}. Delegates to
     * {@link ScannedColumnTopProbe}, which reads {@code _cv} and {@code _txn} only, so no
     * partition is opened.
     * <p>
     * {@code intervals} is the scan's designated-timestamp filter, or null for a whole-table
     * scan; see {@link #scannedIntervals}. A partition outside it holds no row this scan returns,
     * which is what lets {@code WHERE sym = null AND ts IN '<top-free day>'} keep the covering
     * plan on a table whose older partitions do lack values.
     */
    private static boolean hasAnyColumnTop(TableReader reader, int writerIndex, @Nullable LongList intervals) {
        return ScannedColumnTopProbe.hasAnyColumnTop(
                reader.getColumnVersionReader(),
                reader.getTxFile(),
                writerIndex,
                intervals
        );
    }

    /**
     * Estimates, from the posting index's per-key row counts, the rows this scan selects and the
     * rows a full scan of the same partition frames reads, from the sample
     * {@link IndexGatherRecordCursorFactory#estimateSelection} reads for an index gather
     * ({@link PostingEstimateSample}). It first counts the scanned rows from partition metadata
     * alone, and stops there when they are fewer than {@code minScannedRows}. Then it probes at
     * most 64 distinct partitions, evenly placed over the partitions with rows, and reads at most
     * 4096 (frame, key) counts: NULL, when listed, as it is, and an even sample of the other keys,
     * scaled up. A frame that has no posting reader, or whose counts the reader cannot give,
     * counts every row as selected, which leans towards the scan. The selection is the probed
     * frames' share extrapolated to the rows scanned. Clustered keys can be misestimated; that
     * only changes the plan, never the rows.
     * <p>
     * The keys must be known now, without an execution's bind values: the estimate answers
     * {@code false}, leaving the sink as it is, for a runtime-constant key (a bind variable),
     * symbol patterns and LATEST BY.
     *
     * @param minScannedRows the scanned rows under which no estimate is needed
     * @param sink           receives {selected, scanned}, and in a third element, when it has one,
     *                       the keys the table holds
     * @return whether the sink holds an estimate: false when the keys are not known, or fewer than
     * {@code minScannedRows} rows are scanned
     */
    public boolean estimateSelection(SqlExecutionContext executionContext, long minScannedRows, long[] sink) throws SqlException {
        if (latestBy || patternKeys != null) {
            return false;
        }
        if (keyValueFuncs != null) {
            for (int i = 0, n = keyValueFuncs.size(); i < n; i++) {
                if (keyValueFuncs.getQuick(i).isRuntimeConstant()) {
                    return false;
                }
            }
        } else if (symbolFunction == null || symbolFunction.isRuntimeConstant()) {
            return false;
        }
        final PostingEstimateSample sample = estimateSample;
        final IntList keys = estimateSymbolKeys;
        try (PartitionFrameCursor frameCursor = dfcFactory.getCursor(executionContext, columnIndexes, PartitionFrameCursorFactory.ORDER_ASC)) {
            final TableReader reader = frameCursor.getTableReader();
            // the keys against the table's symbol map; a value it does not hold selects no rows
            if (keyValueFuncs != null) {
                resolveKeys(frameCursor, executionContext, keys);
            } else {
                keys.clear();
                final int key = resolveKey(frameCursor, executionContext);
                if (key != SymbolTable.VALUE_NOT_FOUND) {
                    keys.add(key);
                }
            }
            final int keyCount = keys.size();
            if (sink.length > 2) {
                sink[2] = keyCount;
            }
            // the scanned rows first, from partition metadata, without opening a partition
            sample.walkMetadata(frameCursor);
            final long scanned = sample.getScanned();
            final long frameCount = sample.getFrameCount();
            if (scanned < minScannedRows) {
                sample.finish();
                // A small scan needs no estimate unless the covering plan's per-key cost dominates it: one
                // seek per (key, partition) for fewer than COVERING_MIN_ROWS_PER_KEY_SEEK scanned rows each
                // (a narrow time interval over an IN list of several keys), where reading the interval is cheaper. Report the
                // whole scan as selected, which picks the scan.
                if (keyCount > 1 && dfcFactory instanceof IntervalPartitionFrameCursorFactory
                        && (scanned >= COVERING_SEEK_RULE_MIN_SCANNED_ROWS || (long) keyCount * frameCount >= COVERING_SEEK_RULE_MIN_SEEKS)
                        && scanned < (long) keyCount * frameCount * COVERING_MIN_ROWS_PER_KEY_SEEK) {
                    sink[0] = scanned;
                    sink[1] = scanned;
                    return true;
                }
                return false;
            }
            if (sample.plan(toSortedIndexKeys(keys))) {
                final boolean hasNull = sample.hasNull();
                final int sampledKeyCount = sample.getSampledKeyCount();
                final int countsPerFrame = sampledKeyCount + (hasNull ? 1 : 0);
                frameCursor.toTop();
                PartitionFrame frame;
                while ((frame = sample.nextProbeFrame(frameCursor)) != null) {
                    final long rowLo = frame.getRowLo();
                    final long rowHi = frame.getRowHi();
                    final long rows = rowHi - rowLo;
                    final IndexReader indexReader = reader.getIndexReader(frame.getPartitionIndex(), indexColumnIndex, IndexReader.DIR_FORWARD);
                    if (!(indexReader instanceof AbstractPostingIndexReader posting)) {
                        sample.addProbe(rows, rows);
                        continue;
                    }
                    final long callerHiInclusive = rowHi - 1;
                    final long entryMax = posting.getEntryMaxValue();
                    final long clampedMax = entryMax >= 0 ? Math.min(callerHiInclusive, entryMax) : callerHiInclusive;
                    sample.addCounts(countsPerFrame);
                    final long nullSelected = hasNull ? countOrRows(posting, 0, rows, rowLo, callerHiInclusive, clampedMax) : 0;
                    long selected = 0;
                    for (int k = 0; k < sampledKeyCount; k++) {
                        selected += countOrRows(posting, sample.getSampledKey(k), rows, rowLo, callerHiInclusive, clampedMax);
                    }
                    sample.addProbe(nullSelected + sample.scaleNonNull(selected), rows);
                }
            }
            sample.finish();
            sink[0] = sample.getEstimatedSelected();
            sink[1] = scanned;
        }
        return true;
    }

    // a key's rows in the frame; a count the index cannot give (a clipped legacy EF block)
    // counts every row
    private static long countOrRows(AbstractPostingIndexReader posting, int indexKey, long rows, long rowLo, long callerHiInclusive, long clampedMax) {
        final long count = posting.estimateMatchesClamped(indexKey, rowLo, callerHiInclusive, clampedMax);
        // LONG_NULL answers a negative key only, and index keys are >= 0
        assert count != Numbers.LONG_NULL;
        return count == AbstractPostingIndexReader.ESTIMATE_REJECT ? rows : count;
    }

    // the symbol keys as sorted index keys, in a list this factory reuses
    private IntList toSortedIndexKeys(IntList symbolKeys) {
        final IntList indexKeys = estimateIndexKeys;
        indexKeys.clear();
        for (int i = 0, n = symbolKeys.size(); i < n; i++) {
            indexKeys.add(TableUtils.toIndexKey(symbolKeys.getQuick(i)));
        }
        indexKeys.sortGroups(1);
        return indexKeys;
    }

    private int resolveKey(PartitionFrameCursor frameCursor, SqlExecutionContext executionContext) throws SqlException {
        symbolFunction.init(frameCursor, executionContext);
        symbolKeyCache = frameCursor.getTableReader().getSymbolMapReader(indexColumnIndex).keyOf(symbolFunction.getStrA(null), symbolKeyCache);
        return symbolKeyCache;
    }

    private void resolveKeys(PartitionFrameCursor frameCursor, SqlExecutionContext executionContext, IntList keys) throws SqlException {
        Function.init(keyValueFuncs, frameCursor, executionContext, null);
        final SymbolMapReader smr = frameCursor.getTableReader().getSymbolMapReader(indexColumnIndex);
        keys.clear();
        for (int i = 0, n = keyValueFuncs.size(); i < n; i++) {
            final int key = smr.keyOf(keyValueFuncs.getQuick(i).getStrA(null), keyValueKeyCache.getQuick(i));
            keyValueKeyCache.setQuick(i, key);
            if (key != SymbolTable.VALUE_NOT_FOUND && !keys.contains(key)) {
                keys.add(key);
            }
        }
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (parallelRows != null && isParallelRowsWorthIt(executionContext)) {
            parallelRowsOpens++;
            return parallelRows.getCursor(executionContext);
        }
        PartitionFrameCursor frameCursor = compositeFrameCursor.of(
                dfcFactory.getCursor(
                        executionContext,
                        columnIndexes,
                        latestBy ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC
                ),
                latestBy
        );
        try {
            if (multiKeyCursor != null) {
                if (patternKeys != null) {
                    multiKeyCursor.multiKeys = patternKeys;
                    multiKeyCursor.of(frameCursor);
                } else {
                    resolveKeys(frameCursor, executionContext, multiKeyCursor.multiKeys);
                    if (mustUseBackup(frameCursor, multiKeyCursor.multiKeys.contains(SymbolTable.VALUE_IS_NULL))) {
                        frameCursor = Misc.free(frameCursor);
                        return backup.getCursor(executionContext);
                    }
                    // Always wire up the frame cursor and table reader, even when no
                    // keys resolve. Callers wrap us in operators (e.g. ORDER BY on a
                    // SYMBOL column) that probe baseCursor.getSymbolTable() during
                    // init, before any iteration. With an empty multiKeys list,
                    // hasNext()'s merge finds no per-key heads and
                    // openNextPartitionCursors() opens nothing, so it reports no rows.
                    multiKeyCursor.of(frameCursor);
                }
                multiKeyCursor.circuitBreaker = executionContext.getCircuitBreaker();
                multiKeyCursor.latestByFilter = latestByFilter;
                if (latestByFilter != null) {
                    latestByFilter.init(multiKeyCursor, executionContext);
                }
                return multiKeyCursor;
            }

            final int resolvedKey = resolveKey(frameCursor, executionContext);
            if (mustUseBackup(frameCursor, resolvedKey == SymbolTable.VALUE_IS_NULL)) {
                frameCursor = Misc.free(frameCursor);
                return backup.getCursor(executionContext);
            }
            singleKeyCursor.resolveKey(resolvedKey);
            singleKeyCursor.of(frameCursor);
            singleKeyCursor.circuitBreaker = executionContext.getCircuitBreaker();
            singleKeyCursor.latestByFilter = latestByFilter;
            if (latestByFilter != null) {
                latestByFilter.init(singleKeyCursor, executionContext);
            }
            return singleKeyCursor;
        } catch (Throwable th) {
            Misc.free(frameCursor);
            throw th;
        }
    }

    /**
     * The indexed column's index in the table reader.
     */
    public int getIndexColumnIndex() {
        return indexColumnIndex;
    }

    @Override
    public RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        // supportsPageFrameCursor() answers false whenever a backup exists, so nobody should
        // reach here in that state; the backup has no page-frame cursor to hand over to.
        assert backup == null : "page frames requested from a covering factory that carries a backup";
        if (multiKeyPageFrameCursor == null && singleKeyPageFrameCursor == null) {
            return null;
        }
        // A negative LIMIT routes the async filter through its backward
        // (negative-limit) path, which asks us for ORDER_DESC frames: highest
        // timestamps first. We honor it with a genuine backward scan -- DESC
        // partition iteration plus high row-range sub-frames emitted first --
        // rather than silently returning ascending frames.
        final boolean descending = order == PartitionFrameCursorFactory.ORDER_DESC;
        if (descending && multiKeyPageFrameCursor != null) {
            // The multi-key page-frame cursor merges keys forward only; it has no
            // backward scan. Codegen therefore routes multi-key negative-limit
            // queries to the serial path, so a backward scan must never reach here.
            throw CairoException.nonCritical().put("backward covering scan is not supported for multi-key index queries");
        }
        // Frames of up to cairo.sql.parallel.covering.frame.rows rows: each holds one key's rows of
        // one partition, which a worker reads, row ids and covered values, from the index, so a
        // key with many rows in a partition spreads over the workers as an index gather's tasks do.
        int configMaxRows = (int) Math.max(1, Math.min(
                executionContext.getPageFrameMaxRows(),
                executionContext.getCairoEngine().getConfiguration().getSqlParallelCoveringFrameRows()
        ));
        PartitionFrameCursor frameCursor = compositeFrameCursor.of(
                dfcFactory.getCursor(
                        executionContext,
                        columnIndexes,
                        descending ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC
                ),
                descending
        );
        try {
            if (multiKeyPageFrameCursor != null) {
                if (patternKeys != null) {
                    multiKeyPageFrameCursor.multiKeys = patternKeys;
                    selectFrameMode(frameCursor, frameCursor.getTableReader(), patternKeys, configMaxRows);
                    multiKeyPageFrameCursor.of(frameCursor, configMaxRows, false, executionContext.getMemoryTracker());
                    return multiKeyPageFrameCursor;
                }
                resolveKeys(frameCursor, executionContext, multiKeyPageFrameCursor.multiKeys);
                // A suppressed backup is exactly what leaves this page-frame cursor reachable
                // for a null-capable key, so the promise is checked here too. It runs BEFORE
                // mode selection: it throws, and the density estimate below walks the whole
                // partition-frame cursor, so there is no point paying for a decision about a
                // scan that is not going to run.
                checkHintPromise(frameCursor, multiKeyPageFrameCursor.multiKeys.contains(SymbolTable.VALUE_IS_NULL));
                // Per-key vs merged is decided HERE, per execution, and not where the
                // permission was granted. This is the only point that holds the exact key
                // set (resolved, deduped, VALUE_NOT_FOUND dropped -- the loop above just
                // built it), the OPEN partition-frame cursor, and the intervals a runtime
                // model resolved against this execution context. Code generation has none
                // of the three: bind variables are still VALUE_NOT_FOUND there, dedup has
                // not happened, and -- decisively -- factories are cached and re-executed,
                // so any partition count read at compile time is a snapshot that goes stale
                // as the table grows. A correctness bound cannot rest on that.
                selectFrameMode(frameCursor, frameCursor.getTableReader(), multiKeyPageFrameCursor.multiKeys, configMaxRows);
                // Always wire the frame cursor; callers may probe getSymbolTable()
                // before iteration. Empty multiKeys list yields no frames.
                multiKeyPageFrameCursor.of(frameCursor, configMaxRows, false, executionContext.getMemoryTracker());
                return multiKeyPageFrameCursor;
            }
            final int resolvedKey = resolveKey(frameCursor, executionContext);
            // See the multi-key branch above.
            checkHintPromise(frameCursor, resolvedKey == SymbolTable.VALUE_IS_NULL);
            singleKeyPageFrameCursor.resolvedKey = resolvedKey;
            singleKeyPageFrameCursor.of(frameCursor, configMaxRows, descending, executionContext.getMemoryTracker());
            singleKeyPageFrameCursor.setLeanProduction(executionContext.getCairoEngine().getConfiguration().isSqlParallelFrameDispatchEnabled());
            return singleKeyPageFrameCursor;
        } catch (Throwable th) {
            Misc.free(frameCursor);
            throw th;
        }
    }

    /**
     * Tests: the partitions the last estimate of this factory opened, see
     * {@link #estimateSelection} and {@code estimateRowsPerPair()}.
     */
    @TestOnly
    public int getLastEstimateOpenedPartitions() {
        return estimateSample.getOpenedPartitions();
    }

    /**
     * Tests: the partitions the last estimate of this factory probed, in walk order.
     */
    @TestOnly
    public IntList getLastEstimatePartitions() {
        return estimateSample.getProbedPartitions();
    }

    /**
     * Tests: the (frame, key) posting counts the last estimate of this factory read.
     */
    @TestOnly
    public long getLastEstimateProbes() {
        return estimateSample.getCounts();
    }

    /**
     * Tests: the text of the last frame-mode debug record, written through the record's own
     * formatter, or null when no open decided a frame mode since
     * {@link #resetModeSelectionsForTesting()}.
     */
    @TestOnly
    public static String getLastFrameModeForTesting() {
        if (lastFrameModeReason == null) {
            return null;
        }
        final Utf8StringSink sink = new Utf8StringSink();
        putFrameMode(
                sink,
                lastFrameModeTable,
                lastFrameModePerKey,
                lastFrameModeReason,
                lastFrameModeKeys,
                lastFrameModePartitionsUpper,
                lastFrameModeFramesUpper,
                lastFrameModeRowsPerPair,
                lastFrameModeCrossover
        );
        return sink.toString();
    }

    @TestOnly
    public long getParallelRowsOpens() {
        return parallelRowsOpens;
    }

    /**
     * Takes the parallel plan of this scan's rows: an Async Filter that passes every row of this
     * scan's page frames, decoded on the workers rather than on the cursor's thread. An open whose
     * scan selects at least {@link #PARALLEL_ROWS_MIN} rows by the posting index's counts takes it,
     * while the frames keep the scan's order; the factory frees it.
     */
    public void setParallelRows(RecordCursorFactory parallelRows) {
        this.parallelRows = parallelRows;
    }

    // An open reads its rows through the parallel plan when the frames are ordered and the scan
    // selects enough rows to pay for the dispatch.
    private boolean isParallelRowsWorthIt(SqlExecutionContext executionContext) throws SqlException {
        if (unorderedFramesPermitted || latestBy || !supportsPageFrameCursor()) {
            return false;
        }
        return estimateSelection(executionContext, PARALLEL_ROWS_MIN, parallelRowsEstimate)
                && parallelRowsEstimate[0] >= PARALLEL_ROWS_MIN;
    }

    @Override
    public int getScanDirection() {
        // Non-latestBy: partition iteration is ASC, and within each
        // partition rows are emitted in row-id ascending order (single
        // key directly; multi key via the row-id merge across per-key
        // posting cursors). Row-id is ts-ascending by the designated
        // timestamp contract, so the overall stream is ts-ascending and
        // SAMPLE BY / ORDER-BY-ts elision can trust this advertisement.
        // Single-key latestBy returns a single row (the latest for the one
        // resolved key), so it is trivially ts-ordered. Only multi-key
        // latestBy breaks the order: it emits one row per key in key order,
        // not ts order, so it alone advertises no ordering.
        // Unordered multi-key emits one key's posting list per frame, so the
        // stream is NOT ts-ascending and must not be advertised as such -- the
        // same reason multi-key latestBy advertises no ordering.
        // The per-key term reads the PERMISSION, not the per-execution mode: compile-time
        // callers consult it before any open picks a mode, so the answer has to hold for every
        // mode this factory could run. That union is SCAN_DIRECTION_OTHER, and an
        // execution that falls back to the merge only delivers MORE order than advertised.
        // No production reader of SCAN_DIRECTION_OTHER treats it as a positive enabler --
        // every one reads it as "no guarantee, so refuse or fall back" -- and
        // SCAN_DIRECTION_OTHER == 0, so even a careless == SCAN_DIRECTION_FORWARD test
        // fails safe.
        final int own = (unorderedFramesPermitted && multiKeyPageFrameCursor != null) || (latestBy && multiKeyCursor != null)
                ? SCAN_DIRECTION_OTHER
                : SCAN_DIRECTION_FORWARD;
        if (backup == null || backup.getScanDirection() == own) {
            return own;
        }
        // The backup may order rows differently -- FilterOnValues drains its per-key cursors
        // one after another under ORDER_BY_INVARIANT, which is not row-id order -- and the
        // generator elides an ORDER BY ts on whatever we answer here, before either delegate
        // runs. Advertise no ordering rather than the one only half of the pair keeps.
        return SCAN_DIRECTION_OTHER;
    }

    // Outside LATEST ON, and unless a consumer permitted unordered frames (tryDisableTimestampOrdering()), the cursor
    // reads ascending frames in row id order. When an open selects the backup instead, the export reads the backup's
    // rows, so the backup must answer for them as well.
    @Override
    public boolean hasTableScanTimestamp() {
        final int timestampIndex = metadata.getTimestampIndex();
        return !latestBy
                && !unorderedFramesPermitted
                && timestampIndex > -1
                && columnIndexes.getQuick(timestampIndex) == dfcFactory.getMetadata().getTimestampIndex()
                && (backup == null || backup.hasTableScanTimestamp());
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    /**
     * Whether this factory can serve a backward (negative-limit) page-frame scan.
     * Only single-key queries qualify: the single-key cursor implements a genuine
     * backward scan (DESC partitions, high row-range sub-frames first). The
     * multi-key cursor merges keys forward only -- it is globally
     * timestamp-ordered ascending, but has no backward scan -- so codegen routes
     * its negative limits to the serial path, where LimitRecordCursorFactory
     * computes last-N via size + skip over the ascending merge.
     * <p>
     * Delegates the backup test to {@link #supportsPageFrameCursor()} rather than repeating
     * it. The one caller consults this only after that method has already answered true, so a
     * separate {@code backup == null} term here could never decide anything on its own.
     */
    public boolean supportsNegativeLimitPageFrame() {
        return supportsPageFrameCursor() && singleKeyPageFrameCursor != null;
    }

    /**
     * A parallel GROUP BY or filter over this scan's frames reduces them on the query's thread
     * when they hold fewer than {@code cairo.sql.parallel.covering.local.max.rows} rows, counted
     * each time it opens.
     */
    @Override
    public long getLocalReduceMaxRows(SqlExecutionContext executionContext) {
        return executionContext.getCairoEngine().getConfiguration().getSqlParallelCoveringLocalMaxRows();
    }

    @Override
    public boolean supportsPageFrameCursor() {
        // A backup means this factory may serve the query from a plan that exposes no page
        // frames -- none of the index-scan factories do -- and the answer is baked at compile
        // time, before we know which one will run. Say no for both.
        return backup == null && (singleKeyPageFrameCursor != null || multiKeyPageFrameCursor != null);
    }

    /**
     * Only the multi-key (IN-list) merge materializes covered columns eagerly into the
     * frame buffers, so its raw page addresses are directly readable. Single-key
     * ({@code sym = 'x'}) frame production is metadata-only — the covered columns are
     * decoded on the async reduce workers and the raw addresses are placeholders — so a
     * raw page-frame reader (the DIRECT_PAGE_FRAME parquet export, QWP egress) would ship
     * all-null covered columns. Reporting false routes those readers through the row-wise
     * cursor path, which reads the covered columns the same way the query path does.
     * <p>
     * {@code unorderedFramesPermitted} is part of the answer for the same reason. Per-key mode is
     * metadata-only BY CONSTRUCTION: {@code nextImplPerKey()} reuses the single-key fill
     * precisely so every frame carries a real resolved symbol key and stays decodable on the
     * worker arm. Reporting true there would hand a DIRECT_PAGE_FRAME reader the very
     * placeholder addresses the single-key branch exists to keep away from it.
     * <p>
     * This MUST read the plan-stable permission and NOT the per-execution mode on
     * {@code MultiKeyCoveringPageFrameCursor}. The earlier justification -- "the flag is
     * written once, during code generation, and this method is consulted at execution time"
     * -- lapsed when mode selection moved into {@link #getPageFrameCursor}:
     * {@code ParquetExportMode.determineExportMode} calls this BEFORE the open, so the mode
     * field is still carrying the previous execution's answer (or its initial value) at that
     * moment. Reading the permission is the conservative direction: once unordered frames are
     * permitted this answers false, and an execution that then chose the merge merely exports
     * through the row-wise path it could have exported directly. The reverse mistake -- reading
     * a stale "merged" mode and reporting true while the open goes per-key -- would publish
     * placeholder addresses as data.
     * <p>
     * No consumer can reach the contradiction today: the permission is only granted under a
     * GROUP BY, and the export path does not look through one. That is a reason to state the
     * contract correctly, not a reason to leave it stated wrongly -- the failure mode is a
     * silent all-null column, not an error.
     */
    @Override
    public boolean producesMaterializedPageFrames() {
        return backup == null && multiKeyPageFrameCursor != null && !unorderedFramesPermitted;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("CoveringIndex");
        if (backup != null) {
            // Name the alternative in the plan: which of the two runs is decided per open,
            // and a reader looking at a slow or surprising query needs to see both.
            sink.meta("backup").val(true);
        }
        if (latestBy) {
            sink.meta("op").val("latest");
        }
        sink.meta("on").putColumnName(keyQueryPosition);
        boolean first = true;
        for (int q = 0; q < queryColToIncludeIdx.length; q++) {
            if (queryColToIncludeIdx[q] >= 0) {
                if (first) {
                    sink.meta("with");
                    first = false;
                } else {
                    sink.val(", ");
                }
                sink.putColumnName(q);
            }
        }
        // The PERMISSION, not the mode: a plan is printed without opening a cursor, so this is
        // the only answer available, and it is the honest one -- it states the frame-ordering
        // contract the parent operator must be prepared for, which is exactly the union over
        // the modes an execution may pick. See getScanDirection().
        if (unorderedFramesPermitted && multiKeyPageFrameCursor != null) {
            sink.attr("frames").val("per-key (unordered)");
        }
        // The decode strategy is intentionally derivable from the filter shape below rather than
        // emitted as a separate attr (which would churn every covering-plan golden test): a single
        // equality ("sym = 'x'") is produced metadata-only at frame production and decoded in
        // parallel on the reduce workers, whereas an IN-list ("sym IN (...)") is decoded eagerly via
        // the multi-key merge. The parallelism itself surfaces on the parent async operator's plan.
        // The "frames" attr above is the one exception: per-key reuses the single-key fill, so an
        // IN-list printed with it is metadata-only too, which the filter shape alone cannot say.
        if (patternKeys != null) {
            sink.attr("filter").putColumnName(keyQueryPosition).val(" matches pattern");
        } else if (keyValueFuncs != null) {
            sink.attr("filter").putColumnName(keyQueryPosition).val(" IN ").val(keyValueFuncs);
        } else {
            sink.attr("filter").putColumnName(keyQueryPosition).val('=').val(symbolFunction);
        }
        // The partition frame cursor child is printed like the sibling non-covering path
        // (FilterOnValuesRecordCursorFactory), so time-range pruning stays visible when a
        // query moves onto the covering index: "Interval forward scan" means the bounds
        // pruned partitions, "Frame forward scan" means they did not. RuntimeIntervalModel
        // resolves intervals against the execution context, so bounds derived from a bind
        // variable or scalar subquery print as concrete timestamps.
        sink.child(dfcFactory);
    }

    @Override
    public boolean tryDisableTimestampOrdering(
            boolean hasOrderSensitiveAggregates,
            @Nullable ListColumnFilter groupByKeyColumns,
            int framePassesPerFrame
    ) {
        // Per-key mode lives ONLY on the page-frame path, so a factory that produces no page
        // frames cannot run it and must not be granted it. Today that means a factory carrying a
        // backup: supportsPageFrameCursor() conjoins backup == null, because the compiler cannot
        // know which of the two delegates an open will pick, and no index-scan backup has frames.
        // <p>
        // No caller can currently reach that combination: all three sites that can make the offer
        // -- the two offerUnorderedScan() calls in SqlCodeGenerator and the vectorized site that
        // calls this method directly -- sit behind a supportsPageFrameCursor() test, so a
        // backup-carrying base is routed to the serial group by before any offer is made. That is
        // a property of ROUTING, though, held by the consumer, and the whole point of this method
        // is that a safety-critical property must be DECLARED rather than inferred. The backup
        // term in supportsPageFrameCursor() arrived in a6f64f5cfe (#7559) and is what opened this
        // gap -- exactly the kind of change that shifts routing quietly. So the capability is
        // checked here, where it is stated, rather than left to three call sites that happen to
        // test it and every future one that may not.
        // <p>
        // It is checked BEFORE the field write: every plan-time reader -- getScanDirection(),
        // toPlan(), producesMaterializedPageFrames() -- reads unorderedFramesPermitted, so a guard
        // placed after the write would return false and still have flipped the declaration.
        if (!supportsPageFrameCursor()) {
            return false;
        }
        // Only the multi-key merge pays for ordering: single-key frames are already
        // per-key, and multi-key latestBy has its own ordering contract.
        if (latestBy || multiKeyPageFrameCursor == null) {
            return false;
        }
        if (hasOrderSensitiveAggregates && !groupsByIndexKeyOnly(groupByKeyColumns)) {
            return false;
        }
        // Grant the permission only. Whether an execution exercises it is decided per open,
        // in getPageFrameCursor(): the sizes that make per-key mode legal (a frame count that
        // stays inside the row-id encoding) and worthwhile are not knowable here, and a value
        // read here would in any case be a compile-time snapshot baked into a cached plan.
        //
        // The pass count is the exception, and deliberately so: it describes the CONSUMER, which
        // is the one thing about this decision that a cached plan may safely bake in, because it
        // is fixed for the life of that plan. The density is not, which is why it is not kept
        // here. Clamped at 1 rather than trusted: this is a performance hint from another
        // factory, and the clamp is what keeps a nonsensical value from turning the density gate
        // off altogether. See PER_KEY_MIN_ROWS_PER_PAIR_BASE.
        this.framePassesPerFrame = Math.max(1, framePassesPerFrame);
        unorderedFramesPermitted = true;
        return true;
    }

    private static int[] buildRequiredIncludeIndices(int[] queryColToIncludeIdx) {
        int max = -1;
        for (int idx : queryColToIncludeIdx) {
            if (idx > max) {
                max = idx;
            }
        }
        if (max < 0) {
            return new int[0];
        }
        boolean[] seen = new boolean[max + 1];
        int count = 0;
        for (int idx : queryColToIncludeIdx) {
            if (idx >= 0 && !seen[idx]) {
                seen[idx] = true;
                count++;
            }
        }
        int[] result = new int[count];
        int w = 0;
        for (int i = 0; i <= max; i++) {
            if (seen[i]) {
                result[w++] = i;
            }
        }
        return result;
    }

    private static int findQueryPosition(IntList columnIndexes, int readerColIdx) {
        for (int q = 0, n = columnIndexes.size(); q < n; q++) {
            if (columnIndexes.getQuick(q) == readerColIdx) {
                return q;
            }
        }
        assert false : "indexed column not found in columnIndexes";
        return 0;
    }

    private static int[] findSymbolIncludeCols(int[] queryColToIncludeIdx, RecordMetadata metadata) {
        int count = 0;
        for (int q = 0; q < queryColToIncludeIdx.length; q++) {
            if (queryColToIncludeIdx[q] >= 0 && ColumnType.tagOf(metadata.getColumnType(q)) == ColumnType.SYMBOL) {
                count++;
            }
        }
        if (count == 0) {
            return null;
        }
        int[] result = new int[count];
        int idx = 0;
        for (int q = 0; q < queryColToIncludeIdx.length; q++) {
            if (queryColToIncludeIdx[q] >= 0 && ColumnType.tagOf(metadata.getColumnType(q)) == ColumnType.SYMBOL) {
                result[idx++] = q;
            }
        }
        return result;
    }

    /**
     * Open a forward {@link CoveringRowCursor} for a single key over a partition's
     * row range, or null when the key has no rows there (the native index reader
     * returns EmptyRowCursor, which is not a CoveringRowCursor). Shared by the
     * record and page-frame multi-key mergers, which hold one such cursor per key
     * at a time.
     */
    private static CoveringRowCursor openForwardCoveringCursor(
            IndexReader indexReader,
            int[] requiredIncludeIndices,
            int rawSymbolKey,
            long rowLo,
            long rowHi
    ) {
        final RowCursor rowCursor = indexReader.getCursor(
                TableUtils.toIndexKey(rawSymbolKey),
                rowLo,
                rowHi - 1,
                requiredIncludeIndices
        );
        if (rowCursor instanceof CoveringRowCursor coveringCursor) {
            return coveringCursor;
        }
        Misc.free(rowCursor);
        return null;
    }

    /**
     * Opens a source-aware Delta cursor when available, otherwise a native
     * covering posting cursor. Native storage is transactional and writers seal
     * sidecars before commit, so a partition that holds rows for the key returns
     * a CoveringRowCursor. A missing key returns EmptyRowCursor, which is
     * normalized to null so callers can advance to the next partition.
     */
    private static CoveringIndexCursor openTimestampBoundedCursor(
            IndexReader indexReader,
            int key,
            long rowLo,
            long rowHi,
            int[] requiredIncludeIndices,
            long timestampLo,
            long timestampHi
    ) {
        final SourceRowCursor sourceCursor = indexReader.getSourceRowCursor(
                key,
                requiredIncludeIndices,
                timestampLo,
                timestampHi
        );
        if (sourceCursor != null) {
            return sourceCursor;
        }
        final RowCursor rowCursor = indexReader.getCursor(key, rowLo, rowHi, requiredIncludeIndices);
        if (rowCursor instanceof CoveringRowCursor coveringCursor) {
            return coveringCursor;
        }
        Misc.free(rowCursor);
        return null;
    }

    /**
     * True when the consumer's grouping-column FILTER contains exactly this scan's index
     * column and nothing else.
     * <p>
     * <b>Why that is the safe condition.</b> Per-key mode delivers each key's rows
     * partition-ascending with ascending row ids inside, so a grouping that includes the
     * index key confines every group to one key's already-ordered posting list. Additional
     * grouping terms only narrow those groups further -- they cannot reorder rows drawn from
     * a single key's stream. That is what makes an order-sensitive aggregate
     * (first()/last()) safe over an otherwise unordered (per-key) scan.
     * <p>
     * <b>What this method actually accepts, which is narrower.</b> It inspects the
     * {@link ListColumnFilter}, which carries grouping COLUMNS only, and requires a column
     * count of exactly one. A SAMPLE BY bucket is a key FUNCTION, not a column, and never
     * enters the filter -- so {@code SELECT ts, first(value), param_id FROM t WHERE
     * param_id IN (...) SAMPLE BY 10s}, grouped by the bucket AND the index key, presents
     * here as {@code [param_id]} and is ACCEPTED. That is intentional: do not "fix" this to
     * compare against the SQL-level grouping, or that case (which is safe, and works today)
     * starts being rejected.
     * <p>
     * By the same count check, grouping by the index key plus another COLUMN --
     * {@code GROUP BY param_id, sensor} -- is REJECTED today. Accepting it would be sound by
     * the argument above, but this method does not do it, and nothing here should be read as
     * a general superset rule. Relaxing it is a separate change with its own tests.
     * <p>
     * The filter indexes this reads are positions in the consumer's base metadata, which
     * is this factory's own metadata, the same space {@link #keyQueryPosition} lives in.
     */
    private boolean groupsByIndexKeyOnly(@Nullable ListColumnFilter groupByKeyColumns) {
        return groupByKeyColumns != null
                && groupByKeyColumns.getColumnCount() == 1
                && groupByKeyColumns.getColumnIndexFactored(0) == keyQueryPosition;
    }

    /**
     * Pick this execution's frame mode and record it on the cursor. Merged is the answer
     * whenever the permission was never granted, and the answer in every ambiguous case:
     * it is the mode that exists today, the one whose ordering matches what the factory
     * advertises, and the one that is correct at any size: its frames are at most one per
     * partition frame plus the row cap's split, and the cursor widens the split to fit, see
     * {@code CoveringPageFrameCursor.widenFramesUnderLimit()}.
     * <p>
     * The ceiling below is a CORRECTNESS invariant, not a tuning knob. Per-key mode emits one
     * frame per non-empty (key, partition-frame) pair, so its frame count is the key count
     * MULTIPLIED by the partition-frame count, which no row cap can shrink -- and the frame index
     * is packed into the top 20 bits of every row id the async GROUP BY compares. See
     * {@link #MAX_PAGE_FRAMES}.
     * <p>
     * The bound is
     * <pre>frames &lt;= K * P_upper + rowsUpper / maxRowsPerFrame</pre>
     * because {@code frames = SUM over non-empty pairs of ceil(rows(k,p) / maxRowsPerFrame)}
     * and {@code ceil(a/m) <= 1 + a/m}. Every term is available here in O(1) or in two
     * partition binary searches, and none of them may under-count:
     * <ul>
     *     <li>{@code K} is exact -- the caller has just resolved, deduped and dropped
     *     VALUE_NOT_FOUND.</li>
     *     <li>{@code P_upper} is the frame cursor's {@code getFrameCountUpperBound()}, which
     *     never under-counts: the composite-aware wrapper adds a frame per composite piece
     *     boundary to its delegate's bound, an interval delegate counts its (interval,
     *     partition) pairs, and a full delegate its partitions. The partition count alone does
     *     NOT bound an interval or a composite walk -- 520 daily windows in one YEAR partition
     *     are 520 frames. Every cursor this factory opens answers; an unknown (-1) bound takes
     *     the merge.</li>
     *     <li>{@code rowsUpper} is {@code frameCursor.size()} when known; an interval cursor
     *     answers -1 rather than counting rows it has not walked, so it falls back to the
     *     reader's total row count, which bounds any interval subset of it. This closes the
     *     one gap a "K * P dominates in practice" argument leaves open, namely a deployment
     *     that shrinks cairo.sql.page.frame.max.rows far enough for the split term to matter.</li>
     * </ul>
     * Over-counting is the safe direction: it sends a borderline shape to the merge, which is
     * correct, and never the reverse.
     */
    private void selectFrameMode(
            PartitionFrameCursor frameCursor,
            TableReader reader,
            IntList keys,
            int configMaxRows
    ) {
        if (!unorderedFramesPermitted) {
            multiKeyPageFrameCursor.setTsOrderedFrames(true);
            return;
        }
        final boolean perKey = admitsPerKeyMode(frameCursor, reader, keys, configMaxRows);
        multiKeyPageFrameCursor.setTsOrderedFrames(!perKey);
        if (perKey) {
            perKeyModeOpensForTesting++;
        } else {
            mergedModeOpensForTesting++;
        }
    }

    /**
     * The per-execution frame-mode decision, as a DEBUG log record.
     * <p>
     * Nothing else surfaces it. {@code EXPLAIN} prints the plan-stable PERMISSION and must keep
     * doing so -- a plan that changed with the data would be worse than one that is blind to it
     * -- the advertised scan direction is the union over both modes, and a merged answer is also
     * the correct answer, so a shape that fell back leaves every result identical. A user who
     * wants to know which mode an execution took, and why, enables debug logging for this class.
     * <p>
     * DEBUG, because the record is written once per execution of every GROUP BY that may read per
     * key, and at INFO that is a line per dashboard refresh. With debug off the record is a no-op
     * and nothing is formatted. Every number the decision rests on is in the record, so it answers
     * "why" and not just "which": {@code rowsPerPair} against {@code crossover} for the density
     * gate, and {@code framesUpper} against {@code frameCeiling} for the correctness bound. A
     * {@code rowsPerPair} of -1 means the estimate found no bounded answer.
     * <p>
     * Tests do not see debug records: {@link #getLastFrameModeForTesting()} formats the decision
     * this method last stored through {@link #putFrameMode}, the formatter the record uses.
     */
    private void logFrameMode(
            boolean perKey,
            String reason,
            long keyCount,
            long partitionUpperBound,
            long frameUpperBound,
            long rowsPerPair,
            int minRowsPerPair
    ) {
        final CharSequence tableName = dfcFactory.getTableToken().getTableName();
        lastFrameModeTable = tableName;
        lastFrameModePerKey = perKey;
        lastFrameModeReason = reason;
        lastFrameModeKeys = keyCount;
        lastFrameModePartitionsUpper = partitionUpperBound;
        lastFrameModeFramesUpper = frameUpperBound;
        lastFrameModeRowsPerPair = rowsPerPair;
        lastFrameModeCrossover = minRowsPerPair;
        final LogRecord record = LOG.debug();
        putFrameMode(record, tableName, perKey, reason, keyCount, partitionUpperBound, frameUpperBound, rowsPerPair, minRowsPerPair);
        record.$();
    }

    // the text of the frame-mode record, see logFrameMode()
    private static void putFrameMode(
            Utf8Sink sink,
            CharSequence tableName,
            boolean perKey,
            String reason,
            long keyCount,
            long partitionUpperBound,
            long frameUpperBound,
            long rowsPerPair,
            int minRowsPerPair
    ) {
        sink.putAscii("covering scan frame mode [table=").put(tableName)
                .putAscii(", mode=").putAscii(perKey ? "per-key" : "merged")
                .putAscii(", reason=").putAscii(reason)
                .putAscii(", keys=").put(keyCount)
                .putAscii(", partitionsUpper=").put(partitionUpperBound)
                .putAscii(", framesUpper=").put(frameUpperBound)
                .putAscii(", frameCeiling=").put(MAX_PAGE_FRAMES)
                .putAscii(", rowsPerPair=").put(rowsPerPair)
                .putAscii(", crossover=").put(minRowsPerPair)
                .putAscii(']');
    }

    private boolean admitsPerKeyMode(
            PartitionFrameCursor frameCursor,
            TableReader reader,
            IntList keys,
            int configMaxRows
    ) {
        final long keyCount = keys.size();
        if (keyCount == 0) {
            // No key resolved: the cursor emits nothing either way. Merged keeps the
            // no-rows path on the mode the factory advertises without a special case.
            logFrameMode(false, "no-keys", 0, -1, -1, -1, -1);
            return false;
        }
        final long partitionUpperBound = frameCursor.getFrameCountUpperBound();
        // The wrapper answers whenever its delegate does, and both delegates dfcFactory opens,
        // the full and the interval cursors, answer once opened. The merge is the release-build
        // answer to an unknown bound, because the partition count does not bound frames that
        // windows or composite pieces split.
        assert partitionUpperBound >= 0 : "frame cursor offers no frame-count upper bound";
        if (partitionUpperBound < 0) {
            logFrameMode(false, "frame-bound-unknown", keyCount, -1, -1, -1, -1);
            return false;
        }
        final long scanRows = frameCursor.size();
        final long rowsUpperBound = scanRows >= 0 ? scanRows : reader.size();
        final int maxRowsPerFrame = CoveringPageFrameCursor.effectiveMaxRowsPerFrame(configMaxRows);
        // Saturating: a pathological K * P overflows long only past 2^63, but the sum is
        // written so that no intermediate can wrap back under the ceiling.
        final long pairUpperBound = keyCount > 0 && partitionUpperBound > Long.MAX_VALUE / keyCount
                ? Long.MAX_VALUE
                : keyCount * partitionUpperBound;
        final long splitTerm = maxRowsPerFrame > 0 ? rowsUpperBound / maxRowsPerFrame : Long.MAX_VALUE;
        final long frameUpperBound = pairUpperBound > Long.MAX_VALUE - splitTerm
                ? Long.MAX_VALUE
                : pairUpperBound + splitTerm;
        if (frameUpperBound >= MAX_PAGE_FRAMES) {
            // The correctness ceiling. Checked FIRST, and entirely from O(1) metadata, so the
            // shapes with the most (key, partition) pairs -- the ones whose density probe would
            // cost the most -- never pay for one.
            logFrameMode(false, "frame-ceiling", keyCount, partitionUpperBound, frameUpperBound, -1, -1);
            return false;
        }
        final int minRowsPerPair = effectivePerKeyMinRowsPerPair();
        if (minRowsPerPair <= 0) {
            logFrameMode(true, "density-gate-off", keyCount, partitionUpperBound, frameUpperBound, -1, minRowsPerPair);
            return true;
        }
        // -1 ("no bounded answer") compares false, i.e. falls back to the merge, which is the
        // right default for every ambiguous case: it is the mode that exists today and the one
        // whose ordering matches what the factory advertises.
        final long rowsPerPair = estimateRowsPerPair(frameCursor, reader, keys);
        final boolean perKey = rowsPerPair >= minRowsPerPair;
        logFrameMode(perKey, "density", keyCount, partitionUpperBound, frameUpperBound, rowsPerPair, minRowsPerPair);
        return perKey;
    }

    /**
     * Estimated rows per EMITTED (key, partition-frame) pair, or {@code -1} when no bounded
     * answer is available. This is the denominator of the performance crossover and the only
     * input to either gate that is not free.
     * <p>
     * <b>Emitted pairs, not sampled pairs.</b> Per-key mode produces one frame per NON-EMPTY
     * pair -- a key with no rows in a partition costs nothing, because
     * {@code openForwardCoveringCursor} hands back an empty row cursor and the drain skips it.
     * So the denominator counts only pairs the probe found rows in. Dividing by every sampled
     * pair scores a shape by how many of its keys are absent rather than by how much work each
     * emitted frame carries, and rejects shapes per-key wins by a wide margin: eight keys
     * round-robined one per partition at 1000 rows each is 1000 rows per emitted frame, 3.9x the
     * crossover, and scores 125 under the old denominator.
     * <p>
     * <b>Spread, not prefix.</b> The sample ({@link PostingEstimateSample}) spreads both axes
     * evenly across their whole range rather than taking a prefix. A prefix sample of the
     * partition axis reads the OLDEST partitions of a full scan, which is the one end whose
     * density is systematically unrepresentative: a single leading partition holding a handful
     * of rows drags the mean of a four-frame prefix far enough to flip the decision on an
     * otherwise uniform table, a symbol commissioned partway through history scores zero on every
     * partition that predates it, and a dense head above a long sparse tail is ADMITTED -- the
     * exact inversion this gate exists to prevent.
     * <p>
     * <b>Budget and exactness.</b> The estimate probes at most 64 distinct partitions, the
     * floor(j * G / min(G, 64))-th of the G partitions with frames, and reads at most 4096
     * (frame, key) counts: kS = min(K, 4096 / min(G, 64)) keys per frame, up to
     * 4096 / (min(G, 64) * kS) frames per probed partition. With G and K at most 64 every pair is
     * probed and the answer is EXACT. Past that the estimate samples: NULL, when listed, counts
     * as it is, and the other keys are an even sample whose rows and pairs both scale by the
     * share of the keys they stand for. The newest partitions after the last target are never
     * probed: keys that only they hold find no pair, and the open takes the merge.
     * <p>
     * <b>Cost.</b> Up to 4096 calls to {@code estimateMatchesClamped}, which answers from
     * generation metadata with no O(rows) walk; one {@code getIndexReader} per probed frame, in at
     * most 64 partitions, which both modes would open anyway; and two walks of the partition-frame
     * cursor: one from partition metadata to count the partitions with frames, and one that stops
     * after the last target. Frames the sample skips are requested with a saturated skip target,
     * which the full cursors answer from partition metadata without opening the partition; the
     * interval cursors ignore the skip target and resolve every frame, so for them the estimate
     * roughly doubles frame resolution -- O(partitions), against a scan that is O(rows).
     * <p>
     * {@code estimateMatchesClamped} returns an exact count for a sealed generation and a
     * conservative upper bound otherwise; over-counting biases toward per-key, which costs
     * speed only. Its non-numeric answer -- {@code ESTIMATE_REJECT} for a clipped legacy
     * unranked Elias-Fano blob with no bounded rank metadata -- means "no bounded answer", and
     * so does a sample that found
     * no usable frame, or no non-empty pair, at all. A frame without a posting reader (a
     * partition that predates the column) is skipped, counted in neither.
     * <p>
     * The cursor is single-pass but rewindable, and it is rewound in a {@code finally} before
     * the caller hands it to {@code MultiKeyCoveringPageFrameCursor.of()}. The same
     * walk-then-{@code toTop()} shape is used by {@code SingleKeyCoveringCursor.size()} in this
     * file and by {@code AdaptiveSymbolPatternRecordCursorFactory.estimate()}.
     */
    private long estimateRowsPerPair(
            PartitionFrameCursor frameCursor,
            TableReader reader,
            IntList keys
    ) {
        final PostingEstimateSample sample = estimateSample;
        double nullRows = 0;
        double nullPairs = 0;
        double rows = 0;
        double pairs = 0;
        try {
            sample.walkMetadata(frameCursor);
            if (!sample.plan(toSortedIndexKeys(keys))) {
                return -1;
            }
            final boolean hasNull = sample.hasNull();
            final int sampledKeyCount = sample.getSampledKeyCount();
            final int countsPerFrame = sampledKeyCount + (hasNull ? 1 : 0);
            frameCursor.toTop();
            PartitionFrame frame;
            while ((frame = sample.nextProbeFrame(frameCursor)) != null) {
                final IndexReader indexReader = reader.getIndexReader(
                        frame.getPartitionIndex(), indexColumnIndex, IndexReader.DIR_FORWARD);
                if (!(indexReader instanceof AbstractPostingIndexReader posting)) {
                    // A partition predating the index yields a non-posting null reader, which has
                    // no metadata count. Drop it from BOTH numerator and denominator rather than
                    // scoring it zero: scoring it zero would drag the mean down and reject on the
                    // strength of a partition the estimate never actually looked at.
                    continue;
                }
                // Bounds mirror the cheap-chunk fill and SingleKeyCoveringCursor.size(): the gen
                // walk clamps the inclusive upper bound to min(rowHi - 1, entryMaxValue), while
                // the implicit-null prefix (key 0) is clamped by columnTop only and so takes the
                // UNCLAMPED rowHi - 1.
                final long rowLo = frame.getRowLo();
                final long callerHiInclusive = frame.getRowHi() - 1;
                final long entryMax = posting.getEntryMaxValue();
                final long clampedMax = entryMax >= 0 ? Math.min(callerHiInclusive, entryMax) : callerHiInclusive;
                sample.addCounts(countsPerFrame);
                // k = -1 is NULL, index key 0, counted as it is
                for (int k = hasNull ? -1 : 0; k < sampledKeyCount; k++) {
                    final long count = posting.estimateMatchesClamped(k < 0 ? 0 : sample.getSampledKey(k), rowLo, callerHiInclusive, clampedMax);
                    // LONG_NULL answers a negative key only, and index keys are >= 0
                    assert count != Numbers.LONG_NULL;
                    if (count == AbstractPostingIndexReader.ESTIMATE_REJECT) {
                        return -1;
                    }
                    if (count > 0) {
                        // a group drawn by its rows counts inversely to them, see getProbeSumWeight()
                        final double weight = sample.getProbeSumWeight();
                        if (k < 0) {
                            nullRows += count * weight;
                            nullPairs += weight;
                        } else {
                            rows += count * weight;
                            pairs += weight;
                        }
                    }
                }
            }
        } finally {
            sample.finish();
            frameCursor.toTop();
        }
        if (nullPairs + pairs == 0) {
            // Either no usable frame, or the sampled keys hold no rows anywhere the sample
            // looked. Both are "no bounded answer", and both fall back to the merge.
            return -1;
        }
        // the weights land a few ulps under the exact quotient of equal groups; the relative 1e-9
        // keeps its floor
        if (!sample.isScaled()) {
            return (long) ((nullRows + rows) / (nullPairs + pairs) * (1 + 1e-9));
        }
        // the sampled keys' rows and pairs stand for all the non-NULL keys'; NULL's as they are
        final double scale = sample.scaleOfNonNull();
        return (long) ((nullRows + rows * scale) / (nullPairs + pairs * scale) * (1 + 1e-9));
    }

    /**
     * A run of a single-key covering scan's next rows, offered as a {@link RecordBlock}: the rows the
     * posting cursor's decoded block holds next, whose covered values are consecutive in the
     * generation's sidecar values (see {@link CoveringRowCursor#peekCoveredRun(int)}). Every
     * column of the scan is a fixed-width covered column, read at its decoded block, or the indexed
     * symbol, the key repeated: a scan with a var-size column offers no blocks. The rows' records
     * ({@link #getRecordAt(int)}) are a {@link CoveringRecord} over the same values, so a block row
     * reads as the cursor's record would.
     */
    private static class CoveringBlock implements RecordBlock, QuietCloseable {
        private final long[] addresses;
        private final int[] columnSizes;
        private final int[] includeIndexes;
        private final CoveringRecord record;
        private final BlockValues values;
        private int keyCapacity;
        private long keyColumnAddr;
        private int rowCount;

        CoveringBlock(int[] queryColToIncludeIdx, RecordMetadata metadata) {
            final int columnCount = queryColToIncludeIdx.length;
            this.addresses = new long[columnCount];
            this.columnSizes = new int[columnCount];
            this.includeIndexes = queryColToIncludeIdx;
            int maxInclude = -1;
            for (int q = 0; q < columnCount; q++) {
                final int includeIdx = queryColToIncludeIdx[q];
                columnSizes[q] = includeIdx == -1 ? Integer.BYTES : ColumnType.sizeOf(metadata.getColumnType(q));
                maxInclude = Math.max(maxInclude, includeIdx);
            }
            this.values = new BlockValues(maxInclude + 1);
            this.record = new CoveringRecord(queryColToIncludeIdx, metadata);
            this.record.of(values);
        }

        // every column is the indexed symbol or a fixed-width covered column
        static boolean isEligible(int[] queryColToIncludeIdx, RecordMetadata metadata) {
            if (queryColToIncludeIdx.length == 0) {
                return false;
            }
            for (int q = 0, n = queryColToIncludeIdx.length; q < n; q++) {
                final int includeIdx = queryColToIncludeIdx[q];
                if (includeIdx < -1 || (includeIdx >= 0 && (ColumnType.isVarSize(metadata.getColumnType(q)) || ColumnType.sizeOf(metadata.getColumnType(q)) <= 0))) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public void close() {
            if (keyColumnAddr != 0) {
                keyColumnAddr = Unsafe.free(keyColumnAddr, (long) keyCapacity * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                keyCapacity = 0;
            }
        }

        @Override
        public long getColumnAddress(int columnIndex) {
            return addresses[columnIndex];
        }

        @Override
        public long getColumnStride(int columnIndex) {
            return columnSizes[columnIndex];
        }

        @Override
        public Record getRecordAt(int row) {
            values.row = row;
            return record;
        }

        @Override
        public int getRowCount() {
            return rowCount;
        }

        boolean of(CoveringRowCursor cursor, int rows, int symbolKey) {
            final int ordinal = cursor.getCoveredRunOrdinal();
            if (ordinal < 0) {
                return false;
            }
            for (int q = 0, n = addresses.length; q < n; q++) {
                final int includeIdx = includeIndexes[q];
                if (includeIdx == -1) {
                    continue;
                }
                final long base = cursor.getCoveredBlockAddress(includeIdx);
                if (base == 0) {
                    return false;
                }
                final long address = base + (long) ordinal * columnSizes[q];
                addresses[q] = address;
                values.addresses[includeIdx] = address;
            }
            for (int q = 0, n = addresses.length; q < n; q++) {
                if (includeIndexes[q] == -1) {
                    if (keyCapacity < rows) {
                        keyColumnAddr = Unsafe.realloc(keyColumnAddr, (long) keyCapacity * Integer.BYTES, (long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                        keyCapacity = rows;
                    }
                    for (int r = 0; r < rows; r++) {
                        Unsafe.putInt(keyColumnAddr + (long) r * Integer.BYTES, symbolKey);
                    }
                    addresses[q] = keyColumnAddr;
                }
            }
            record.setSymbolKey(symbolKey);
            rowCount = rows;
            return true;
        }
    }

    /**
     * The covered values of a {@link CoveringBlock}'s row, for its {@link CoveringRecord}: each
     * include column's value at the block address the block resolved, for the row it was last
     * positioned at. It serves fixed-width values only, as a block holds no other column.
     */
    private static class BlockValues implements CoveringRowCursor {
        final long[] addresses;
        int row;

        BlockValues(int includeCount) {
            this.addresses = new long[Math.max(1, includeCount)];
        }

        @Override
        public ArrayView getCoveredArray(int includeIdx, int columnType) {
            throw new UnsupportedOperationException();
        }

        @Override
        public BinarySequence getCoveredBin(int includeIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getCoveredBinLen(int includeIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public byte getCoveredByte(int includeIdx) {
            return Unsafe.getByte(addresses[includeIdx] + row);
        }

        @Override
        public double getCoveredDouble(int includeIdx) {
            return Unsafe.getDouble(addresses[includeIdx] + (long) row * Double.BYTES);
        }

        @Override
        public float getCoveredFloat(int includeIdx) {
            return Unsafe.getFloat(addresses[includeIdx] + (long) row * Float.BYTES);
        }

        @Override
        public int getCoveredInt(int includeIdx) {
            return Unsafe.getInt(addresses[includeIdx] + (long) row * Integer.BYTES);
        }

        @Override
        public long getCoveredLong(int includeIdx) {
            return Unsafe.getLong(addresses[includeIdx] + (long) row * Long.BYTES);
        }

        @Override
        public long getCoveredLong128Hi(int includeIdx) {
            return Unsafe.getLong(addresses[includeIdx] + (long) row * 16 + 8);
        }

        @Override
        public long getCoveredLong128Lo(int includeIdx) {
            return Unsafe.getLong(addresses[includeIdx] + (long) row * 16);
        }

        @Override
        public long getCoveredLong256_0(int includeIdx) {
            return Unsafe.getLong(addresses[includeIdx] + (long) row * 32);
        }

        @Override
        public long getCoveredLong256_1(int includeIdx) {
            return Unsafe.getLong(addresses[includeIdx] + (long) row * 32 + 8);
        }

        @Override
        public long getCoveredLong256_2(int includeIdx) {
            return Unsafe.getLong(addresses[includeIdx] + (long) row * 32 + 16);
        }

        @Override
        public long getCoveredLong256_3(int includeIdx) {
            return Unsafe.getLong(addresses[includeIdx] + (long) row * 32 + 24);
        }

        @Override
        public short getCoveredShort(int includeIdx) {
            return Unsafe.getShort(addresses[includeIdx] + (long) row * Short.BYTES);
        }

        @Override
        public CharSequence getCoveredStrA(int includeIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getCoveredStrB(int includeIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Utf8Sequence getCoveredVarcharA(int includeIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Utf8Sequence getCoveredVarcharB(int includeIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasNext() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isCoveredAvailable(int includeIdx) {
            return true;
        }

        @Override
        public long next() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long seekToLast() {
            throw new UnsupportedOperationException();
        }
    }

    private static abstract class CoveringCursor implements RecordCursor {
        protected final IntList columnIndexes;
        protected final CoveringRecord coveringRecord;
        // the block peekRecordBlock() offers, null when this cursor offers none, see CoveringBlock
        protected CoveringBlock block;
        protected final int indexColumnIndex;
        protected final boolean latestBy;
        protected final int[] requiredIncludeIndices;
        protected final SymbolTable[] symTablesCache;
        protected final int[] symbolIncludeCols;
        protected SqlExecutionCircuitBreaker circuitBreaker;
        // Native and Delta cursors stay on separate fields and call sites, so each site
        // keeps a single receiver type and the JIT inlines the row loop.
        protected CoveringRowCursor currentRowCursor;
        protected SourceRowCursor currentSourceCursor;
        protected PartitionFrameCursor frameCursor;
        protected Function latestByFilter;
        protected TableReader tableReader;

        CoveringCursor(int indexColumnIndex, int[] queryColToIncludeIdx,
                       int[] requiredIncludeIndices, int[] symbolIncludeCols, IntList columnIndexes,
                       boolean latestBy, RecordMetadata metadata) {
            this.indexColumnIndex = indexColumnIndex;
            this.coveringRecord = new CoveringRecord(queryColToIncludeIdx, metadata);
            this.requiredIncludeIndices = requiredIncludeIndices;
            this.symbolIncludeCols = symbolIncludeCols;
            this.symTablesCache = symbolIncludeCols != null ? new SymbolTable[queryColToIncludeIdx.length] : null;
            this.columnIndexes = columnIndexes;
            this.latestBy = latestBy;
        }

        @Override
        public void close() {
            // Free the row cursor BEFORE the frame cursor. The frame cursor owns the
            // TableReader and Misc.free(frameCursor) returns it to the pool; once pooled,
            // another thread can acquire+reload the reader and close the per-partition
            // PostingIndex*Reader that currentRowCursor was checked out from. Closing the
            // row cursor first guarantees its owning reader is still open (this thread
            // still holds it), so the cursor re-pools into a live reader rather than a
            // stale/closed one. Mirrors CoveringPageFrameCursor.close() (closePendingCursor
            // before freeing frameCursor).
            freeCurrentCursors();
            frameCursor = Misc.free(frameCursor);
            Misc.free(block);
        }

        @Override
        public Record getRecord() {
            return coveringRecord;
        }

        @Override
        public Record getRecordB() {
            throw new UnsupportedOperationException("CoveringIndex does not support random access");
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (frameCursor == null) {
                return EmptySymbolMapReader.INSTANCE;
            }
            return frameCursor.getSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public boolean hasNext() {
            // Consult the breaker at the top, so empty/no-match scans (frameCursor null, or no rows for
            // the key) still observe cancellation, and long index scans stay cancellable.
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (frameCursor == null) {
                return false;
            }
            if (latestBy) {
                return hasNextLatestBy();
            }
            while (true) {
                if (currentRowCursor != null && currentRowCursor.hasNext()) {
                    coveringRecord.setRowId(currentRowCursor.next());
                    return true;
                }
                if (currentSourceCursor != null && currentSourceCursor.hasNext()) {
                    coveringRecord.setRowId(currentSourceCursor.nextOrdinal());
                    return true;
                }
                if (!advanceKey()) {
                    return false;
                }
            }
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (frameCursor == null) {
                return EmptySymbolMapReader.INSTANCE;
            }
            return frameCursor.newSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public @Nullable RecordBlock peekRecordBlock(int maxRows) {
            if (block == null || frameCursor == null || latestBy || currentRowCursor == null) {
                return null;
            }
            final int rows = currentRowCursor.peekCoveredRun(maxRows);
            if (rows <= 0 || !block.of(currentRowCursor, rows, coveringRecord.symbolKey)) {
                return null;
            }
            return block;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException("CoveringIndex does not support random access");
        }

        @Override
        public void skipRecordBlock(int rowCount) {
            if (rowCount > 0) {
                currentRowCursor.skipCoveredRun(rowCount);
                coveringRecord.setRowId(currentRowCursor.next());
            }
        }

        @Override
        public boolean supportsRecordBlocks() {
            return block != null && !latestBy;
        }

        @Override
        public void toTop() {
            if (frameCursor != null) {
                frameCursor.toTop();
            }
            freeCurrentCursors();
            resetIterationState();
        }

        abstract boolean advanceKey();

        boolean findLatestRow(int rawSymbolKey) {
            while (true) {
                PartitionFrame frame = frameCursor.next();
                if (frame == null) {
                    return false;
                }
                int partitionIndex = frame.getPartitionIndex();
                long rowLo = frame.getRowLo();
                long rowHi = frame.getRowHi() - 1;
                long timestampLo = frame.getTimestampLo();
                long timestampHi = frame.getTimestampHi();
                int indexKey = TableUtils.toIndexKey(rawSymbolKey);

                if (latestByFilter != null) {
                    IndexReader bwdReader = tableReader.getIndexReader(
                            partitionIndex, indexColumnIndex, IndexReader.DIR_BACKWARD);
                    CoveringIndexCursor bwdCursor = openTimestampBoundedCursor(
                            bwdReader,
                            indexKey,
                            rowLo,
                            rowHi,
                            requiredIncludeIndices,
                            timestampLo,
                            timestampHi
                    );
                    try {
                        if (bwdCursor instanceof SourceRowCursor sourceCursor) {
                            freeCurrentCursors();
                            currentSourceCursor = sourceCursor;
                            bwdCursor = null;
                            coveringRecord.of(sourceCursor);
                            coveringRecord.setSymbolKey(rawSymbolKey);
                            while (sourceCursor.hasNext()) {
                                coveringRecord.setRowId(sourceCursor.nextOrdinal());
                                if (latestByFilter.getBool(coveringRecord)) {
                                    return true;
                                }
                            }
                        } else if (bwdCursor instanceof CoveringRowCursor crc) {
                            freeCurrentCursors();
                            currentRowCursor = crc;
                            bwdCursor = null;
                            coveringRecord.of(crc);
                            coveringRecord.setSymbolKey(rawSymbolKey);
                            while (crc.hasNext()) {
                                coveringRecord.setRowId(crc.next());
                                if (latestByFilter.getBool(coveringRecord)) {
                                    return true;
                                }
                            }
                        }
                    } finally {
                        Misc.free(bwdCursor);
                    }
                } else {
                    IndexReader bwdReader = tableReader.getIndexReader(
                            partitionIndex, indexColumnIndex, IndexReader.DIR_BACKWARD);
                    CoveringIndexCursor rowCursor = openTimestampBoundedCursor(
                            bwdReader,
                            indexKey,
                            rowLo,
                            rowHi,
                            requiredIncludeIndices,
                            timestampLo,
                            timestampHi
                    );
                    try {
                        // The reader is backward: hasNext() positions a Delta cursor on the logically last row.
                        if (rowCursor instanceof SourceRowCursor sourceCursor) {
                            if (sourceCursor.hasNext()) {
                                final long lastRowId = sourceCursor.nextOrdinal();
                                freeCurrentCursors();
                                currentSourceCursor = sourceCursor;
                                rowCursor = null;
                                coveringRecord.of(sourceCursor);
                                coveringRecord.setSymbolKey(rawSymbolKey);
                                coveringRecord.setRowId(lastRowId);
                                return true;
                            }
                            freeCurrentCursors();
                        } else if (rowCursor instanceof CoveringRowCursor crc) {
                            final long lastRowId = crc.seekToLast();
                            if (lastRowId >= 0) {
                                freeCurrentCursors();
                                currentRowCursor = crc;
                                rowCursor = null;
                                coveringRecord.of(crc);
                                coveringRecord.setSymbolKey(rawSymbolKey);
                                coveringRecord.setRowId(lastRowId);
                                return true;
                            }
                            freeCurrentCursors();
                        }
                    } finally {
                        Misc.free(rowCursor);
                    }
                }
            }
        }

        void freeCurrentCursors() {
            currentRowCursor = Misc.free(currentRowCursor);
            currentSourceCursor = Misc.free(currentSourceCursor);
        }

        abstract boolean hasNextLatestBy();

        void of(PartitionFrameCursor frameCursor) {
            this.frameCursor = frameCursor;
            this.tableReader = frameCursor.getTableReader();
            freeCurrentCursors();
            resetIterationState();
            this.coveringRecord.of(null);
            SymbolTable indexSymbolTable = tableReader.getSymbolMapReader(indexColumnIndex);
            this.coveringRecord.setSymbolTable(indexSymbolTable);
            if (symbolIncludeCols != null) {
                for (int col : symbolIncludeCols) {
                    symTablesCache[col] = tableReader.getSymbolMapReader(columnIndexes.getQuick(col));
                }
                coveringRecord.setIncludeSymbolTables(symTablesCache);
            }
            if (block != null) {
                block.record.setSymbolTable(indexSymbolTable);
                block.record.setIncludeSymbolTables(symbolIncludeCols != null ? symTablesCache : null);
            }
        }

        abstract void resetIterationState();

        boolean tryOpenKey(PartitionFrame frame, int rawSymbolKey) {
            final int partitionIndex = frame.getPartitionIndex();
            final long rowLo = frame.getRowLo();
            final long rowHi = frame.getRowHi();
            IndexReader indexReader = tableReader.getIndexReader(
                    partitionIndex,
                    indexColumnIndex,
                    IndexReader.DIR_FORWARD
            );
            CoveringIndexCursor rowCursor = openTimestampBoundedCursor(
                    indexReader,
                    TableUtils.toIndexKey(rawSymbolKey),
                    rowLo,
                    rowHi - 1,
                    requiredIncludeIndices,
                    frame.getTimestampLo(),
                    frame.getTimestampHi()
            );
            try {
                // openTimestampBoundedCursor normalizes the native EmptyRowCursor
                // and a Delta no-hit result to null: either means "try the next
                // partition", not a covering-index failure.
                if (rowCursor != null) {
                    freeCurrentCursors();
                    if (rowCursor instanceof SourceRowCursor sourceCursor) {
                        currentSourceCursor = sourceCursor;
                    } else {
                        currentRowCursor = (CoveringRowCursor) rowCursor;
                    }
                    coveringRecord.of(rowCursor);
                    rowCursor = null;
                    coveringRecord.setSymbolKey(rawSymbolKey);
                    return true;
                }
                return false;
            } finally {
                Misc.free(rowCursor);
            }
        }
    }

    private static class CoveringPageFrame implements PageFrame {
        private final long[] auxPageAddresses;
        private final long[] auxPageSizes;
        private final int columnCount;
        private final long[] pageAddresses;
        private final long[] pageSizes;
        // Query-column -> include-index mapping (>= 0 covered include column,
        // -1 indexed symbol key). Used to report per-column DataSource.
        private final int[] queryColToIncludeIdx;
        // The include (sidecar) indices this frame's covered columns decode
        // from. Carried for later tasks (worker-side covered decode); set in
        // finalizeFrame. Same set every frame, so it points at the cursor's
        // requiredIncludeIndices.
        private int[] coveredIncludeIndices;
        // Base partition format of this frame's partition (NATIVE or PARQUET),
        // learned the same way the standard page-frame cursor does it -- from
        // PartitionFrame.getPartitionFormat().
        private byte format = PartitionFormat.NATIVE;
        private long partitionHi;
        private int partitionIndex;
        private long partitionLo;
        // Per-partition posting (index) reader the production code already
        // opened to decode covered values. Carried so the worker-side covered
        // arm (later tasks) can warm/checkout from it; null until set in
        // finalizeFrame.
        private IndexReader postingReader;
        // The resolved WHERE symbol key these rows belong to, and the base
        // partition row range. Carried for later tasks; set in finalizeFrame.
        private int rawSymbolKey = SymbolTable.VALUE_NOT_FOUND;
        private long rowHi;
        private long rowLo;

        CoveringPageFrame(int columnCount, int[] queryColToIncludeIdx) {
            this.columnCount = columnCount;
            this.queryColToIncludeIdx = queryColToIncludeIdx;
            this.pageAddresses = new long[columnCount];
            this.pageSizes = new long[columnCount];
            this.auxPageAddresses = new long[columnCount];
            this.auxPageSizes = new long[columnCount];
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return auxPageAddresses[columnIndex];
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return auxPageSizes[columnIndex];
        }

        @Override
        public int getColumnCount() {
            return columnCount;
        }

        @Override
        public byte getColumnSource(int columnIndex) {
            // Every column of a covering frame is served by the covered-decode arm:
            // INCLUDE-mapped columns (>= 0) decode from the posting-index sidecar, and the
            // symbol key (-1) is synthesized (broadcast) from the resolved key. Both are
            // COVERED. A genuinely non-covered column never appears in a covering frame
            // directly — it can only be introduced above by a null-pad / projection wrapper,
            // which reports DIRECT for it. The covered-decode consumer relies on exactly this
            // to tell the symbol key (COVERED, includeIdx < 0) apart from such a synthetic
            // column (not covered) — see PageFrameMemoryPool#publishAddresses.
            return DataSource.COVERED;
        }

        @Override
        public int getCoveredIncludeIndex(int columnIndex) {
            // INCLUDE-mapped columns (>= 0) decode from this sidecar index; the
            // symbol key (-1) and any non-covered column have no include index.
            return queryColToIncludeIdx[columnIndex];
        }

        @Override
        public int[] getCoveredIncludeIndices() {
            return coveredIncludeIndices;
        }

        @Override
        public int getCoveredKey() {
            return rawSymbolKey;
        }

        @Override
        public long getCoveredRowHi() {
            return rowHi;
        }

        @Override
        public long getCoveredRowLo() {
            return rowLo;
        }

        @Override
        public byte getFormat() {
            // A covered frame's data is sidecar-decoded native output: covered
            // INCLUDE columns are materialized into native buffers (eagerly at
            // production, and on the worker via PageFrameMemoryPool's covered
            // arm) and the symbol key is synthesized as a native int column.
            // There is no base/parquet column read for a covered frame, so its
            // page-frame format is PERMANENTLY NATIVE regardless of the base
            // partition's on-disk format. PageFrameMemoryPool.navigateTo /
            // PageFrameAddressCache.add consume getFormat() to choose
            // native-vs-parquet handling; reporting PARQUET while the buffers
            // are native would break covered-over-parquet queries. `format`
            // still records the genuine base format for diagnostics, but a
            // PARQUET base is clamped to NATIVE here. (Task 12, which would have
            // flipped this to PARQUET, was dropped.)
            return format == PartitionFormat.PARQUET ? PartitionFormat.NATIVE : format;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            // The covered frame carries a single per-partition posting reader
            // (forward); column/direction are advisory here -- the worker-side
            // covered arm checks out per-key cursors from this reader.
            return postingReader;
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return pageAddresses[columnIndex];
        }

        @Override
        public long getPageSize(int columnIndex) {
            return pageSizes[columnIndex];
        }

        @Override
        public int getParquetRowGroup() {
            return 0;
        }

        @Override
        public int getParquetRowGroupHi() {
            return 0;
        }

        @Override
        public int getParquetRowGroupLo() {
            return 0;
        }

        @Override
        public long getPartitionHi() {
            return partitionHi;
        }

        @Override
        public int getPartitionIndex() {
            return partitionIndex;
        }

        @Override
        public long getPartitionLo() {
            return partitionLo;
        }
    }

    private static abstract class CoveringPageFrameCursor implements TablePageFrameCursor {
        // Frames past the bound widenFramesUnderLimit() computes: the backward lean scan's first
        // chunks, which double from SingleKeyCoveringPageFrameCursor.DESC_LEAN_FIRST_CHUNK_ROWS up
        // to the row cap, are at most log2(MAX_FRAME_ROWS / 1024) = 14 smaller frames.
        private static final int FRAME_BUDGET_SLACK = 64;
        private static final int INITIAL_CAPACITY = 4096;
        // The most rows a frame may hold: the batched GROUP BY packs frame-relative row indexes
        // into 24 bits, see NativeFrameBoundaries.calculatePageFrameRowLimit().
        private static final int MAX_FRAME_ROWS = Map.BATCH_ROW_INDEX_MASK + 1;
        private static final int[] NO_KEYS = new int[0];
        // Identity sentinel returned by fillFrameForKeyCheap to mean "this layout is
        // MIXED / not metadata-resolvable -- fall back to the traverse", as distinct
        // from a genuine null ("(key, partition) exhausted"). Never escapes
        // fillFrameForKey; never finalized / iterated.
        private static final PageFrame SENTINEL_FALLBACK = new CoveringPageFrame(0, new int[0]);
        // Test-only count of rows EAGERLY materialized at production via
        // writeCoveredRow. Single-key frame production is metadata-only (decode
        // happens on the workers), so this must stay 0 for a single-key-only
        // query; the multi-key merge still materializes eagerly, so it is > 0
        // there. See setMaxRowsPerFrameForTesting for the override convention.
        @TestOnly
        static volatile long coveredRowsWrittenForTesting;
        // Test-only count of resumeKeyDrain() calls, i.e. the number of times a
        // (key, partition) drain was picked up mid-way because the previous frame
        // hit the row cap. It is the ONLY observable that distinguishes "this key
        // fit in one frame" from "this key spanned many frames": nothing in the
        // query plan, the result rows or the per-key frame stream says how many
        // frames a key produced. Tests that shrink maxRowsPerFrame to reach the
        // resume branch assert on it so they cannot pass vacuously. Reset with
        // resetKeyDrainResumesForTesting().
        @TestOnly
        static volatile long keyDrainResumesForTesting;
        private static int maxRowsPerFrameOverride = -1;
        // The row cap of this execution's next frame: the configured one, or more once
        // widenFramesUnderLimit() raised it.
        protected int maxRowsPerFrame;
        // The row cap this execution opened with, which toTop() restores.
        private int configuredMaxRowsPerFrame;
        // Frames this execution emitted since the last open or toTop(), see finalizeFrame().
        private int framesEmitted;
        // Tracks all native allocations as (addr, size) pairs for bulk cleanup.
        // Each fillFrameForKey() call allocates fresh buffers so that
        // PageFrameAddressCache can hold addresses from multiple frames
        // simultaneously (vectorized GROUP BY collects all frames before processing).
        // Frames append their buffers in order, so a streaming caller that is done
        // with the older frames frees a prefix: see releaseConsumedFrames() and
        // releaseOpenPartitions().
        protected final LongList allocatedBuffers = new LongList();
        protected final IntList columnIndexes;
        protected final ColumnMapping columnMapping = new ColumnMapping();
        protected final int[] columnSizeBytes;
        protected final int[] columnTypeTags;
        protected final int[] columnTypes;
        protected final CoveringPageFrame frame;
        // Reusable per-frame arrays (avoid per-frame heap allocation)
        protected final long[] frameAddrs;
        protected final long[] frameVarDataAddrs;
        protected final int[] frameVarDataCap;
        protected final int[] frameVarDataPos;
        // Reusable adapter so the shared CoveredColumnDecoder.writeCoveredRow can write this
        // cursor's var-size (VARCHAR/STRING/BINARY/ARRAY) covered columns into the per-column
        // frameVarData* buffers. Allocated once per cursor (no per-row allocation); ensureCapacity
        // relocates a column's buffer on grow, so it always returns the current base address.
        private final CoveredColumnDecoder.VarDataSink frameVarDataSink = new CoveredColumnDecoder.VarDataSink() {
            @Override
            public void advance(int q, int written) {
                frameVarDataPos[q] += written;
            }

            @Override
            public long ensureCapacity(int q, int needed) {
                ensureVarDataCapacity(frameVarDataAddrs, frameVarDataPos, frameVarDataCap, q, needed);
                return frameVarDataAddrs[q];
            }

            @Override
            public long position(int q) {
                return frameVarDataPos[q];
            }
        };
        protected final int indexColumnIndex;
        protected final int queryColCount;
        protected final int[] queryColToIncludeIdx;
        protected final int[] requiredIncludeIndices;
        // Index in allocatedBuffers of the first buffer of the frame next() returned
        // last, -1 while no frame handed out since the last release holds buffers.
        private int currentFrameBuffersLo = -1;
        private MemoryTracker memoryTracker;
        // When true, emit frames in descending timestamp order (DESC partition
        // iteration, high row-range sub-frames first) to serve a negative LIMIT.
        protected boolean descending;
        // Base format of the partition the current frame is being produced for,
        // captured from PartitionFrame.getPartitionFormat() when the partition
        // frame is taken; copied onto the frame in finalizeFrame.
        protected byte framePartitionFormat = PartitionFormat.NATIVE;
        // Per-partition posting reader the current frame is being produced from,
        // captured when the covering cursor's index reader is opened; copied
        // onto the frame in finalizeFrame.
        protected IndexReader framePostingReader;
        // minValue the current covering row cursor was opened with. The cursor's
        // next() returns row ids RELATIVE to this (PostingIndexFwdReader.Cursor#next
        // returns next - minValue), so the absolute base row id of a posting is
        // next() + this. Set when a cursor is opened and preserved across parked
        // resume (which keeps the same cursor and minValue). Used to record each
        // frame's ABSOLUTE covered row range, which the worker-side covered arm
        // hands to getDetachedCursor to reproduce the frame.
        protected long framePostingCursorMinValue;
        protected PartitionFrameCursor frameCursor;
        protected boolean isExhausted;
        // Resume state for chunked fillFrameForKey. When a key+partition
        // has more rows than maxRowsPerFrame, the open covering cursor is
        // kept here and the next fillFrameForKey call continues from
        // where the previous returned. pendingCursor == null means
        // no fill (via the MIXED/fallback traverse) is in progress.
        protected CoveringIndexCursor pendingCursor;
        protected int pendingPartitionIndex = -1;
        protected long pendingTimestampHi;
        protected long pendingTimestampLo;
        // Fresh-cursor prep slots. openOrContinueCoveringCursor opens a cursor here
        // (for reader prep: valueMem extend + sidecar open) WITHOUT parking it; the
        // cheap path frees it (freePrepCursor) after taking its size()/metadata, and
        // the traverse path promotes it to the parked cursor (parkPrepCursor) only if
        // it breaks at the row cap. Exactly one of {prepCursor, pendingCursor}
        // is non-null for a given (key, partition) at a time.
        protected CoveringIndexCursor prepCursor;
        // Cheap-path (O(genCount)) resume state, replacing the parked cursor for
        // the common non-MIXED forward single-key fill. When a (key, partition)
        // has more matches than maxRowsPerFrame the metadata is emitted in
        // chunks: chunkBase counts the postings already emitted, and the
        // partition's selectKthMatch arguments (minValue == rowLo, the inclusive
        // clamp, and the cached total) are held so each resume slices the next
        // chunk without re-opening or re-counting. cheapChunkActive == true means
        // a cheap fill is mid-partition; it is mutually exclusive with
        // pendingCursor (the fallback parks instead). Keyed by the SAME
        // pendingSymbolKey / pendingPartitionIndex guard as the parked cursor.
        protected boolean cheapChunkActive;
        // long (not int): a single (key, partition) match set — most reachably the implicit-null
        // prefix of a sym IS NULL covered query — can exceed Integer.MAX_VALUE rows, so the
        // across-chunk "postings already emitted" accumulator must not overflow (the traverse
        // fallback has no such accumulator). selectKthMatch's k argument is already long.
        protected long cheapChunkBase;
        protected long cheapClampedMax;
        // UNCLAMPED inclusive caller max for the implicit-null prefix bound (rowHi - 1),
        // held alongside cheapClampedMax so a chunk resume passes selectKthMatch /
        // countMatchesClamped the SAME null bound the first chunk used. Distinct from
        // cheapClampedMax because nulls are clamped by columnTop only, not entryMaxValue.
        protected long cheapNullMax;
        protected long cheapRowLo;
        protected long cheapTotal;
        protected int pendingSymbolKey = -1;
        protected TableReader tableReader;
        // With the frame dispatch switch on, a fresh forward single-key (key, partition) is
        // produced without a covering cursor and without its boundary postings, see
        // fillFrameForKeyLean(); the workers resolve what the frame needs when they decode it.
        protected boolean leanProduction;
        // tests: frames the lean production produced, and those it left to the cursor; counted under
        // assert only, so production does not share the counters' cache line
        @TestOnly
        static volatile long leanFramesForTesting;
        @TestOnly
        static volatile long leanFallbacksForTesting;

        CoveringPageFrameCursor(
                int indexColumnIndex,
                int[] queryColToIncludeIdx,
                int[] requiredIncludeIndices,
                RecordMetadata metadata,
                IntList columnIndexes
        ) {
            this.indexColumnIndex = indexColumnIndex;
            this.queryColToIncludeIdx = queryColToIncludeIdx;
            this.requiredIncludeIndices = requiredIncludeIndices;
            this.queryColCount = queryColToIncludeIdx.length;
            this.columnIndexes = columnIndexes;
            this.frame = new CoveringPageFrame(queryColCount, queryColToIncludeIdx);
            this.columnSizeBytes = new int[queryColCount];
            this.columnTypeTags = new int[queryColCount];
            this.columnTypes = new int[queryColCount];
            this.frameAddrs = new long[queryColCount + 1];
            this.frameVarDataAddrs = new long[queryColCount];
            this.frameVarDataPos = new int[queryColCount];
            this.frameVarDataCap = new int[queryColCount];
            for (int q = 0; q < queryColCount; q++) {
                int colType = metadata.getColumnType(q);
                this.columnTypes[q] = colType;
                this.columnTypeTags[q] = ColumnType.tagOf(colType);
                if (queryColToIncludeIdx[q] >= 0) {
                    this.columnSizeBytes[q] = ColumnType.sizeOf(colType);
                } else if (queryColToIncludeIdx[q] == -1) {
                    this.columnSizeBytes[q] = Integer.BYTES; // symbol key int
                }
            }
        }

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
            // not supported
        }

        @Override
        public void close() {
            closePendingCursor();
            frameCursor = Misc.free(frameCursor);
            freeBuffers();
            memoryTracker = null;
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return columnMapping;
        }

        @Override
        public long getRemainingRowsInInterval() {
            return 0;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            if (tableReader != null) {
                return tableReader.getSymbolMapReader(columnIndexes.getQuick(columnIndex));
            }
            return null;
        }

        @Override
        public TableReader getTableReader() {
            return tableReader;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (tableReader != null) {
                return tableReader.newSymbolTable(columnIndexes.getQuick(columnIndex));
            }
            return null;
        }

        @Override
        public final @Nullable PageFrame next(long skipTarget) {
            if (frameCursor == null || isExhausted) {
                return null;
            }
            return nextImpl();
        }

        // Initialized via the package-private of(PartitionFrameCursor, int, boolean, MemoryTracker) below.
        @Override
        public TablePageFrameCursor of(SqlExecutionContext executionContext, PartitionFrameCursor partitionFrameCursor) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void releaseConsumedFrames() {
            // The caller is done with every frame handed out, the current one included.
            if (ParanoiaState.FRAME_RELEASE_PARANOIA_MODE) {
                poisonFrameBuffers(allocatedBuffers.size());
            }
            freeFrameBuffers(allocatedBuffers.size());
            currentFrameBuffersLo = -1;
        }

        @Override
        public void releaseOpenPartitions() {
            // The caller still reads the current frame; free the frames before it.
            if (currentFrameBuffersLo > 0) {
                if (ParanoiaState.FRAME_RELEASE_PARANOIA_MODE) {
                    poisonFrameBuffers(currentFrameBuffersLo);
                }
                freeFrameBuffers(currentFrameBuffersLo);
                currentFrameBuffersLo = 0;
            }
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public boolean supportsSizeCalculation() {
            return false;
        }

        @Override
        public void toTop() {
            closePendingCursor();
            if (frameCursor != null) {
                frameCursor.toTop();
            }
            isExhausted = false;
            resetIterationState();
            freeBuffers();
            // the scan starts over, so it emits its frames again, from the configured cap
            maxRowsPerFrame = configuredMaxRowsPerFrame;
            framesEmitted = 0;
        }

        protected long allocBuffer(long bytes) {
            long addr = Unsafe.malloc(bytes, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
            try {
                allocatedBuffers.add(addr, bytes);
                return addr;
            } catch (Throwable th) {
                Unsafe.free(addr, bytes, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
                throw th;
            }
        }

        private void ensureVarDataCapacity(long[] varDataAddrs, int[] varDataPos, int[] varDataCap, int q, int needed) {
            // Cumulative var-data position is int-addressed; compute the grow target in long
            // and guard the int cast so a multi-key frame whose accumulated var-data nears 2GB
            // fails loud rather than wrapping the cap negative and under-sizing the buffer. Keep
            // in sync with CoveringBuffers.ensureCapacity (the worker covered path).
            final long required = (long) varDataPos[q] + needed;
            if (required > varDataCap[q]) {
                final long newCapLong = Math.max((long) varDataCap[q] * 2, required);
                if (newCapLong > Integer.MAX_VALUE) {
                    throw CairoException.nonCritical()
                            .put("covered var-data column too large [bytes=").put(newCapLong).put(']');
                }
                final int newCap = (int) newCapLong;
                long newAddr = growBuffer(varDataAddrs[q], varDataCap[q], newCap, varDataPos[q]);
                varDataAddrs[q] = newAddr;
                varDataCap[q] = newCap;
            }
        }

        private void freeBuffers() {
            freeFrameBuffers(allocatedBuffers.size());
            currentFrameBuffersLo = -1;
        }

        /**
         * Frees the buffers in allocatedBuffers[0, hi) and moves the entries from hi on to
         * the front.
         */
        private void freeFrameBuffers(int hi) {
            for (int i = 0; i < hi; i += 2) {
                final long addr = allocatedBuffers.getQuick(i);
                // allocBuffer() and growBuffer() track only what malloc returned for a
                // non-zero size, so no entry is 0.
                assert addr != 0;
                Unsafe.free(addr, allocatedBuffers.getQuick(i + 1), MemoryTag.NATIVE_INDEX_READER, memoryTracker);
            }
            allocatedBuffers.removeIndexBlock(0, hi);
        }

        /**
         * Overwrites the buffers in allocatedBuffers[0, hi) before a release frees them.
         * Freed memory tends to keep its old bytes, so a caller that read a frame after
         * releasing it would still see the right values; under
         * {@link ParanoiaState#FRAME_RELEASE_PARANOIA_MODE}, which is on only inside JUnit, it
         * sees garbage instead, and the tests catch it.
         */
        private void poisonFrameBuffers(int hi) {
            for (int i = 0; i < hi; i += 2) {
                Unsafe.setMemory(allocatedBuffers.getQuick(i), allocatedBuffers.getQuick(i + 1), (byte) 0x5A);
            }
        }

        /**
         * Replace an already-tracked buffer with a larger one, freeing the
         * old buffer immediately. The previous pattern allocated each
         * growth step via {@link #allocBuffer} and only freed all of them
         * at cursor close, so for an N-step exponential growth the
         * allocator held the SUM of all prior sizes (= 2 * current size)
         * in addition to the new buffer. For large result sets that
         * doubled the per-cursor anonymous-heap footprint and tripped
         * RSS_MEM_LIMIT well before the working set actually exceeded it.
         * <p>
         * This swap-in-place pattern keeps the cursor's anonymous heap
         * bounded to (current size + new size) during the copy, then
         * just (new size) once the old buffer is released.
         */
        private long growBuffer(long oldAddr, long oldSize, long newSize, long usedBytes) {
            long newAddr = Unsafe.malloc(newSize, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
            try {
                if (usedBytes > 0) {
                    Unsafe.copyMemory(oldAddr, newAddr, usedBytes);
                }
            } catch (Throwable th) {
                Unsafe.free(newAddr, newSize, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
                throw th;
            }
            int n = allocatedBuffers.size();
            for (int i = 0; i < n; i += 2) {
                if (allocatedBuffers.getQuick(i) == oldAddr) {
                    allocatedBuffers.setQuick(i, newAddr);
                    allocatedBuffers.setQuick(i + 1, newSize);
                    Unsafe.free(oldAddr, oldSize, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
                    return newAddr;
                }
            }
            // Untracked old address. Should not happen for buffers
            // allocated via allocBuffer; defensive path keeps the new
            // buffer reachable so freeBuffers cleans it up at close.
            try {
                allocatedBuffers.add(newAddr, newSize);
            } catch (Throwable th) {
                Unsafe.free(newAddr, newSize, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
                throw th;
            }
            Unsafe.free(oldAddr, oldSize, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
            return newAddr;
        }

        /**
         * Grow all column and symbol buffers. addrs[0..queryColCount-1] are column
         * buffers; addrs[queryColCount] is the symbol buffer. Returns new capacity.
         * <p>
         * Uses {@link #growBuffer} for in-place tracking swap so prior-generation
         * buffers are freed immediately rather than pinned in anonymous heap until
         * cursor close -- the same leak-on-grow that {@link #ensureVarDataCapacity}
         * fixes.
         */
        protected int growFrameBuffers(long[] addrs, int count, int capacity) {
            int newCapacity = capacity * 2;
            for (int q = 0; q < queryColCount; q++) {
                if (queryColToIncludeIdx[q] >= 0) {
                    if (columnTypeTags[q] == ColumnType.VARCHAR) {
                        long oldBytes = (long) capacity * VarcharTypeDriver.VARCHAR_AUX_WIDTH_BYTES;
                        long newBytes = (long) newCapacity * VarcharTypeDriver.VARCHAR_AUX_WIDTH_BYTES;
                        long copyBytes = (long) count * VarcharTypeDriver.VARCHAR_AUX_WIDTH_BYTES;
                        addrs[q] = growBuffer(addrs[q], oldBytes, newBytes, copyBytes);
                    } else if (columnTypeTags[q] == ColumnType.STRING || columnTypeTags[q] == ColumnType.BINARY) {
                        long oldBytes = (long) (capacity + 1) * Long.BYTES;
                        long newBytes = (long) (newCapacity + 1) * Long.BYTES;
                        long copyBytes = (long) count * Long.BYTES;
                        addrs[q] = growBuffer(addrs[q], oldBytes, newBytes, copyBytes);
                    } else if (columnTypeTags[q] == ColumnType.ARRAY) {
                        long oldBytes = (long) capacity * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                        long newBytes = (long) newCapacity * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                        long copyBytes = (long) count * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                        addrs[q] = growBuffer(addrs[q], oldBytes, newBytes, copyBytes);
                    } else {
                        long oldBytes = (long) capacity * columnSizeBytes[q];
                        long newBytes = (long) newCapacity * columnSizeBytes[q];
                        long copyBytes = (long) count * columnSizeBytes[q];
                        addrs[q] = growBuffer(addrs[q], oldBytes, newBytes, copyBytes);
                    }
                }
            }
            long symOldBytes = (long) capacity * Integer.BYTES;
            long symNewBytes = (long) newCapacity * Integer.BYTES;
            long symCopyBytes = (long) count * Integer.BYTES;
            addrs[queryColCount] = growBuffer(addrs[queryColCount], symOldBytes, symNewBytes, symCopyBytes);
            return newCapacity;
        }

        protected void writeCoveredRow(long[] addrs, int count, CoveringRow crc) {
            // Test-only: one row materialized eagerly at production. Single-key
            // production no longer calls this (metadata-only), so a non-zero
            // value means the multi-key eager merge ran. See
            // getCoveredRowsWrittenForTesting. Unconditional (not folded into an
            // assert) so the count stays correct with -ea off; the field is
            // volatile and this is already the eager multi-key path.
            coveredRowsWrittenForTesting++;
            // Single source of truth for the covered-row byte layout, shared with the worker
            // decode (PageFrameMemoryPool). frameVarDataSink fronts this cursor's per-column
            // var-data buffers; fixed-width columns are written inline by the decoder.
            CoveredColumnDecoder.writeCoveredRow(
                    addrs, frameVarDataSink, count, crc, queryColCount, queryColToIncludeIdx, columnTypeTags, columnTypes);
        }

        /**
         * Allocate the per-frame column and symbol buffers at
         * {@link #INITIAL_CAPACITY} and reset var-data positions. Returns the
         * starting row capacity; {@link #growFrameBuffers} grows it as rows are
         * written. Buffers stay reachable via {@code allocatedBuffers} until
         * {@link #close()}, {@link #toTop()} or a streaming caller's
         * {@link #releaseConsumedFrames()} / {@link #releaseOpenPartitions()} frees them;
         * the async consumers collect every frame before reading one, so they never release.
         */
        protected int allocFrameBuffers() {
            currentFrameBuffersLo = allocatedBuffers.size();
            int capacity = INITIAL_CAPACITY;
            Arrays.fill(frameVarDataAddrs, 0);
            Arrays.fill(frameVarDataPos, 0);
            Arrays.fill(frameVarDataCap, 0);
            for (int q = 0; q < queryColCount; q++) {
                if (queryColToIncludeIdx[q] >= 0) {
                    if (columnTypeTags[q] == ColumnType.VARCHAR) {
                        frameAddrs[q] = allocBuffer((long) capacity * VarcharTypeDriver.VARCHAR_AUX_WIDTH_BYTES);
                        int initDataCap = capacity * 32;
                        frameVarDataAddrs[q] = allocBuffer(initDataCap);
                        frameVarDataCap[q] = initDataCap;
                    } else if (columnTypeTags[q] == ColumnType.STRING || columnTypeTags[q] == ColumnType.BINARY) {
                        // STRING/BINARY aux: 8 bytes per row (offset), plus sentinel at end
                        frameAddrs[q] = allocBuffer((long) (capacity + 1) * Long.BYTES);
                        int initDataCap = capacity * 32;
                        frameVarDataAddrs[q] = allocBuffer(initDataCap);
                        frameVarDataCap[q] = initDataCap;
                    } else if (columnTypeTags[q] == ColumnType.ARRAY) {
                        // ARRAY aux: 16 bytes per row [offset][size]
                        frameAddrs[q] = allocBuffer((long) capacity * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES);
                        int initDataCap = capacity * 32;
                        frameVarDataAddrs[q] = allocBuffer(initDataCap);
                        frameVarDataCap[q] = initDataCap;
                    } else {
                        frameAddrs[q] = allocBuffer((long) capacity * columnSizeBytes[q]);
                    }
                }
            }
            frameAddrs[queryColCount] = allocBuffer((long) capacity * Integer.BYTES);
            return capacity;
        }

        /**
         * True while a (key, partition) is mid-drain. This is ONE logical state with
         * TWO representations -- the cheap O(genCount) path records a chunk to resume
         * ({@link #cheapChunkActive}), the MIXED/fallback traverse parks a cursor
         * ({@link #pendingCursor}) -- and every caller must test both. The test
         * lives here so no call site can test half of it.
         * <p>
         * <b>This is also the only valid "is this key finished in this partition?"
         * test after a fill.</b> A null return means finished, but a NON-null return
         * can equally mean finished: {@link #fillFrameForKeyCheap} clears the resume
         * state when the frame it is returning was the key's last chunk. A caller
         * that advances its key only on null therefore re-opens any key that fits in
         * a single frame, and emits it forever. {@link SingleKeyCoveringPageFrameCursor}
         * is immune only because its progress counter is the partition iterator
         * rather than a key index.
         */
        protected final boolean isKeyMidDrain() {
            return cheapChunkActive || pendingCursor != null;
        }

        /**
         * Continue the parked (key, partition) drain. Callers must check
         * {@link #isKeyMidDrain()} first; the parked state names its own key and
         * partition, so a caller's current key is deliberately NOT consulted.
         * <p>
         * Two resume shapes: for the parked-cursor shape the row range is unused (the
         * cursor owns it); for the cheap shape the cursor opened here is reader prep
         * only and the stored rowLo/clamp drive selectKthMatch -- so pass cheapRowLo,
         * making the prep cursor's minValue match and a defensive re-open use the
         * correct range.
         */
        protected final @Nullable PageFrame resumeKeyDrain() {
            assert isKeyMidDrain();
            // Test-only: one mid-drain resume. Unconditional (not folded into an
            // assert) so the count stays correct with -ea off. See
            // getKeyDrainResumesForTesting -- a test that shrinks the frame cap to
            // reach this branch has no other way to prove it got here.
            keyDrainResumesForTesting++;
            final long resumeRowLo = cheapChunkActive ? cheapRowLo : 0L;
            return fillFrameForKey(
                    pendingSymbolKey, pendingPartitionIndex,
                    resumeRowLo, resumeRowLo, pendingTimestampLo, pendingTimestampHi, maxRowsPerFrame, true);
        }

        /**
         * Produce up to {@code rowCap} rows for {@code rawSymbolKey} in the given
         * partition's row range. If the key has more rows than the cap, the open
         * {@link CoveringIndexCursor} is parked in {@link #pendingCursor}; the caller is
         * expected to call {@code fillFrameForKey} again with the SAME
         * key/partition until it returns {@code null} (or {@link #pendingCursor}
         * clears) before advancing to the next partition.
         * {@link SingleKeyCoveringPageFrameCursor#nextImpl} /
         * {@link MultiKeyCoveringPageFrameCursor#nextImpl} drive that loop.
         * <p>
         * Native single-key frame production is metadata-only: it traverses the
         * covering cursor to count the chunk, record its absolute posting span,
         * and, critically, warm the per-key genLookup cache on natural
         * exhaustion. That lets detached cursors run read-only after the reader
         * is frozen. Covered values are decoded later by
         * {@link PageFrameMemoryPool#patchCoveredFrameMemory}; the frame initially
         * carries placeholder addresses. A composite reader cannot reproduce its
         * merge from one posting span, so it materializes the same rows during
         * this traversal. The multi-key merge is likewise materialized eagerly.
         */
        protected @Nullable PageFrame fillFrameForKey(
                int rawSymbolKey,
                int partitionIndex,
                long rowLo,
                long rowHi,
                long timestampLo,
                long timestampHi,
                int rowCap,
                boolean cheapEligible
        ) {
            if (leanProduction && cheapEligible && pendingCursor == null) {
                final PageFrame lean = fillFrameForKeyLean(rawSymbolKey, partitionIndex, rowLo, rowHi, rowCap);
                if (lean != SENTINEL_FALLBACK) {
                    return lean;
                }
                // MIXED, or a reader the lean path does not read: the covering cursor's way below;
                // counted for tests only, under assert, off the production path
                assert leanFallbacksForTesting++ >= 0;
            }
            // Open (or continue) the covering cursor. KEEPING this is load-bearing
            // even on the cheap path: getCursor -> reloadConditionally pre-extends
            // valueMem and openRequiredSidecars opens the sidecars, BOTH of which the
            // async workers' detached cursors depend on once the reader is frozen.
            // It also pins framePostingReader / framePostingCursorMinValue.
            final CoveringIndexCursor coveringCursor = openOrContinueCoveringCursor(
                    rawSymbolKey,
                    partitionIndex,
                    rowLo,
                    rowHi,
                    timestampLo,
                    timestampHi
            );
            if (coveringCursor == null) {
                return null;
            }
            final boolean isMaterializationRequired = framePostingReader.isCoveringFrameMaterializationRequired();
            // prepCursor != null => this is a FRESH cursor (not a resumed parked
            // traverse). The cheap O(genCount) path only engages on a fresh forward
            // single-key cursor; once a (key, partition) has fallen back to the
            // parked traverse it stays there (prepCursor == null on resume).
            if (!isMaterializationRequired && cheapEligible && prepCursor != null) {
                final AbstractPostingIndexReader reader = (AbstractPostingIndexReader) framePostingReader;
                final PageFrame cheap;
                try {
                    cheap = fillFrameForKeyCheap(reader, rawSymbolKey, partitionIndex, rowLo, rowHi, rowCap);
                } catch (Throwable t) {
                    // Free the prep cursor (and any partial state) so a throw out of the
                    // metadata primitives cannot orphan the open cursor.
                    closePendingCursor();
                    throw t;
                }
                if (cheap != SENTINEL_FALLBACK) {
                    // Cheap path owned this frame (a real frame, or null = exhausted).
                    // It used the cursor only for reader prep + countMatchesClamped; free
                    // it. Any cheap chunk-resume state + the (key, partition) guard survive.
                    freePrepCursor();
                    return cheap;
                }
                // MIXED (countMatchesClamped sentinel) or a clipped selectKthMatch
                // sentinel: drop the cheap chunk scalars (the (key, partition) guard the
                // fresh open set is left intact) and fall through to the traverse, which
                // parks the prep cursor under that guard and owns this (key, partition).
                clearCheapChunkState();
            }
            return fillFrameByTraverse(
                    coveringCursor,
                    rawSymbolKey,
                    partitionIndex,
                    rowCap,
                    isMaterializationRequired
            );
        }

        /**
         * The frame dispatch switch's production of a forward single-key (key, partition), on the
         * query's thread: the partition's posting reader is prepared for the workers' detached
         * cursors the way opening a covering cursor prepares it (reload, value memory, sidecars:
         * {@link AbstractPostingIndexReader#warmForKeys}), without opening one, and the key is
         * counted ({@code countMatchesClamped}); a chunk of the count becomes a metadata-only frame.
         * The chunk's boundary postings, which {@link #fillFrameForKeyCheap} resolves here with two
         * {@code selectKthMatch} calls, are not resolved: the frame's covered range runs from the
         * chunk's first posting for a later chunk (one {@code selectKthMatch}), from the
         * partition's first row for the first, and to the partition's end, and the worker that
         * decodes the frame reads the frame's row count of the key's postings from there (see
         * PageFrameMemoryPool.CoveringBuffers), which are the chunk's rows. Returns null when the
         * (key, partition) is exhausted, {@link #SENTINEL_FALLBACK} when the reader is not a
         * posting reader or the layout is MIXED: the caller then opens the covering cursor.
         */
        private @Nullable PageFrame fillFrameForKeyLean(int rawSymbolKey, int partitionIndex, long rowLo, long rowHi, int rowCap) {
            final boolean resume = cheapChunkActive
                    && pendingSymbolKey == rawSymbolKey
                    && pendingPartitionIndex == partitionIndex;
            final AbstractPostingIndexReader reader;
            if (resume) {
                reader = (AbstractPostingIndexReader) framePostingReader;
            } else {
                final IndexReader indexReader = tableReader.getIndexReader(partitionIndex, indexColumnIndex, IndexReader.DIR_FORWARD);
                // a reader whose frames the producer must materialize takes the covering cursor's
                // way, which copies the covered values: a lean frame is metadata-only
                if (!(indexReader instanceof AbstractPostingIndexReader posting) || posting.isCoveringFrameMaterializationRequired()) {
                    return SENTINEL_FALLBACK;
                }
                reader = posting;
                // what the covering cursor's open did for the workers' detached cursors
                reader.warmForKeys(NO_KEYS, requiredIncludeIndices);
                framePostingReader = reader;
                framePostingCursorMinValue = rowLo;
                pendingSymbolKey = rawSymbolKey;
                pendingPartitionIndex = partitionIndex;
            }
            final int key = TableUtils.toIndexKey(rawSymbolKey);
            final long clampedMax;
            final long nullMax;
            final long total;
            final long chunkBase;
            final long partitionRowLo;
            if (resume) {
                clampedMax = cheapClampedMax;
                nullMax = cheapNullMax;
                total = cheapTotal;
                chunkBase = cheapChunkBase;
                partitionRowLo = cheapRowLo;
            } else {
                // the bounds fillFrameForKeyCheap() and the covering cursor use, see there
                final long callerHiInclusive = rowHi - 1;
                final long entryMax = reader.getEntryMaxValue();
                clampedMax = entryMax >= 0 ? Math.min(callerHiInclusive, entryMax) : callerHiInclusive;
                nullMax = callerHiInclusive;
                total = reader.countMatchesClamped(key, rowLo, nullMax, clampedMax);
                if (total == Numbers.LONG_NULL) {
                    clearCheapChunkState();
                    return SENTINEL_FALLBACK;
                }
                chunkBase = 0;
                partitionRowLo = rowLo;
            }
            final int count = (int) Math.min(rowCap, total - chunkBase);
            if (count <= 0) {
                clearCheapChunkState();
                return null;
            }
            final long firstAbs;
            if (chunkBase == 0) {
                // no posting of the key precedes the first chunk's in the partition
                firstAbs = partitionRowLo;
            } else {
                firstAbs = reader.selectKthMatch(key, partitionRowLo, nullMax, clampedMax, chunkBase);
                if (firstAbs == Numbers.LONG_NULL) {
                    clearCheapChunkState();
                    return SENTINEL_FALLBACK;
                }
            }
            if (chunkBase == 0) {
                // as fillFrameForKeyCheap(): the per-key genLookup memo, before the readers freeze
                reader.populateCacheForKey(key);
            }
            final long nextBase = chunkBase + count;
            if (nextBase < total) {
                cheapChunkActive = true;
                cheapChunkBase = nextBase;
                cheapClampedMax = clampedMax;
                cheapNullMax = nullMax;
                cheapRowLo = partitionRowLo;
                cheapTotal = total;
                pendingSymbolKey = rawSymbolKey;
                pendingPartitionIndex = partitionIndex;
                // the range ends at the partition's: the cheap resume reads nullMax as its end
            } else {
                clearCheapChunkState();
            }
            assert leanFramesForTesting++ >= 0;
            // the range: from the chunk's first posting (or the partition's first row) to the
            // partition's end; the decode reads the frame's count of postings from its start
            return finalizeFrame(count, partitionIndex, rawSymbolKey, firstAbs, nullMax + 1, false);
        }

        /**
         * Cheap, O(genCount) replacement for the per-chunk traverse on the FORWARD
         * single-key path. Produces metadata IDENTICAL to {@link #fillFrameByTraverse}
         * -- same count, same absolute first/last posting span, and the same per-key
         * genLookup cache side effect -- using only the posting-reader metadata
         * primitives ({@link AbstractPostingIndexReader#getEntryMaxValue},
         * {@link AbstractPostingIndexReader#countMatchesClamped},
         * {@link AbstractPostingIndexReader#selectKthMatch},
         * {@link AbstractPostingIndexReader#populateCacheForKey}), with NO O(rows) walk.
         * <p>
         * Returns {@link #SENTINEL_FALLBACK} when the layout is genuinely MIXED
         * ({@code countMatchesClamped} sentinel) or a chunk's boundary posting cannot be
         * resolved by metadata alone (a {@code selectKthMatch} sentinel) -- the caller
         * then traverses. Returns {@code null} when the (key, partition) is exhausted, or
         * a finalized metadata-only frame otherwise. {@code reader == framePostingReader}
         * and {@code framePostingCursorMinValue == rowLo} are established by the
         * just-completed {@code openOrContinueCoveringCursor}.
         */
        private @Nullable PageFrame fillFrameForKeyCheap(
                AbstractPostingIndexReader reader,
                int rawSymbolKey, int partitionIndex, long rowLo, long rowHi, int rowCap
        ) {
            final int key = TableUtils.toIndexKey(rawSymbolKey);
            final boolean resume = cheapChunkActive
                    && pendingSymbolKey == rawSymbolKey
                    && pendingPartitionIndex == partitionIndex;
            final long clampedMax;
            final long nullMax;
            final long total;
            final long chunkBase;
            if (resume) {
                clampedMax = cheapClampedMax;
                nullMax = cheapNullMax;
                total = cheapTotal;
                chunkBase = cheapChunkBase;
            } else {
                // The production cursor clamps the INDEX-walked inclusive upper bound to
                // min(callerHi - 1, entryMaxValue); reproduce it exactly so the gen walk
                // sees the identical maxValueClamped. The implicit-null prefix, however,
                // is independent of the index and clamped by columnTop only -- the cursor's
                // NullCursor uses nullCount = min(columnTop, callerHi). So the null bound
                // must be the UNCLAMPED callerHiInclusive, NOT clampedMax; otherwise a
                // partition with entryMaxValue < columnTop and rowHi-1 > entryMaxValue would
                // under-count the null prefix for a sym IS NULL (key 0) covered query.
                final long callerHiInclusive = rowHi - 1;
                final long entryMax = reader.getEntryMaxValue();
                clampedMax = entryMax >= 0 ? Math.min(callerHiInclusive, entryMax) : callerHiInclusive;
                nullMax = callerHiInclusive;
                // EXACT O(genCount) clamped match count == the count the traverse reaches
                // at natural exhaustion, or the sentinel on a genuinely MIXED gen (=> bail
                // to the traverse). Uses the EXACT per-gen coverage check (true first/last
                // posting), so it does NOT false-bail when the encoding's slack max bound
                // straddles the clamp while the true max is within it (the common
                // freshly-resealed partition) -- which coveringCursor.size() would.
                total = reader.countMatchesClamped(key, rowLo, nullMax, clampedMax);
                if (total == Numbers.LONG_NULL) {
                    return SENTINEL_FALLBACK;
                }
                chunkBase = 0;
            }

            final int count = (int) Math.min(rowCap, total - chunkBase);
            if (count <= 0) {
                // This (key, partition) is exhausted. Clear resume state; the caller
                // advances to the next partition.
                clearCheapChunkState();
                return null;
            }

            // Boundary postings of this chunk, ABSOLUTE row ids (selectKthMatch returns
            // absolute, matching the traverse's firstRowId + framePostingCursorMinValue).
            final long firstAbs = reader.selectKthMatch(key, rowLo, nullMax, clampedMax, chunkBase);
            final long lastAbs = reader.selectKthMatch(key, rowLo, nullMax, clampedMax, chunkBase + count - 1);
            if (firstAbs == Numbers.LONG_NULL || lastAbs == Numbers.LONG_NULL) {
                // Defensive: unreachable for chunk 0, because countMatchesClamped already
                // proved full coverage of the [chunkBase=0, count) prefix on this very call
                // (it returned a non-sentinel total >= count) and shares selectKthMatch's
                // EXACT per-gen coverage predicate -- so every k in [0, count) is resolvable.
                // (On a later chunk a concurrent invariant break could in principle surface
                // here; keeping the guard makes such a future break loud rather than wrong.)
                return SENTINEL_FALLBACK;
            }

            if (chunkBase == 0) {
                // FIRST chunk of this (key, partition): warm the per-key genLookup
                // cache exactly as the traverse's natural-exhaustion putCacheEntries
                // would, BEFORE the pipeline freezes the reader and dispatches workers.
                // No-op for single-gen-dense; gated on multi-gen + sparse inside.
                reader.populateCacheForKey(key);
            }

            final long nextBase = chunkBase + count;
            if (nextBase < total) {
                // More chunks remain for this (key, partition): record resume state
                // (keyed by pendingSymbolKey / pendingPartitionIndex, same guard the
                // parked cursor used) instead of parking a cursor.
                cheapChunkActive = true;
                cheapChunkBase = nextBase;
                cheapClampedMax = clampedMax;
                cheapNullMax = nullMax;
                cheapRowLo = rowLo;
                cheapTotal = total;
                pendingSymbolKey = rawSymbolKey;
                pendingPartitionIndex = partitionIndex;
            } else {
                clearCheapChunkState();
            }
            // Metadata-only frame: placeholder page addresses, decoded on the worker.
            return finalizeFrame(count, partitionIndex, rawSymbolKey, firstAbs, lastAbs + 1, false);
        }

        /**
         * The original O(rows) traverse, now the fallback / equivalence oracle for the
         * cheap path and the sole path for descending and for MIXED layouts. Advances
         * {@code coveringCursor} to {@code rowCap} (parking it) or to natural
         * exhaustion (warming the genLookup cache), recording the chunk's count and
         * absolute posting span. Native readers leave value decoding to frame
         * consumers, so their traversal is row-id-only. Composite readers copy the
         * covered values while performing the same traversal.
         */
        private @Nullable PageFrame fillFrameByTraverse(
                CoveringIndexCursor coveringCursor,
                int rawSymbolKey,
                int partitionIndex,
                int rowCap,
                boolean materialize
        ) {
            // Promote a freshly-opened prep cursor to the parked cursor so the
            // chunk-break-at-rowCap / natural-exhaustion lifecycle below (and
            // closePendingCursor at exhaustion) behaves exactly as it did when
            // openOrContinueCoveringCursor parked unconditionally. No-op on a
            // traverse resume (the cursor is already parked).
            parkPrepCursor();
            int capacity = 0;
            int count = 0;
            // Track the base row-id range only for native metadata frames. A
            // partition whose matches exceed maxRowsPerFrame is emitted as several
            // chunks over the same parked cursor, so the partition [rowLo, rowHi)
            // is not the current chunk. The detached cursor must reopen exactly
            // [firstRowId, lastRowId]. Composite materialized frames instead use
            // their own [0, count) coordinate space.
            long firstRowId = -1;
            long lastRowId = -1;
            boolean cursorExhausted = true;
            // Typed locals keep one receiver type at each row call site.
            final SourceRowCursor sourceCursor = coveringCursor instanceof SourceRowCursor c ? c : null;
            final CoveringRowCursor rowCursor = sourceCursor == null ? (CoveringRowCursor) coveringCursor : null;
            try {
                // Traverse-only: advancing the cursor to NATURAL exhaustion is what
                // fires the posting reader's putCacheEntries (warming the per-key
                // genLookup cache); it is NOT replaced by a size()-only count. The
                // chunk break at rowCap parks the cursor and resumes on the next
                // call, which still reaches natural exhaustion eventually.
                while (coveringCursor.hasNext()) {
                    final long rowId = rowCursor != null ? rowCursor.next() : sourceCursor.nextOrdinal();
                    if (materialize) {
                        if (capacity == 0) {
                            capacity = allocFrameBuffers();
                        } else if (count == capacity) {
                            capacity = growFrameBuffers(frameAddrs, count, capacity);
                        }
                        writeCoveredRow(frameAddrs, count, coveringCursor);
                    } else {
                        if (count == 0) {
                            firstRowId = rowId;
                        }
                        lastRowId = rowId;
                    }
                    count++;
                    if (count >= rowCap) {
                        cursorExhausted = false;
                        break;
                    }
                }
            } catch (Throwable t) {
                // Drop the parked cursor on error so the caller's outer
                // close() path doesn't double-free or operate on a
                // half-consumed cursor.
                closePendingCursor();
                throw t;
            }
            if (count == 0) {
                if (cursorExhausted) {
                    closePendingCursor();
                }
                return null;
            }
            if (materialize) {
                if (cursorExhausted) {
                    closePendingCursor();
                }
                CoveredColumnDecoder.fillSymbolKey(frameAddrs[queryColCount], rawSymbolKey, count);
                return finalizeFrame(count, partitionIndex, rawSymbolKey, 0, count, true);
            }
            // firstRowId / lastRowId are relative to the cursor's minValue. Shift
            // them to absolute base row ids so the detached cursor reproduces this
            // exact posting span [firstAbs, lastAbs + 1).
            final long firstAbs = firstRowId + framePostingCursorMinValue;
            final long lastAbs = lastRowId + framePostingCursorMinValue;
            final PageFrame result = finalizeFrame(
                    count,
                    partitionIndex,
                    rawSymbolKey,
                    firstAbs,
                    lastAbs + 1,
                    false
            );
            if (cursorExhausted) {
                closePendingCursor();
            }
            return result;
        }

        /**
         * Zero the cheap-path chunk scalars. The shared (key, partition) guard is
         * NOT touched: it is meaningful only while {@link #cheapChunkActive} or a
         * parked / prep cursor is live, and is overwritten by the next
         * {@code openOrContinueCoveringCursor}; only {@link #closePendingCursor} (the
         * lifecycle reset) clears it. Both the cheap-exhausted / last-chunk
         * transitions and the SENTINEL->traverse handoff use this, so a subsequent
         * {@code parkPrepCursor()} keeps the guard the fresh open established.
         */
        protected final void clearCheapChunkState() {
            cheapChunkActive = false;
            cheapChunkBase = 0;
            cheapClampedMax = 0;
            cheapNullMax = 0;
            cheapRowLo = 0;
            cheapTotal = 0;
        }

        /**
         * Point the reusable {@link #frame} at {@code count} rows in
         * {@code partitionIndex} and record the covered-decode metadata (key, base
         * row range, posting reader, include indices) the worker arm consumes.
         * <p>
         * When {@code materialized} is true (the multi-key merge or composite fallback), the frame's
         * covered + symbol page addresses point at the eagerly filled buffers
         * (the symbol buffer {@code frameAddrs[queryColCount]} must already be
         * populated per row by the merge). When false (single-key, metadata-only
         * production), no buffers were allocated, so every covered + symbol page
         * address/size is emitted as a PLACEHOLDER (0): the worker-side covered
         * arm ({@link PageFrameMemoryPool#patchCoveredFrameMemory}) decodes the
         * values and overrides these addresses. The non-address metadata below is
         * set identically in both cases.
         * <p>
         * Every frame of every mode passes here, so this is where the frame count is held below
         * {@link #MAX_PAGE_FRAMES}: the scan's frames widen once it has emitted
         * {@link #FRAME_BUDGET_CHECK_FRAMES} of them, see {@link #widenFramesUnderLimit()}, and a
         * frame at the limit fails the query, which a wrong row id would otherwise answer.
         */
        protected PageFrame finalizeFrame(
                int count,
                int partitionIndex,
                int rawSymbolKey,
                long rowLo,
                long rowHi,
                boolean materialized
        ) {
            if (++framesEmitted >= MAX_PAGE_FRAMES) {
                throw frameLimitExceeded();
            }
            if (framesEmitted == FRAME_BUDGET_CHECK_FRAMES) {
                widenFramesUnderLimit();
            }
            long symAddr = frameAddrs[queryColCount];
            for (int q = 0; q < queryColCount; q++) {
                int includeIdx = queryColToIncludeIdx[q];
                if (!materialized) {
                    // Metadata-only single-key frame: placeholder addresses for
                    // covered columns AND the symbol key. Decoded on the worker.
                    frame.pageAddresses[q] = 0;
                    frame.pageSizes[q] = 0;
                    frame.auxPageAddresses[q] = 0;
                    frame.auxPageSizes[q] = 0;
                } else if (includeIdx >= 0 && columnTypeTags[q] == ColumnType.VARCHAR) {
                    frame.auxPageAddresses[q] = frameAddrs[q];
                    frame.auxPageSizes[q] = (long) count * VarcharTypeDriver.VARCHAR_AUX_WIDTH_BYTES;
                    frame.pageAddresses[q] = frameVarDataAddrs[q];
                    frame.pageSizes[q] = frameVarDataPos[q];
                } else if (includeIdx >= 0 && (columnTypeTags[q] == ColumnType.STRING || columnTypeTags[q] == ColumnType.BINARY)) {
                    // Write sentinel offset at [count] position
                    Unsafe.putLong(frameAddrs[q] + (long) count * Long.BYTES, frameVarDataPos[q]);
                    frame.auxPageAddresses[q] = frameAddrs[q];
                    frame.auxPageSizes[q] = (long) (count + 1) * Long.BYTES;
                    frame.pageAddresses[q] = frameVarDataAddrs[q];
                    frame.pageSizes[q] = frameVarDataPos[q];
                } else if (includeIdx >= 0 && columnTypeTags[q] == ColumnType.ARRAY) {
                    frame.auxPageAddresses[q] = frameAddrs[q];
                    frame.auxPageSizes[q] = (long) count * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                    frame.pageAddresses[q] = frameVarDataAddrs[q];
                    frame.pageSizes[q] = frameVarDataPos[q];
                } else if (includeIdx >= 0) {
                    frame.pageAddresses[q] = frameAddrs[q];
                    frame.pageSizes[q] = (long) count * columnSizeBytes[q];
                    frame.auxPageAddresses[q] = 0;
                    frame.auxPageSizes[q] = 0;
                } else if (includeIdx == -1) {
                    frame.pageAddresses[q] = symAddr;
                    frame.pageSizes[q] = (long) count * Integer.BYTES;
                    frame.auxPageAddresses[q] = 0;
                    frame.auxPageSizes[q] = 0;
                }
            }
            frame.partitionLo = 0;
            frame.partitionHi = count;
            frame.partitionIndex = partitionIndex;
            // Decorator surface consumed by later frame tasks: base format, the
            // per-partition posting reader, resolved symbol key and posting range,
            // and covered include indices. framePartitionFormat /
            // framePostingReader were captured when this partition and its reader
            // were opened. Materialized frames clear postingReader because their
            // published addresses are already the complete decode.
            frame.format = framePartitionFormat;
            frame.postingReader = materialized ? null : framePostingReader;
            frame.rawSymbolKey = rawSymbolKey;
            frame.rowLo = materialized ? 0 : rowLo;
            frame.rowHi = materialized ? count : rowHi;
            frame.coveredIncludeIndices = requiredIncludeIndices;
            return frame;
        }

        abstract @Nullable PageFrame nextImpl();

        /**
         * Either return the already-open {@link CoveringIndexCursor} parked across a
         * previous traverse fillFrameForKey call (the MIXED/fallback or descending
         * resume), or open a FRESH one for the given key + partition range. A fresh
         * cursor is NOT parked here: the cheap path uses it only for the reader prep
         * its open performs (valueMem extend + sidecar open) and frees it directly,
         * while the traverse path parks it ({@link #parkPrepCursor}) only if it breaks
         * at the row cap.
         * {@link #pendingPartitionIndex} / {@link #pendingSymbolKey} confirm a parked
         * cursor matches; a mismatch means the caller advanced past it without
         * draining (a bug in nextImpl), so we defensively close + re-open. The
         * returned cursor is the parked one iff {@code pendingCursor != null}
         * after this call and it equals the result -- callers detect "resumed parked"
         * via {@code pendingCursor}.
         */
        private CoveringIndexCursor openOrContinueCoveringCursor(
                int rawSymbolKey,
                int partitionIndex,
                long rowLo,
                long rowHi,
                long timestampLo,
                long timestampHi
        ) {
            if (pendingCursor != null) {
                if (pendingSymbolKey == rawSymbolKey && pendingPartitionIndex == partitionIndex) {
                    // Resume path: same (key, partition) as the parked cursor, so the
                    // framePostingReader captured on this partition's first frame is still
                    // the correct per-partition reader -- no re-assignment needed. (Holds
                    // only while parking never crosses partitions; see the mismatch branch.)
                    return pendingCursor;
                }
                // Defensive: parked cursor doesn't match. Close and re-open.
                closePendingCursor();
            }
            IndexReader indexReader = tableReader.getIndexReader(
                    partitionIndex,
                    indexColumnIndex,
                    IndexReader.DIR_FORWARD
            );
            // Carry the per-partition posting reader onto the frame. Native
            // metadata-only frames use it for detached covered-column decoding;
            // finalizeFrame clears it for composite materialized frames.
            framePostingReader = indexReader;
            // A native cursor's next() yields row ids relative to this minValue;
            // record it so fillFrameForKey can recover absolute base row ids.
            framePostingCursorMinValue = rowLo;
            final int indexKey = TableUtils.toIndexKey(rawSymbolKey);
            final SourceRowCursor sourceCursor = indexReader.getSourceRowCursor(
                    indexKey,
                    requiredIncludeIndices,
                    timestampLo,
                    timestampHi
            );
            final CoveringIndexCursor coveringCursor;
            if (sourceCursor != null) {
                coveringCursor = sourceCursor;
            } else {
                final RowCursor rowCursor = indexReader.getCursor(
                        indexKey,
                        rowLo,
                        rowHi - 1,
                        requiredIncludeIndices
                );
                // EmptyRowCursor means this key has no rows in the partition. It
                // is deliberately not a CoveringRowCursor, so emit no frame.
                if (!(rowCursor instanceof CoveringRowCursor)) {
                    Misc.free(rowCursor);
                    return null;
                }
                coveringCursor = (CoveringRowCursor) rowCursor;
            }
            if (coveringCursor == null) {
                return null;
            }
            // Stash the fresh cursor + its identity in the prep slots, but DO NOT
            // mark it parked (pendingCursor stays null). The cheap path frees it
            // via freePrepCursor(); the traverse path promotes it to a parked cursor
            // via parkPrepCursor() only when it breaks at the row cap.
            prepCursor = coveringCursor;
            pendingSymbolKey = rawSymbolKey;
            pendingPartitionIndex = partitionIndex;
            pendingTimestampHi = timestampHi;
            pendingTimestampLo = timestampLo;
            return coveringCursor;
        }

        /**
         * Promote the fresh prep cursor opened by {@link #openOrContinueCoveringCursor}
         * to the parked traverse cursor (the MIXED/fallback or descending chunk-resume
         * shape). No-op when the cursor is already parked (a traverse resume re-uses it).
         */
        private void parkPrepCursor() {
            if (prepCursor != null) {
                pendingCursor = prepCursor;
                prepCursor = null;
            }
        }

        /**
         * Free the fresh prep cursor opened by {@link #openOrContinueCoveringCursor}
         * once the cheap path has taken its metadata from it. Clears only the prep
         * slots; the (key, partition) guard + any cheap chunk-resume state survive.
         * No-op when the cursor was a resumed parked one (prepCursor == null).
         */
        private void freePrepCursor() {
            if (prepCursor != null) {
                prepCursor = Misc.free(prepCursor);
            }
        }

        /**
         * Close and clear the parked traverse cursor AND any cheap-path chunk
         * resume state, returning iteration to a clean "no fill in progress"
         * baseline. Safe to call when neither is active (no-op). Drives the
         * shared (key, partition) guard reset from a single place, so toTop() /
         * of() / close() / exhaustion all converge here.
         */
        protected final void closePendingCursor() {
            pendingCursor = Misc.free(pendingCursor);
            // A prep cursor can be live if a throw landed between opening it and the
            // cheap-free / traverse-park handoff; free it so it is never orphaned.
            prepCursor = Misc.free(prepCursor);
            // Cheap-path resume state shares the pendingSymbolKey /
            // pendingPartitionIndex guard; clear both unconditionally here.
            cheapChunkActive = false;
            cheapChunkBase = 0;
            cheapClampedMax = 0;
            cheapNullMax = 0;
            cheapRowLo = 0;
            cheapTotal = 0;
            pendingSymbolKey = -1;
            pendingPartitionIndex = -1;
            pendingTimestampHi = 0;
            pendingTimestampLo = 0;
        }

        /**
         * The row cap a frame actually gets: the test override when set, otherwise the engine
         * configuration value the execution context carried in. The per-key frame-count ceiling
         * has to divide by this exact number, not by {@code configMaxRows}, or a test that
         * shrinks the cap would compute a bound the execution then exceeds.
         */
        static int effectiveMaxRowsPerFrame(int configMaxRows) {
            return maxRowsPerFrameOverride >= 0 ? maxRowsPerFrameOverride : configMaxRows;
        }

        // the error of a scan at the frame limit, out of finalizeFrame(), which every frame runs
        private CairoException frameLimitExceeded() {
            return CairoException.nonCritical()
                    .put("covering index scan exceeds the page frames one query can address [table=")
                    .put(tableReader.getTableToken().getTableName())
                    .put(", limit=").put(MAX_PAGE_FRAMES)
                    .put("], query fewer partitions or time intervals at a time");
        }

        /**
         * The frames one partition frame takes besides the row cap's split of its rows, see
         * {@link #widenFramesUnderLimit()}: one for a single key, and one for the merge, which holds
         * every listed key's rows of a partition frame in the same frames.
         */
        long framesPerPartitionFrame() {
            return 1;
        }

        void of(
                PartitionFrameCursor frameCursor,
                int configMaxRows,
                boolean descending,
                MemoryTracker memoryTracker
        ) {
            closePendingCursor();
            resetIterationState();
            // A factory can reuse this cursor for another execution. Release any prior
            // execution's frames against the tracker that paid for them before binding
            // the new execution's tracker.
            freeBuffers();
            this.memoryTracker = memoryTracker;
            this.frameCursor = frameCursor;
            this.tableReader = frameCursor.getTableReader();
            this.maxRowsPerFrame = effectiveMaxRowsPerFrame(configMaxRows);
            this.configuredMaxRowsPerFrame = maxRowsPerFrame;
            this.framesEmitted = 0;
            this.descending = descending;
            this.isExhausted = false;
            columnMapping.clear();
            for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                columnMapping.addColumn(columnIndexes.getQuick(i), columnIndexes.getQuick(i), columnIndexes.getQuick(i));
            }
        }

        abstract void resetIterationState();

        /**
         * Raises the row cap of a scan that has emitted {@link #FRAME_BUDGET_CHECK_FRAMES} frames to
         * the fewest rows per frame that keep all of its frames below {@link #MAX_PAGE_FRAMES}.
         * <p>
         * The rest of the scan emits at most one frame per (key, partition frame) pair it holds
         * rows of, plus one per row cap's worth of those rows: {@code ceil(a / m) <= 1 + floor(a / m)}
         * for {@code a >= 1}, and the floors sum to at most the floor of the sum. Bounding the pairs
         * by the whole scan's, the frame cursor's {@code getFrameCountUpperBound()} times
         * {@link #framesPerPartitionFrame()}, and the rows by the whole scan's, the cursor's size or
         * the table's, over-counts, which is the safe direction; so does the slack, for the
         * backward lean scan's first, smaller chunks. So with {@code m} the fewest rows for which
         * {@code rows / m} is below what the limit leaves past the frames emitted, the pairs and
         * the slack, the scan ends below the limit. The cap only grows, to at most
         * {@link #MAX_FRAME_ROWS}. A scan whose frame cursor has no bound, or whose pairs alone use
         * up the limit, keeps its cap, and {@link #finalizeFrame} fails it at the limit.
         * <p>
         * Once per execution, on the query's thread, before the frames go to the workers: the frames
         * emitted before keep their rows, and the scan's later frames read the raised cap.
         */
        private void widenFramesUnderLimit() {
            final long partitionFrameUpperBound = frameCursor.getFrameCountUpperBound();
            // every cursor this factory opens answers, see admitsPerKeyMode()
            assert partitionFrameUpperBound >= 0 : "frame cursor offers no frame-count upper bound";
            if (partitionFrameUpperBound < 0 || partitionFrameUpperBound >= MAX_PAGE_FRAMES) {
                // no bound, or the partition frames alone may fill the limit
                return;
            }
            // fewer than 2^19 partition frames times at most 2^31 keys: no overflow
            final long pairUpperBound = framesPerPartitionFrame() * partitionFrameUpperBound;
            final long splitBudget = MAX_PAGE_FRAMES - framesEmitted - FRAME_BUDGET_SLACK - pairUpperBound;
            if (splitBudget <= 0) {
                return;
            }
            final long scanRows = frameCursor.size();
            final long rowsUpperBound = scanRows >= 0 ? scanRows : tableReader.size();
            final long rows = Math.min(rowsUpperBound / splitBudget + 1, MAX_FRAME_ROWS);
            if (rows > maxRowsPerFrame) {
                LOG.debug().$("covering scan widens its frames [table=").$(tableReader.getTableToken())
                        .$(", framesEmitted=").$(framesEmitted)
                        .$(", partitionFramesUpper=").$(partitionFrameUpperBound)
                        .$(", rowsUpper=").$(rowsUpperBound)
                        .$(", rows=").$(maxRowsPerFrame)
                        .$(", widenedRows=").$(rows)
                        .I$();
                maxRowsPerFrame = (int) rows;
            }
        }

        void setLeanProduction(boolean leanProduction) {
            this.leanProduction = leanProduction;
        }
    }

    /**
     * Record implementation that reads covered column values from the posting
     * index sidecar files. The {@code queryColToIncludeIdx} mapping is keyed
     * by query column position (0 to queryColCount-1).
     * <p>
     * Mapping values: {@code >= 0} = sidecar include index,
     * {@code -1} = indexed symbol column.
     * <p>
     * Storage is transactional and writers seal sidecars before commit, so
     * readers never observe a covered include column without its sidecar.
     * The accessors therefore call {@link CoveringRow} directly and
     * assume the row cursor and column data are present.
     */
    private static class CoveringRecord implements Record {
        private final Long256Impl long256A = new Long256Impl();
        private final Long256Impl long256B = new Long256Impl();
        private final RecordMetadata metadata;
        private final int[] queryColToIncludeIdx;
        private CoveringRow cursor;
        private SymbolTable[] includeSymbolTables;
        private long rowId;
        private int symbolKey;
        private SymbolTable symbolTable;

        CoveringRecord(int[] queryColToIncludeIdx, RecordMetadata metadata) {
            this.queryColToIncludeIdx = queryColToIncludeIdx;
            this.symbolKey = SymbolTable.VALUE_NOT_FOUND;
            this.metadata = metadata;
        }

        @Override
        public ArrayView getArray(int col, int columnType) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                ArrayView array = cursor.getCoveredArray(includeIdx, columnType);
                if (array != null) {
                    return array;
                }
                // The sidecar reader returns a Java null when the sidecar it would read is not
                // there to be read - a tombstoned or not-yet-opened slot publishes a zero end
                // offset. That is a NULL array's worth of information, so hand out a NULL
                // ArrayView, not nothing: getArray() has callers that dereference it straight
                // away (PGUtils, the record sinks), and they have no null to check.
            }
            return ArrayConstant.NULL;
        }

        @Override
        public BinarySequence getBin(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredBin(includeIdx);
            }
            return null;
        }

        @Override
        public long getBinLen(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredBinLen(includeIdx);
            }
            return -1;
        }

        @Override
        public boolean getBool(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredByte(includeIdx) != 0;
            }
            return false;
        }

        @Override
        public byte getByte(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredByte(includeIdx);
            }
            return 0;
        }

        @Override
        public char getChar(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return (char) cursor.getCoveredShort(includeIdx);
            }
            return 0;
        }

        @Override
        public long getDate(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredLong(includeIdx);
            }
            return Long.MIN_VALUE;
        }

        @Override
        public void getDecimal128(int col, Decimal128 sink) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                long high = cursor.getCoveredLong128Lo(includeIdx);
                long low = cursor.getCoveredLong128Hi(includeIdx);
                int scale = ColumnType.getDecimalScale(metadata.getColumnType(col));
                sink.of(high, low, scale);
            } else {
                sink.of(Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL, 0);
            }
        }

        @Override
        public short getDecimal16(int col) {
            return getShort(col);
        }

        @Override
        public void getDecimal256(int col, Decimal256 sink) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                int scale = ColumnType.getDecimalScale(metadata.getColumnType(col));
                sink.of(
                        cursor.getCoveredLong256_0(includeIdx),
                        cursor.getCoveredLong256_1(includeIdx),
                        cursor.getCoveredLong256_2(includeIdx),
                        cursor.getCoveredLong256_3(includeIdx),
                        scale
                );
            } else {
                sink.of(Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, 0);
            }
        }

        @Override
        public int getDecimal32(int col) {
            return getInt(col);
        }

        @Override
        public long getDecimal64(int col) {
            return getLong(col);
        }

        @Override
        public byte getDecimal8(int col) {
            return getByte(col);
        }

        @Override
        public double getDouble(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredDouble(includeIdx);
            }
            return Double.NaN;
        }

        @Override
        public float getFloat(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredFloat(includeIdx);
            }
            return Float.NaN;
        }

        @Override
        public byte getGeoByte(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredByte(includeIdx);
            }
            return GeoHashes.BYTE_NULL;
        }

        @Override
        public int getGeoInt(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredInt(includeIdx);
            }
            return GeoHashes.INT_NULL;
        }

        @Override
        public long getGeoLong(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredLong(includeIdx);
            }
            return GeoHashes.NULL;
        }

        @Override
        public short getGeoShort(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredShort(includeIdx);
            }
            return GeoHashes.SHORT_NULL;
        }

        @Override
        public int getIPv4(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredInt(includeIdx);
            }
            return Numbers.IPv4_NULL;
        }

        @Override
        public int getInt(int col) {
            int includeIdx = getIncludeIdx(col);
            // queryColToIncludeIdx == -1 marks the indexed sym column. SYMBOL
            // columns return their key int via getInt(); this preserves the
            // contract relied on by testSymbolAPI's keyOf(getSymA)==getInt
            // assertion and by any consumer that reads the symbol key
            // directly.
            if (includeIdx == -1) {
                return symbolKey;
            }
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredInt(includeIdx);
            }
            return Integer.MIN_VALUE;
        }

        @Override
        public long getLong(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredLong(includeIdx);
            }
            return Long.MIN_VALUE;
        }

        @Override
        public long getLong128Hi(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredLong128Hi(includeIdx);
            }
            return Long.MIN_VALUE;
        }

        @Override
        public long getLong128Lo(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredLong128Lo(includeIdx);
            }
            return Long.MIN_VALUE;
        }

        @Override
        public void getLong256(int col, CharSink<?> sink) {
            Long256 val = getLong256A(col);
            Numbers.appendLong256(val.getLong0(), val.getLong1(), val.getLong2(), val.getLong3(), sink);
        }

        @Override
        public Long256 getLong256A(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                long256A.setAll(
                        cursor.getCoveredLong256_0(includeIdx),
                        cursor.getCoveredLong256_1(includeIdx),
                        cursor.getCoveredLong256_2(includeIdx),
                        cursor.getCoveredLong256_3(includeIdx)
                );
            } else {
                long256A.setAll(Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE);
            }
            return long256A;
        }

        @Override
        public Long256 getLong256B(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                long256B.setAll(
                        cursor.getCoveredLong256_0(includeIdx),
                        cursor.getCoveredLong256_1(includeIdx),
                        cursor.getCoveredLong256_2(includeIdx),
                        cursor.getCoveredLong256_3(includeIdx)
                );
            } else {
                long256B.setAll(Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE);
            }
            return long256B;
        }

        @Override
        public long getRowId() {
            return rowId;
        }

        @Override
        public short getShort(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredShort(includeIdx);
            }
            return 0;
        }

        @Override
        public CharSequence getStrA(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredStrA(includeIdx);
            }
            return null;
        }

        @Override
        public CharSequence getStrB(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredStrB(includeIdx);
            }
            return null;
        }

        @Override
        public int getStrLen(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                CharSequence s = cursor.getCoveredStrA(includeIdx);
                return s == null ? TableUtils.NULL_LEN : s.length();
            }
            return TableUtils.NULL_LEN;
        }

        @Override
        public CharSequence getSymA(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx == -1 && symbolTable != null) {
                return symbolTable.valueOf(symbolKey);
            }
            if (includeIdx >= 0 && cursor != null && includeSymbolTables != null) {
                SymbolTable st = includeSymbolTables[col];
                if (st != null) {
                    return st.valueOf(cursor.getCoveredInt(includeIdx));
                }
            }
            return null;
        }

        @Override
        public CharSequence getSymB(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx == -1 && symbolTable != null) {
                return symbolTable.valueBOf(symbolKey);
            }
            if (includeIdx >= 0 && cursor != null && includeSymbolTables != null) {
                SymbolTable st = includeSymbolTables[col];
                if (st != null) {
                    return st.valueBOf(cursor.getCoveredInt(includeIdx));
                }
            }
            return null;
        }

        @Override
        public long getTimestamp(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredLong(includeIdx);
            }
            return Long.MIN_VALUE;
        }

        @Override
        public Utf8Sequence getVarcharA(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredVarcharA(includeIdx);
            }
            return null;
        }

        @Override
        public Utf8Sequence getVarcharB(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                return cursor.getCoveredVarcharB(includeIdx);
            }
            return null;
        }

        @Override
        public int getVarcharSize(int col) {
            int includeIdx = getIncludeIdx(col);
            if (includeIdx >= 0 && cursor != null) {
                Utf8Sequence v = cursor.getCoveredVarcharA(includeIdx);
                return v == null ? TableUtils.NULL_LEN : v.size();
            }
            return TableUtils.NULL_LEN;
        }

        private int getIncludeIdx(int col) {
            if (col < 0 || col >= queryColToIncludeIdx.length) {
                return -2;
            }
            return queryColToIncludeIdx[col];
        }

        void of(CoveringRow cursor) {
            this.cursor = cursor;
        }

        void setIncludeSymbolTables(SymbolTable[] tables) {
            this.includeSymbolTables = tables;
        }

        void setRowId(long rowId) {
            this.rowId = rowId;
        }

        void setSymbolKey(int key) {
            this.symbolKey = key;
        }

        void setSymbolTable(SymbolTable symbolTable) {
            this.symbolTable = symbolTable;
        }
    }

    @TestOnly
    public interface MergeObserver {
        void onHeapOperations(long operationCount, boolean isPageFrame);

        void onLinearComparisons(long comparisonCount, boolean isPageFrame);

        void onMergeStrategy(boolean isHeapMerge, boolean isPageFrame);

        void onPageFrame(long lo, long hi);
    }

    private static class MultiKeyCoveringCursor extends CoveringCursor {
        // Row-id sentinel: the per-key cursor is exhausted, or the key is absent
        // from the current partition. Real row ids are non-negative.
        private static final long NO_ROW = -1;
        IntList multiKeys;
        // latestBy iteration cursor over multiKeys (used only by hasNextLatestBy).
        private int currentKeyIdx;
        // Per-key open cursors for the current partition and their peeked head
        // row ids. The cursors are merged by row id so the record cursor emits
        // rows in global (ascending designated-timestamp) order within each
        // partition -- the same result order HeapRowCursorFactory produces on the
        // non-covering path -- instead of draining one key's posting list before
        // the next.
        // Two merge strategies pick the smallest open head, chosen per partition
        // by key count (effectiveHeapMergeMinKeys()): a linear min-scan over the
        // heads (O(R*N) for R rows and N keys), fine for the small IN-lists this
        // usually serves; or, above the crossover, an O(log N) heap poll (the
        // same IntLongSortedList HeapRowCursorFactory uses) for broad symbol
        // patterns that match thousands of keys. Both merges emit byte-identical
        // rows -- keys share no row id, so the smallest head is unambiguous.
        private int[] indexKeys;
        private CoveringRowCursor[] keyCursors;
        private long[] keyHeads;
        private long nextOrdinal;
        private SourceRowCursor sourceCursor;
        // Min-heap of (keyIndex -> head row id) over the open per-key heads, used
        // when isHeapMerge. Kept in lockstep with keyHeads: the winning entry stays at
        // position 0 (peeked, not polled) while its covered values are read, then
        // is polled/replaced on the next hasNext() -- see the heap body there.
        private final IntLongSortedList heap = new IntLongSortedList();
        // The key whose head was emitted last; advanced on the next hasNext().
        private int selectedKeyIdx = -1;
        // Whether the current merge uses the heap (multiKeys.size() > crossover).
        // Recomputed per reset; stable across a partition switch (key set fixed).
        private boolean isHeapMerge;
        private boolean isMergeObserved;
        private final MergeObserver mergeObserver;

        MultiKeyCoveringCursor(int indexColumnIndex, int multiKeyCapacity, int[] queryColToIncludeIdx,
                               int[] requiredIncludeIndices, int[] symbolIncludeCols, IntList columnIndexes,
                               boolean latestBy, RecordMetadata metadata, MergeObserver mergeObserver) {
            super(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, symbolIncludeCols, columnIndexes, latestBy, metadata);
            this.multiKeys = new IntList(multiKeyCapacity);
            this.mergeObserver = mergeObserver;
        }

        @Override
        public void close() {
            closeKeyCursors();
            super.close();
        }

        @Override
        public boolean hasNext() {
            // Consult the breaker at the top, so empty/no-match scans (frameCursor null, or no resolved
            // keys) still observe cancellation, and long multi-key merges stay cancellable.
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (frameCursor == null) {
                return false;
            }
            if (latestBy) {
                return hasNextLatestBy();
            }
            final int n = multiKeys.size();
            while (true) {
                if (sourceCursor != null) {
                    if (sourceCursor.hasNext()) {
                        coveringRecord.of(sourceCursor);
                        coveringRecord.setSymbolKey(sourceCursor.getCursorSymbolKey());
                        coveringRecord.setRowId(nextOrdinal++);
                        return true;
                    }
                    sourceCursor = Misc.free(sourceCursor);
                }
                if (!isHeapMerge) {
                    // Linear min-scan (small key sets).
                    // Advance the cursor we emitted last; we deferred this so its
                    // covered values stayed readable until the caller consumed them.
                    if (selectedKeyIdx >= 0) {
                        CoveringRowCursor c = keyCursors[selectedKeyIdx];
                        keyHeads[selectedKeyIdx] = c.hasNext() ? c.next() : NO_ROW;
                        selectedKeyIdx = -1;
                    }
                    // Pick the smallest head row id across the open per-key cursors.
                    // Two keys never share a row id (a row has one symbol value), so
                    // no tie-breaking is needed.
                    int best = -1;
                    long bestRow = NO_ROW;
                    for (int i = 0; i < n; i++) {
                        long h = keyHeads[i];
                        if (h != NO_ROW && (best < 0 || h < bestRow)) {
                            best = i;
                            bestRow = h;
                        }
                    }
                    if (mergeObserver != null) {
                        mergeObserver.onLinearComparisons(n, false);
                    }
                    if (best >= 0) {
                        selectedKeyIdx = best;
                        coveringRecord.of(keyCursors[best]);
                        coveringRecord.setSymbolKey(multiKeys.getQuick(best));
                        coveringRecord.setRowId(nextOrdinal++);
                        return true;
                    }
                } else {
                    // Heap k-way merge (broad key sets), deferred-advance preserved.
                    // Advance the cursor we emitted last, syncing the heap with it.
                    // The emitted entry is still the heap's min (position 0): we
                    // peeked it last time without polling, and nothing else touched
                    // the heap since, so pollAndReplace/pollValue act on that entry.
                    if (selectedKeyIdx >= 0) {
                        CoveringRowCursor c = keyCursors[selectedKeyIdx];
                        if (c.hasNext()) {
                            long nh = c.next();
                            keyHeads[selectedKeyIdx] = nh;
                            heap.pollAndReplace(selectedKeyIdx, nh); // pop the emitted min, reinsert its next head
                        } else {
                            keyHeads[selectedKeyIdx] = NO_ROW;
                            heap.pollValue(); // key exhausted this partition: pop the min
                        }
                        if (mergeObserver != null) {
                            mergeObserver.onHeapOperations(1, false);
                        }
                        selectedKeyIdx = -1;
                    }
                    if (heap.hasNext()) {
                        // Emit the min WITHOUT polling, so keyCursors[best]'s covered
                        // values stay readable; defer the poll to the next hasNext().
                        int best = heap.peekIndex();
                        if (mergeObserver != null) {
                            mergeObserver.onHeapOperations(1, false);
                        }
                        selectedKeyIdx = best;
                        coveringRecord.of(keyCursors[best]);
                        coveringRecord.setSymbolKey(multiKeys.getQuick(best));
                        coveringRecord.setRowId(nextOrdinal++);
                        return true;
                    }
                }
                if (!openNextPartitionCursors()) {
                    return false;
                }
            }
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        boolean advanceKey() {
            // Multi-key iteration is driven by the k-way merge in hasNext(); the
            // per-key drain model of the base class is not used here.
            throw new UnsupportedOperationException();
        }

        @Override
        boolean hasNextLatestBy() {
            while (currentKeyIdx < multiKeys.size()) {
                int rawSymbolKey = multiKeys.getQuick(currentKeyIdx);
                frameCursor.toTop(); // each key scans from the latest partition
                if (findLatestRow(rawSymbolKey)) {
                    coveringRecord.setRowId(nextOrdinal++);
                    currentKeyIdx++;
                    return true;
                }
                currentKeyIdx++;
            }
            return false;
        }

        @Override
        void resetIterationState() {
            currentKeyIdx = 0;
            nextOrdinal = 0;
            closeKeyCursors();
            final int n = multiKeys.size();
            if (indexKeys == null || indexKeys.length < n) {
                indexKeys = new int[n];
            }
            if (keyCursors == null || keyCursors.length < n) {
                keyCursors = new CoveringRowCursor[n];
                keyHeads = new long[n];
            }
            for (int i = 0; i < n; i++) {
                indexKeys[i] = TableUtils.toIndexKey(multiKeys.getQuick(i));
                keyCursors[i] = null;
                keyHeads[i] = NO_ROW;
            }
            // Fix the merge strategy for this scan by key count, and start with an
            // empty heap; openNextPartitionCursors() rebuilds it from primed heads.
            isHeapMerge = n > effectiveHeapMergeMinKeys();
            isMergeObserved = false;
            heap.clear();
        }

        private void closeKeyCursors() {
            sourceCursor = Misc.free(sourceCursor);
            if (keyCursors != null) {
                for (int i = 0; i < keyCursors.length; i++) {
                    keyCursors[i] = Misc.free(keyCursors[i]);
                    keyHeads[i] = NO_ROW;
                }
            }
            // Drop any stale entries so they cannot survive a toTop()/partition
            // switch; the heap is rebuilt from freshly primed heads.
            heap.clear();
            selectedKeyIdx = -1;
        }

        /**
         * Closes the current partition's per-key cursors and opens the next
         * partition that holds at least one matching row for any key, priming
         * each cursor's head row id. Returns false when partitions are exhausted.
         */
        private boolean openNextPartitionCursors() {
            if (multiKeys.size() == 0) {
                return false;
            }
            closeKeyCursors();
            final int n = multiKeys.size();
            while (true) {
                PartitionFrame frame = frameCursor.next();
                if (frame == null) {
                    return false;
                }
                final int partitionIndex = frame.getPartitionIndex();
                final long rowLo = frame.getRowLo();
                final long rowHi = frame.getRowHi();
                final IndexReader indexReader = tableReader.getIndexReader(
                        partitionIndex,
                        indexColumnIndex,
                        IndexReader.DIR_FORWARD
                );
                sourceCursor = indexReader.getSourceRowCursor(
                        indexKeys,
                        n,
                        requiredIncludeIndices,
                        frame.getTimestampLo(),
                        frame.getTimestampHi()
                );
                if (sourceCursor != null) {
                    return true;
                }
                boolean any = false;
                for (int i = 0; i < n; i++) {
                    CoveringRowCursor c = openForwardCoveringCursor(
                            indexReader,
                            requiredIncludeIndices,
                            multiKeys.getQuick(i),
                            rowLo,
                            rowHi
                    );
                    // Park the cursor before probing it: the cursor owns native
                    // memory and its index reader stops tracking it once checked
                    // out, so a throw from hasNext()/next() before the store
                    // would orphan it. closeKeyCursors() frees keyCursors[i] on
                    // the error path.
                    keyCursors[i] = c;
                    if (c != null && c.hasNext()) {
                        keyHeads[i] = c.next();
                        any = true;
                    } else {
                        keyCursors[i] = Misc.free(c);
                        keyHeads[i] = NO_ROW;
                    }
                }
                if (any) {
                    if (!isMergeObserved && mergeObserver != null) {
                        mergeObserver.onMergeStrategy(isHeapMerge, false);
                        isMergeObserved = true;
                    }
                    if (isHeapMerge) {
                        // (Re)build the heap from this partition's primed heads;
                        // NO_ROW keys are simply absent from the heap.
                        heap.clear();
                        for (int i = 0; i < n; i++) {
                            if (keyHeads[i] != NO_ROW) {
                                heap.add(i, keyHeads[i]);
                            }
                        }
                        if (mergeObserver != null) {
                            mergeObserver.onHeapOperations(heap.size(), false);
                        }
                    }
                    return true;
                }
                closeKeyCursors();
            }
        }
    }

    private static class MultiKeyCoveringPageFrameCursor extends CoveringPageFrameCursor {
        // Row-id sentinel: per-key cursor exhausted, or key absent from the
        // partition being merged. Real row ids are non-negative.
        private static final long NO_ROW = -1;
        IntList multiKeys = new IntList();
        private int[] indexKeys;
        // Per-key open cursors for the partition currently being merged and their
        // peeked head row ids. Merging the per-key cursors by row id makes each
        // emitted frame hold rows in ascending designated-timestamp order (with
        // keys interleaved), instead of one key's posting list per frame -- so the
        // parallel filter, LIMIT, and elided ORDER BY ts all see timestamp order.
        private CoveringRowCursor[] mergeCursors;
        private long[] mergeHeads;
        // The partition currently being merged, or -1 when none is open. The merge
        // state persists across nextImpl() calls so a partition that exceeds
        // maxRowsPerFrame resumes in the next frame.
        private int mergePartitionIndex = -1;
        private SourceRowCursor mergeSourceCursor;
        private long mergeRowLo;
        // Dual-mode merge: linear O(N) min-scan for small N, heap O(log N) for
        // large N (above effectiveHeapMergeMinKeys()). Mirrors the same mechanism
        // in MultiKeyCoveringCursor. The page-frame path advances immediately
        // (covered values are copied via writeCoveredRow), so there is no deferred
        // advance: peek -> writeCoveredRow -> pollAndReplace / pollValue.
        private final IntLongSortedList heap = new IntLongSortedList();
        private boolean isHeapMerge;
        private boolean isMergeObserved;
        private final MergeObserver mergeObserver;
        // Per-key (unordered) iteration state, used only when tsOrderedFrames is
        // false. Outer loop is partitions -- the partition frame cursor is single
        // pass -- inner loop is keys, so each frame carries ONE resolved symbol
        // key and the partitions themselves still arrive in ascending order.
        private int perKeyIdx;
        private int perKeyPartitionIndex = -1;
        private long perKeyRowHi;
        private long perKeyRowLo;
        // the partition frame's timestamp bounds, which a fresh covering cursor of a key receives
        private long perKeyTimestampHi;
        private long perKeyTimestampLo;
        // The MODE this execution runs in, as distinct from the factory's plan-stable
        // PERMISSION (CoveringIndexRecordCursorFactory.unorderedFramesPermitted). Set on
        // every open by getPageFrameCursor(); merged (true) is the default and the answer
        // in every ambiguous case, because it is the mode whose ordering matches what the
        // factory advertises.
        private boolean tsOrderedFrames = true;

        MultiKeyCoveringPageFrameCursor(
                int indexColumnIndex,
                int[] queryColToIncludeIdx,
                int[] requiredIncludeIndices,
                RecordMetadata metadata,
                IntList columnIndexes,
                MergeObserver mergeObserver
        ) {
            super(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, metadata, columnIndexes);
            this.mergeObserver = mergeObserver;
        }

        void setTsOrderedFrames(boolean value) {
            this.tsOrderedFrames = value;
        }

        @Override
        public void close() {
            closeMergeCursors();
            super.close();
        }

        // per-key mode emits each key's rows of a partition frame in frames of their own, the merge
        // all keys' rows in the same frames
        @Override
        long framesPerPartitionFrame() {
            return tsOrderedFrames ? 1 : Math.max(1, multiKeys.size());
        }

        @Override
        @Nullable
        PageFrame nextImpl() {
            if (multiKeys.size() == 0) {
                isExhausted = true;
                return null;
            }
            if (!tsOrderedFrames) {
                return nextImplPerKey();
            }
            while (true) {
                if (mergePartitionIndex >= 0) {
                    // Continue merging the current partition into the next frame.
                    PageFrame result = fillMergedFrame(mergePartitionIndex, maxRowsPerFrame);
                    if (result != null) {
                        return result;
                    }
                    closeMergeCursors(); // partition fully merged
                }
                PartitionFrame partFrame = frameCursor.next();
                if (partFrame == null) {
                    isExhausted = true;
                    return null;
                }
                if (openMergeCursors(partFrame)) {
                    mergePartitionIndex = partFrame.getPartitionIndex();
                }
            }
        }

        @Override
        void resetIterationState() {
            closeMergeCursors();
            perKeyPartitionIndex = -1;
            perKeyIdx = 0;
            final int n = multiKeys.size();
            if (indexKeys == null || indexKeys.length < n) {
                indexKeys = new int[n];
            }
            for (int i = 0; i < n; i++) {
                indexKeys[i] = TableUtils.toIndexKey(multiKeys.getQuick(i));
            }
        }

        /**
         * Unordered multi-key iteration: drain one key at a time within each
         * partition, reusing the SINGLE-key fill. Every frame therefore carries a
         * real resolved symbol key, so it stays metadata-only and the async worker
         * arm decodes the covered values -- unlike {@link #fillMergedFrame}, whose
         * key-interleaved frames report VALUE_NOT_FOUND, are skipped by the worker
         * arm, and are consequently materialized on this thread.
         * <p>
         * Rows are ascending WITHIN a frame (a key's posting list is ascending),
         * but frames are not globally timestamp-ordered, so this mode is legal only
         * where the consumer does not require designated-timestamp order. The
         * factory advertises that via {@code getScanDirection()}.
         */
        @Nullable
        private PageFrame nextImplPerKey() {
            final int n = multiKeys.size();
            while (true) {
                if (perKeyPartitionIndex >= 0) {
                    while (perKeyIdx < n) {
                        // Resume a parked drain before starting the next key: the
                        // parked state owns the cursor and names its own key.
                        final PageFrame result = isKeyMidDrain()
                                ? resumeKeyDrain()
                                : fillFrameForKey(
                                multiKeys.getQuick(perKeyIdx), perKeyPartitionIndex,
                                perKeyRowLo, perKeyRowHi, perKeyTimestampLo, perKeyTimestampHi,
                                maxRowsPerFrame, true);
                        // A null frame must mean the key finished, because only
                        // !isKeyMidDrain() advances perKeyIdx. A fill that returned null
                        // while still claiming to be mid-drain would spin this inner loop
                        // forever on the same key -- a hung query with no error, which is
                        // far harder to diagnose than a failed assertion.
                        assert result != null || !isKeyMidDrain();
                        // See isKeyMidDrain(): this -- NOT a null return -- is what
                        // says the key is finished in this partition.
                        if (!isKeyMidDrain()) {
                            perKeyIdx++;
                        }
                        if (result != null) {
                            // admitsPerKeyMode() admitted this execution only under a frame bound
                            // below the ceiling, which the walk cannot exceed; finalizeFrame()
                            // enforces it.
                            return result;
                        }
                    }
                    perKeyPartitionIndex = -1;
                }
                PartitionFrame partFrame = frameCursor.next();
                if (partFrame == null) {
                    isExhausted = true;
                    return null;
                }
                framePartitionFormat = partFrame.getPartitionFormat();
                perKeyPartitionIndex = partFrame.getPartitionIndex();
                perKeyRowLo = partFrame.getRowLo();
                perKeyRowHi = partFrame.getRowHi();
                perKeyTimestampLo = partFrame.getTimestampLo();
                perKeyTimestampHi = partFrame.getTimestampHi();
                perKeyIdx = 0;
            }
        }

        private void closeMergeCursors() {
            mergeSourceCursor = Misc.free(mergeSourceCursor);
            if (mergeCursors != null) {
                for (int i = 0; i < mergeCursors.length; i++) {
                    mergeCursors[i] = Misc.free(mergeCursors[i]);
                    mergeHeads[i] = NO_ROW;
                }
            }
            heap.clear();
            isMergeObserved = false;
            mergePartitionIndex = -1;
        }

        /**
         * Build one frame of up to {@code rowCap} rows by k-way merging the open
         * per-key cursors on row id. Each row's covered values come from the
         * winning key's cursor and its symbol key is written per row. Returns null
         * once the partition's merge is fully drained.
         */
        @Nullable
        private PageFrame fillMergedFrame(int partitionIndex, int rowCap) {
            final int n = multiKeys.size();
            if (mergeSourceCursor != null) {
                int capacity = allocFrameBuffers();
                long symAddr = frameAddrs[queryColCount];
                int count = 0;
                while (count < rowCap && mergeSourceCursor.hasNext()) {
                    if (count >= capacity) {
                        capacity = growFrameBuffers(frameAddrs, count, capacity);
                        symAddr = frameAddrs[queryColCount];
                    }
                    writeCoveredRow(frameAddrs, count, mergeSourceCursor);
                    Unsafe.putInt(
                            symAddr + (long) count * Integer.BYTES,
                            mergeSourceCursor.getCursorSymbolKey()
                    );
                    count++;
                }
                if (count < rowCap) {
                    mergeSourceCursor = Misc.free(mergeSourceCursor);
                }
                return count == 0
                        ? null
                        : finalizeFrame(
                        count,
                        partitionIndex,
                        SymbolTable.VALUE_NOT_FOUND,
                        0,
                        count,
                        true
                );
            }
            // nextImpl re-enters once more per partition to learn it is drained:
            // the prior call emitted the last rows but left mergePartitionIndex
            // set. Detect the all-heads-drained case here and return before
            // allocFrameBuffers() allocates buffers the merge loop would only
            // discard (it would otherwise break on best < 0, count == 0, null).
            boolean anyHead = false;
            for (int i = 0; i < n; i++) {
                if (mergeHeads[i] != NO_ROW) {
                    anyHead = true;
                    break;
                }
            }
            if (!anyHead) {
                return null;
            }
            int capacity = allocFrameBuffers();
            long symAddr = frameAddrs[queryColCount];
            int count = 0;
            long firstRowId = -1;
            long lastRowId = -1;
            while (count < rowCap) {
                // Two keys never share a row id, so the smallest head is unique.
                int best;
                long bestRow = NO_ROW;
                if (!isHeapMerge) {
                    // Linear O(N) min-scan for small N.
                    best = -1;
                    for (int i = 0; i < n; i++) {
                        long h = mergeHeads[i];
                        if (h != NO_ROW && (best < 0 || h < bestRow)) {
                            best = i;
                            bestRow = h;
                        }
                    }
                    if (mergeObserver != null) {
                        mergeObserver.onLinearComparisons(n, true);
                    }
                    if (best < 0) {
                        break; // partition drained
                    }
                } else {
                    // Heap O(log N) merge for large N. The heap holds only keys
                    // with non-exhausted heads; an empty heap means partition drained.
                    if (!heap.hasNext()) {
                        break;
                    }
                    best = heap.peekIndex();
                    bestRow = mergeHeads[best];
                }
                if (count >= capacity) {
                    capacity = growFrameBuffers(frameAddrs, count, capacity);
                    symAddr = frameAddrs[queryColCount]; // the symbol buffer may have moved
                }
                if (count == 0) {
                    firstRowId = bestRow;
                }
                lastRowId = bestRow;
                final CoveringRowCursor c = mergeCursors[best];
                writeCoveredRow(frameAddrs, count, c);
                Unsafe.putInt(symAddr + (long) count * Integer.BYTES, multiKeys.getQuick(best));
                count++;
                // Covered values are copied into the frame buffer, so the winning
                // cursor can be advanced to its next row immediately.
                if (c.hasNext()) {
                    long nh = c.next();
                    mergeHeads[best] = nh;
                    if (isHeapMerge) {
                        heap.pollAndReplace(best, nh);
                    }
                } else {
                    mergeHeads[best] = NO_ROW;
                    if (isHeapMerge) {
                        heap.pollValue();
                    }
                }
            }
            if (count == 0) {
                return null;
            }
            if (mergeObserver != null && isHeapMerge) {
                // Each emitted row performs one peek and one poll or replacement.
                mergeObserver.onHeapOperations(2L * count, true);
            }
            if (mergeObserver != null) {
                mergeObserver.onPageFrame(firstRowId + mergeRowLo, lastRowId + mergeRowLo + 1);
            }
            // Multi-key frames interleave symbols, so there is no single resolved
            // key to carry for detached decoding. They are therefore materialized
            // here, publish their real addresses, and use their synthetic
            // [0, count) coordinate space.
            return finalizeFrame(count, partitionIndex, SymbolTable.VALUE_NOT_FOUND, 0, count, true);
        }

        /**
         * Open a forward covering cursor for every key over {@code partFrame}'s row
         * range and prime each cursor's head row id. Returns true when at least one
         * key has a matching row in this partition.
         */
        private boolean openMergeCursors(PartitionFrame partFrame) {
            closeMergeCursors();
            final int n = multiKeys.size();
            if (mergeCursors == null || mergeCursors.length < n) {
                mergeCursors = new CoveringRowCursor[n];
                mergeHeads = new long[n];
                // A drained source-row cursor re-enters fillMergedFrame(), which must see no heads.
                Arrays.fill(mergeHeads, NO_ROW);
            }
            isHeapMerge = n > effectiveHeapMergeMinKeys();
            final int partitionIndex = partFrame.getPartitionIndex();
            final long rowLo = partFrame.getRowLo();
            final long rowHi = partFrame.getRowHi();
            // Capture the base format + row range for this partition's frames.
            // The per-partition posting reader is shared across keys; grab the
            // (cached) forward reader so the frame carries it too.
            framePartitionFormat = partFrame.getPartitionFormat();
            framePostingReader = tableReader.getIndexReader(partitionIndex, indexColumnIndex, IndexReader.DIR_FORWARD);
            mergeRowLo = rowLo;
            mergeSourceCursor = framePostingReader.getSourceRowCursor(
                    indexKeys,
                    n,
                    requiredIncludeIndices,
                    partFrame.getTimestampLo(),
                    partFrame.getTimestampHi()
            );
            if (mergeSourceCursor != null) {
                return true;
            }
            boolean any = false;
            for (int i = 0; i < n; i++) {
                CoveringRowCursor c = openForwardCoveringCursor(
                        framePostingReader,
                        requiredIncludeIndices,
                        multiKeys.getQuick(i),
                        rowLo,
                        rowHi
                );
                // Park the cursor before probing it: the cursor owns native
                // memory and its index reader stops tracking it once checked
                // out, so a throw from hasNext()/next() before the store would
                // orphan it. closeMergeCursors() frees mergeCursors[i] on the
                // error path.
                mergeCursors[i] = c;
                if (c != null && c.hasNext()) {
                    mergeHeads[i] = c.next();
                    any = true;
                } else {
                    mergeCursors[i] = Misc.free(c);
                    mergeHeads[i] = NO_ROW;
                }
            }
            if (any && !isMergeObserved && mergeObserver != null) {
                mergeObserver.onMergeStrategy(isHeapMerge, true);
                isMergeObserved = true;
            }
            if (any && isHeapMerge) {
                heap.clear();
                for (int i = 0; i < n; i++) {
                    if (mergeHeads[i] != NO_ROW) {
                        heap.add(i, mergeHeads[i]);
                    }
                }
                if (mergeObserver != null) {
                    mergeObserver.onHeapOperations(heap.size(), true);
                }
            }
            return any;
        }
    }

    private static class SingleKeyCoveringCursor extends CoveringCursor {
        int symbolKey;
        private boolean isLatestByDone;

        SingleKeyCoveringCursor(int indexColumnIndex, int[] queryColToIncludeIdx,
                                int[] requiredIncludeIndices, int[] symbolIncludeCols, IntList columnIndexes,
                                boolean latestBy, RecordMetadata metadata) {
            super(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, symbolIncludeCols, columnIndexes, latestBy, metadata);
            this.symbolKey = SymbolTable.VALUE_NOT_FOUND;
            if (!latestBy && CoveringBlock.isEligible(queryColToIncludeIdx, metadata)) {
                this.block = new CoveringBlock(queryColToIncludeIdx, metadata);
            }
        }

        /**
         * O(genCount) metadata count of the rows matching the resolved key, summed across
         * partition frames. This makes {@code count(*) WHERE sym = '<lit>'} (and any caller of
         * {@link CountRecordCursorFactory}, which uses {@code baseCursor.size()} when {@code >= 0})
         * a metadata-only answer that decodes NO covered columns and never walks the postings
         * ({@code CountRecordCursorFactory} uses {@code baseCursor.size()} when it returns >= 0).
         * <p>
         * Uses {@link AbstractPostingIndexReader#countMatchesClamped} (the EXACT per-gen
         * first/last-posting coverage check), NOT {@code reader.getCursor(...).size()} which
         * false-bails on a freshly-resealed partition (where the encoding's slack max upper bound
         * straddles the clamp while the true max is within it) and then forces an O(rows) traverse.
         * Only a genuinely MIXED gen (real postings clipped by the clamp) falls back to a
         * per-frame row walk; that path is correctness-equivalent to the metadata count.
         */
        @Override
        public long size() {
            if (frameCursor == null || latestBy || symbolKey == SymbolTable.VALUE_NOT_FOUND) {
                return -1;
            }
            final int key = TableUtils.toIndexKey(symbolKey);
            long total = 0;
            frameCursor.toTop();
            try {
                PartitionFrame frame;
                while ((frame = frameCursor.next()) != null) {
                    final IndexReader reader = tableReader.getIndexReader(
                            frame.getPartitionIndex(), indexColumnIndex, IndexReader.DIR_FORWARD);
                    final long rowLo = frame.getRowLo();
                    final long rowHi = frame.getRowHi();
                    // The covering index is a POSTING index, but a partition that predates the
                    // index (e.g. the column was added later) yields a non-posting null reader; only
                    // a real posting reader has the O(genCount) metadata count.
                    //
                    // A COMPOSITE partition is excluded: its index chain is keyed by FILE row, while
                    // rowLo/rowHi here are PARTITION rows, and the two differ by each piece's shift.
                    // Counting metadata against the wrong row space would miscount, so a composite
                    // partition takes the traverse below, exactly as it did before the metadata count
                    // existed.
                    if (reader instanceof AbstractPostingIndexReader posting
                            && !tableReader.getTxFile().isPartitionComposite(frame.getPartitionIndex())) {
                        // Bounds mirror the page-frame cheap-chunk path: the gen walk clamps the
                        // inclusive upper bound to min(rowHi - 1, entryMaxValue); the implicit-null
                        // prefix (key 0) is clamped by columnTop only, so it takes the UNCLAMPED
                        // rowHi - 1 as its bound.
                        final long callerHiInclusive = rowHi - 1;
                        final long entryMax = posting.getEntryMaxValue();
                        final long clampedMax = entryMax >= 0 ? Math.min(callerHiInclusive, entryMax) : callerHiInclusive;
                        final long c = posting.countMatchesClamped(key, rowLo, callerHiInclusive, clampedMax);
                        if (c != Numbers.LONG_NULL) {
                            total += c;
                            continue;
                        }
                        // else: genuinely MIXED gen (rare) -> fall through to the traverse below.
                    }
                    // Non-posting / null reader (empty -> 0) OR a MIXED gen: fall back to the cursor
                    // traverse for THIS frame, correctness-equivalent to the metadata count.
                    try (CoveringIndexCursor rc = openTimestampBoundedCursor(
                            reader,
                            key,
                            rowLo,
                            rowHi - 1,
                            null,
                            frame.getTimestampLo(),
                            frame.getTimestampHi()
                    )) {
                        if (rc instanceof SourceRowCursor sourceCursor) {
                            while (sourceCursor.hasNext()) {
                                sourceCursor.nextOrdinal();
                                total++;
                            }
                        } else if (rc instanceof CoveringRowCursor crc) {
                            while (crc.hasNext()) {
                                crc.next();
                                total++;
                            }
                        }
                    }
                }
            } finally {
                frameCursor.toTop();
            }
            return total;
        }

        @Override
        boolean advanceKey() {
            // Skip iteration entirely when the literal did not resolve to any
            // known symbol; otherwise we would open every partition's index
            // reader to read empty cursors.
            if (symbolKey == SymbolTable.VALUE_NOT_FOUND) {
                return false;
            }
            while (true) {
                PartitionFrame frame = frameCursor.next();
                if (frame == null) {
                    return false;
                }
                if (tryOpenKey(frame, symbolKey)) {
                    return true;
                }
            }
        }

        @Override
        boolean hasNextLatestBy() {
            if (isLatestByDone || symbolKey == SymbolTable.VALUE_NOT_FOUND) {
                return false;
            }
            if (findLatestRow(symbolKey)) {
                isLatestByDone = true;
                return true;
            }
            return false;
        }

        @Override
        void resetIterationState() {
            isLatestByDone = false;
        }

        void resolveKey(int resolvedKey) {
            this.symbolKey = resolvedKey;
            this.coveringRecord.setSymbolKey(resolvedKey);
        }
    }

    private static class SingleKeyCoveringPageFrameCursor extends CoveringPageFrameCursor {
        private static final long DESC_LEAN_FIRST_CHUNK_ROWS = 1024;
        int resolvedKey;
        // Backward-scan state: the partition currently being drained from its
        // high row-range downward, and the exclusive upper bound of the next
        // sub-frame to emit. descPartitionIndex < 0 means no partition is open.
        private int descPartitionIndex = -1;
        private long descPartitionLo;
        private long descSubHi;
        private long descTimestampHi;
        private long descTimestampLo;
        // Lean backward-scan state: the partition whose key's postings are emitted as metadata-only
        // chunks from its last posting down, and how many of them are still to emit. A partition the
        // lean way cannot count (a MIXED layout, a non-posting reader) takes the traverse above.
        private AbstractPostingIndexReader descLeanReader;
        private int descLeanPartitionIndex;
        private long descLeanRemaining;
        private long descLeanRowLo;
        private long descLeanNullMax;
        private long descLeanClampedMax;
        // the postings of the lean backward scan's next chunk: a negative LIMIT takes few rows from
        // the last frames, so the scan's first chunk is small and each next one twice the last's,
        // up to maxRowsPerFrame
        private long descLeanChunkRows = DESC_LEAN_FIRST_CHUNK_ROWS;

        SingleKeyCoveringPageFrameCursor(
                int indexColumnIndex,
                int[] queryColToIncludeIdx,
                int[] requiredIncludeIndices,
                RecordMetadata metadata,
                IntList columnIndexes
        ) {
            super(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, metadata, columnIndexes);
            this.resolvedKey = SymbolTable.VALUE_NOT_FOUND;
        }

        @Override
        @Nullable
        PageFrame nextImpl() {
            // See SingleKeyCoveringCursor.advanceKey(): skip iteration when
            // the literal did not resolve, instead of scanning every partition
            // for empty cursors.
            if (resolvedKey == SymbolTable.VALUE_NOT_FOUND) {
                isExhausted = true;
                return null;
            }
            if (descending) {
                return nextImplDescending();
            }
            // If a previous fill left this (key, partition) mid-drain, resume it
            // before advancing the partition iterator.
            if (isKeyMidDrain()) {
                PageFrame result = resumeKeyDrain();
                if (result != null) {
                    return result;
                }
            }
            while (true) {
                PartitionFrame partFrame = frameCursor.next();
                if (partFrame == null) {
                    isExhausted = true;
                    return null;
                }
                framePartitionFormat = partFrame.getPartitionFormat();
                PageFrame result = fillFrameForKey(
                        resolvedKey,
                        partFrame.getPartitionIndex(),
                        partFrame.getRowLo(),
                        partFrame.getRowHi(),
                        partFrame.getTimestampLo(),
                        partFrame.getTimestampHi(),
                        maxRowsPerFrame,
                        true
                );
                if (result != null) {
                    return result;
                }
            }
        }

        @Override
        void resetIterationState() {
            descPartitionIndex = -1;
            descLeanRemaining = 0;
            descLeanReader = null;
            descLeanChunkRows = DESC_LEAN_FIRST_CHUNK_ROWS;
        }

        /**
         * Opens a partition of the lean backward scan: counts the key's postings in
         * [rowLo, rowHi) from the posting metadata, as the forward lean path does, and prepares
         * the reader for the workers' detached cursors. False when the partition cannot be
         * counted that way (not a posting reader, a MIXED layout): the traverse then reads it.
         */
        private boolean openLeanDescending(int partitionIndex, long rowLo, long rowHi) {
            final IndexReader indexReader = tableReader.getIndexReader(partitionIndex, indexColumnIndex, IndexReader.DIR_FORWARD);
            // the lean chunks are metadata-only frames, which a reader that requires its frames
            // materialized cannot serve
            if (!(indexReader instanceof AbstractPostingIndexReader posting) || posting.isCoveringFrameMaterializationRequired()) {
                return false;
            }
            final int key = TableUtils.toIndexKey(resolvedKey);
            // the bounds of fillFrameForKeyLean()
            final long callerHiInclusive = rowHi - 1;
            final long entryMax = posting.getEntryMaxValue();
            final long clampedMax = entryMax >= 0 ? Math.min(callerHiInclusive, entryMax) : callerHiInclusive;
            final long total = posting.countMatchesClamped(key, rowLo, callerHiInclusive, clampedMax);
            if (total == Numbers.LONG_NULL) {
                return false;
            }
            // what the covering cursor's open does for the workers' detached cursors, and the
            // per-key genLookup memo: both before the first frame goes to a worker, as the chunks
            // arrive last first
            posting.warmForKeys(CoveringPageFrameCursor.NO_KEYS, requiredIncludeIndices);
            if (total > 0) {
                posting.populateCacheForKey(key);
            }
            descLeanReader = posting;
            descLeanPartitionIndex = partitionIndex;
            descLeanRemaining = total;
            descLeanRowLo = rowLo;
            descLeanNullMax = callerHiInclusive;
            descLeanClampedMax = clampedMax;
            return true;
        }

        /**
         * The next chunk of the lean backward scan's partition, the highest not yet emitted: at
         * most maxRowsPerFrame of the key's postings, as a metadata-only frame whose rows the
         * worker decodes forward from the chunk's first posting.
         */
        private PageFrame nextLeanDescendingChunk() {
            final long chunkRows = Math.min(descLeanChunkRows, Math.max(1, maxRowsPerFrame));
            descLeanChunkRows = chunkRows * 2;
            final int count = (int) Math.min(chunkRows, descLeanRemaining);
            final long chunkBase = descLeanRemaining - count;
            final long firstAbs;
            if (chunkBase == 0) {
                // no posting of the key precedes the partition's first chunk
                firstAbs = descLeanRowLo;
            } else {
                firstAbs = descLeanReader.selectKthMatch(
                        TableUtils.toIndexKey(resolvedKey), descLeanRowLo, descLeanNullMax, descLeanClampedMax, chunkBase);
                if (firstAbs == Numbers.LONG_NULL) {
                    // countMatchesClamped() and selectKthMatch() share their coverage predicate: a
                    // counted partition resolves every k below its count
                    throw CairoException.critical(0)
                            .put("covering backward scan cannot resolve posting [k=").put(chunkBase)
                            .put(", partitionIndex=").put(descLeanPartitionIndex).put(']');
                }
            }
            descLeanRemaining = chunkBase;
            framePostingReader = descLeanReader;
            framePostingCursorMinValue = descLeanRowLo;
            return finalizeFrame(count, descLeanPartitionIndex, resolvedKey, firstAbs, descLeanNullMax + 1, false);
        }

        /**
         * Backward scan for a negative LIMIT. The partition frame cursor was
         * opened ORDER_DESC, so it yields partitions from latest to earliest.
         * With lean production a partition's postings of the key go out as
         * metadata-only chunks of at most {@code maxRowsPerFrame} postings, the
         * last chunk first (the scan's first chunks smaller, see descLeanChunkRows), each found from the posting metadata
         * ({@link #openLeanDescending}, {@link #nextLeanDescendingChunk}), so
         * reaching the tail costs O(genCount), not a walk of the key's rows.
         * Otherwise, or for a partition that cannot be counted that way, we
         * split the row range [partitionLo, partitionHi) into sub-frames at
         * most {@code maxRowsPerFrame} rows wide and emit the highest sub-frame
         * first. Either way each frame is read forward (ascending row ids), so
         * rows stay ascending WITHIN a frame while the frames themselves arrive
         * in descending order -- exactly what
         * {@link AsyncFilteredNegativeLimitRecordCursor} expects from a
         * forward-scan-direction base. Because a sub-frame is at most
         * maxRowsPerFrame row ids wide it holds at most that many matching
         * rows, so a single fill (rowCap = MAX_VALUE) never parks a cursor.
         */
        @Nullable
        private PageFrame nextImplDescending() {
            while (true) {
                if (descLeanRemaining > 0) {
                    return nextLeanDescendingChunk();
                }
                if (descPartitionIndex >= 0) {
                    while (descSubHi > descPartitionLo) {
                        // Math.max(1, ...) keeps each sub-frame at least one row wide
                        // so a (test-only) cap of 0 cannot stall the loop.
                        long subLo = Math.max(descPartitionLo, descSubHi - Math.max(1, maxRowsPerFrame));
                        // Descending stays on the traverse (cheapEligible == false):
                        // it fills repeated sub-ranges of the SAME (key, partition),
                        // which would collide with the cheap path's (key, partition)-
                        // keyed chunk-resume state. The forward path is where the win
                        // matters; descending serves only negative LIMIT (<= one
                        // maxRowsPerFrame-wide sub-frame of matches, never parks).
                        PageFrame result = fillFrameForKey(
                                resolvedKey,
                                descPartitionIndex,
                                subLo,
                                descSubHi,
                                descTimestampLo,
                                descTimestampHi,
                                Integer.MAX_VALUE,
                                false
                        );
                        descSubHi = subLo;
                        if (result != null) {
                            return result;
                        }
                    }
                    descPartitionIndex = -1;
                }
                PartitionFrame partFrame = frameCursor.next();
                if (partFrame == null) {
                    isExhausted = true;
                    return null;
                }
                framePartitionFormat = partFrame.getPartitionFormat();
                // A composite index cursor returns frame-local ordinals, not data-row
                // IDs, so the logical row sub-ranges below cannot clip it. Materialize
                // the whole interval once; emitting it as one ascending frame preserves
                // the backward frame order without duplicating the interval for every
                // logical sub-range.
                IndexReader reader = tableReader.getIndexReader(
                        partFrame.getPartitionIndex(),
                        indexColumnIndex,
                        IndexReader.DIR_FORWARD
                );
                if (reader.isCoveringFrameMaterializationRequired()) {
                    PageFrame result = fillFrameForKey(
                            resolvedKey,
                            partFrame.getPartitionIndex(),
                            partFrame.getRowLo(),
                            partFrame.getRowHi(),
                            partFrame.getTimestampLo(),
                            partFrame.getTimestampHi(),
                            Integer.MAX_VALUE,
                            false
                    );
                    if (result != null) {
                        return result;
                    }
                    continue;
                }
                if (leanProduction && openLeanDescending(partFrame.getPartitionIndex(), partFrame.getRowLo(), partFrame.getRowHi())) {
                    // a partition without the key's postings leaves nothing to emit: on to the next
                    continue;
                }
                descPartitionIndex = partFrame.getPartitionIndex();
                descPartitionLo = partFrame.getRowLo();
                descSubHi = partFrame.getRowHi();
                descTimestampHi = partFrame.getTimestampHi();
                descTimestampLo = partFrame.getTimestampLo();
            }
        }
    }
}
