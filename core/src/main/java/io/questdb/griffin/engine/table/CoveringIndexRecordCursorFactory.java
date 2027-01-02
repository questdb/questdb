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
import io.questdb.cairo.CompositeAwarePartitionFrameCursor;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.GeoHashes;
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
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.CoveredColumnDecoder;
import io.questdb.cairo.sql.DataSource;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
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
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.IntLongSortedList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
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
    // Above this many resolved keys the multi-key covering cursors merge the
    // per-key heads with an O(log N) heap poll (like HeapRowCursorFactory on the
    // non-covering path) instead of the linear O(N) min-scan; at or below it the
    // linear scan wins for the small IN-lists it usually serves. See
    // MultiKeyCoveringCursor and effectiveHeapMergeMinKeys().
    static final int HEAP_MERGE_MIN_KEYS = 16;
    // Test-only crossover override; -1 means "use HEAP_MERGE_MIN_KEYS".
    @TestOnly
    static int heapMergeMinKeysOverride = -1;
    private static final ThreadLocal<MergeObserver> TEST_MERGE_OBSERVER = new ThreadLocal<>();
    // The plan this query would have got with /*+ no_covering *//*, held so a NULL key over a
    // partition that carries a column top can be served by it instead. Non-null only when the
    // key can be NULL, which the compiler knows: see SqlCodeGenerator's covering sites. A
    // factory that carries one advertises no page-frame cursor, because no index-scan backup
    // exposes frames.
    private final RecordCursorFactory backup;
    private final NoRandomAccessBackupCursor backupCursorWrapper;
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
    private boolean isClosed;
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
        this.backupCursorWrapper = backup != null && backup.recordCursorSupportsRandomAccess()
                ? new NoRandomAccessBackupCursor()
                : null;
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
        // Defensive copy. The caller passes a POOLED ObjList owned by the compiler.
        // SqlCompilers are pooled and shared across threads/connections, so when another
        // thread borrows the same compiler and recompiles, clearing that list nulls the backing
        // array (Arrays.fill BEFORE pos=0). A concurrent getCursor() on this still-cached factory would then read a stale size() (> 0) and a null
        // slot in Function.init(...), producing the intermittent NPE in issue #7294. We keep our own
        // list of the same Function instances -- which this factory owns and frees in close() (the
        // pooled model only clears references, never frees) -- to decouple from the model's lifecycle.
        this.keyValueFuncs = keyValueFuncs != null ? new ObjList<>(keyValueFuncs) : null;
        try {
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
                this.multiKeyCursor = new MultiKeyCoveringCursor(indexColumnIndex, multiKeyCapacity, queryColToIncludeIdx, requiredIncludeIndices, symInclCols, columnIndexes, latestBy, latestByFilter, metadata, mergeObserver);
                this.singleKeyCursor = null;
                this.multiKeyPageFrameCursor = !latestBy
                        ? new MultiKeyCoveringPageFrameCursor(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, metadata, columnIndexes, mergeObserver)
                        : null;
                this.singleKeyPageFrameCursor = null;
            } else {
                this.singleKeyCursor = new SingleKeyCoveringCursor(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, symInclCols, columnIndexes, latestBy, latestByFilter, metadata);
                this.multiKeyCursor = null;
                this.singleKeyPageFrameCursor = !latestBy
                        ? new SingleKeyCoveringPageFrameCursor(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, metadata, columnIndexes)
                        : null;
                this.multiKeyPageFrameCursor = null;
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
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

    @TestOnly
    public static void clearMergeObserverForTesting() {
        TEST_MERGE_OBSERVER.remove();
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

    @TestOnly
    public static void setMergeObserverForTesting(MergeObserver observer) {
        TEST_MERGE_OBSERVER.set(observer);
    }

    @Override
    public void close() {
        if (isClosed) {
            return;
        }
        isClosed = true;
        // The cursors release the LATEST ON filter's cursor state on close, so they close before
        // the filter.
        Misc.free(singleKeyCursor);
        Misc.free(multiKeyCursor);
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
        return anyKeyIsNull && (backup != null || isBackupSuppressedByHint)
                && requiresNullKeyBackup(frameCursor.getTableReader(), indexColumnIndex, scannedIntervals(frameCursor), isBackupSuppressedByHint);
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
        if (isBackupSuppressedByHint && anyKeyIsNull) {
            requiresNullKeyBackup(frameCursor.getTableReader(), indexColumnIndex, scannedIntervals(frameCursor), true);
        }
    }

    public static boolean requiresNullKeyBackup(TableReader reader, int indexColumnIndex, @Nullable LongList intervals, boolean isForced) {
        final TableReaderMetadata readerMetadata = reader.getMetadata();
        final boolean hasTop = hasAnyColumnTop(reader, readerMetadata.getWriterIndex(indexColumnIndex), intervals);
        if (hasTop && isForced) {
            throw CairoException.nonCritical()
                    .put("key resolved to NULL over a column top, which the covering index cannot serve [hint=")
                    .put(SqlHints.FORCE_USE_COVERING_HINT)
                    .put(", column=").put(readerMetadata.getColumnName(indexColumnIndex))
                    .put("]; drop the hint, or keep the key non-NULL");
        }
        return hasTop;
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

    private int resolveKey(PartitionFrameCursor frameCursor, SqlExecutionContext executionContext) throws SqlException {
        symbolFunction.init(frameCursor, executionContext);
        symbolKeyCache = ListedSymbolKeyFunction.keyOf(frameCursor.getTableReader().getSymbolMapReader(indexColumnIndex), symbolFunction, symbolKeyCache);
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
                    multiKeyCursor.of(frameCursor, executionContext);
                } else {
                    resolveKeys(frameCursor, executionContext, multiKeyCursor.multiKeys);
                    if (mustUseBackup(frameCursor, multiKeyCursor.multiKeys.contains(SymbolTable.VALUE_IS_NULL))) {
                        frameCursor = Misc.free(frameCursor);
                        return openBackupCursor(executionContext);
                    }
                    // Always wire up the frame cursor and table reader, even when no
                    // keys resolve. Callers wrap us in operators (e.g. ORDER BY on a
                    // SYMBOL column) that probe baseCursor.getSymbolTable() during
                    // init, before any iteration. With an empty multiKeys list,
                    // hasNext()'s merge finds no per-key heads and
                    // openNextPartitionCursors() opens nothing, so it reports no rows.
                    multiKeyCursor.of(frameCursor, executionContext);
                }
                return multiKeyCursor;
            }

            final int resolvedKey = resolveKey(frameCursor, executionContext);
            if (mustUseBackup(frameCursor, resolvedKey == SymbolTable.VALUE_IS_NULL)) {
                frameCursor = Misc.free(frameCursor);
                return openBackupCursor(executionContext);
            }
            singleKeyCursor.resolveKey(resolvedKey);
            singleKeyCursor.of(frameCursor, executionContext);
            return singleKeyCursor;
        } catch (Throwable th) {
            Misc.free(frameCursor);
            throw th;
        }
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
        int configMaxRows = executionContext.getPageFrameMaxRows();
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
                    multiKeyPageFrameCursor.of(
                            frameCursor,
                            configMaxRows,
                            false,
                            executionContext.getMemoryTracker(),
                            executionContext.getCircuitBreaker()
                    );
                    return multiKeyPageFrameCursor;
                }
                resolveKeys(frameCursor, executionContext, multiKeyPageFrameCursor.multiKeys);
                // A suppressed backup is exactly what leaves this page-frame cursor reachable
                // for a null-capable key, so the promise is checked here too.
                checkHintPromise(frameCursor, multiKeyPageFrameCursor.multiKeys.contains(SymbolTable.VALUE_IS_NULL));
                // Always wire the frame cursor; callers may probe getSymbolTable()
                // before iteration. Empty multiKeys list yields no frames.
                multiKeyPageFrameCursor.of(
                        frameCursor,
                        configMaxRows,
                        false,
                        executionContext.getMemoryTracker(),
                        executionContext.getCircuitBreaker()
                );
                return multiKeyPageFrameCursor;
            }
            final int resolvedKey = resolveKey(frameCursor, executionContext);
            // See the multi-key branch above.
            checkHintPromise(frameCursor, resolvedKey == SymbolTable.VALUE_IS_NULL);
            singleKeyPageFrameCursor.resolvedKey = resolvedKey;
            singleKeyPageFrameCursor.of(
                    frameCursor,
                    configMaxRows,
                    descending,
                    executionContext.getMemoryTracker(),
                    executionContext.getCircuitBreaker()
            );
            return singleKeyPageFrameCursor;
        } catch (Throwable th) {
            Misc.free(frameCursor);
            throw th;
        }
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
        final int own = latestBy && multiKeyCursor != null ? SCAN_DIRECTION_OTHER : SCAN_DIRECTION_FORWARD;
        if (backup == null || backup.getScanDirection() == own) {
            return own;
        }
        // The backup may order rows differently -- FilterOnValues drains its per-key cursors
        // one after another when its index order reads key by key, which is not row-id order -- and the
        // generator elides an ORDER BY ts on whatever we answer here, before either delegate
        // runs. Advertise no ordering rather than the one only half of the pair keeps.
        return SCAN_DIRECTION_OTHER;
    }

    // Outside LATEST ON the cursor reads ascending frames in row id order. When an open selects the backup instead, the
    // export reads the backup's rows, so the backup must answer for them as well.
    @Override
    public boolean hasTableScanTimestamp() {
        final int timestampIndex = metadata.getTimestampIndex();
        return !latestBy
                && timestampIndex > -1
                && columnIndexes.getQuick(timestampIndex) == dfcFactory.getTableDescriptor().getTimestampIndex()
                && (backup == null || backup.hasTableScanTimestamp());
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    /**
     * Whether the page frames serve a backward scan, which a negative limit drives: only a single-key scan has one,
     * so the legacy planner sends the negative limits of a multi-key scan to the serial path. Only the legacy planner
     * asks, and only a factory that {@link #supportsPageFrameCursor() supports page frames}; this goes with the
     * io.questdb.legacy package.
     */
    public boolean supportsNegativeLimitPageFrame() {
        assert supportsPageFrameCursor();
        return supportsReversePageFrameCursor();
    }

    @Override
    public boolean supportsPageFrameCursor() {
        // A backup means this factory may serve the query from a plan that exposes no page
        // frames -- none of the index-scan factories do -- and the answer is baked at compile
        // time, before we know which one will run. Say no for both.
        return backup == null && (singleKeyPageFrameCursor != null || multiKeyPageFrameCursor != null);
    }

    @Override
    public boolean supportsReversePageFrameCursor() {
        return supportsPageFrameCursor() && singleKeyPageFrameCursor != null;
    }

    /**
     * Only the multi-key (IN-list) merge materializes covered columns eagerly into the
     * frame buffers, so its raw page addresses are directly readable. Single-key
     * ({@code sym = 'x'}) frame production is metadata-only — the covered columns are
     * decoded on the async reduce workers and the raw addresses are placeholders — so a
     * raw page-frame reader (the DIRECT_PAGE_FRAME parquet export, QWP egress) would ship
     * all-null covered columns. Reporting false routes those readers through the row-wise
     * cursor path, which reads the covered columns the same way the query path does.
     */
    @Override
    public boolean producesMaterializedPageFrames() {
        return backup == null && multiKeyPageFrameCursor != null;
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
        // The decode strategy is intentionally derivable from the filter shape below rather than
        // emitted as a separate attr (which would churn every covering-plan golden test): a single
        // equality ("sym = 'x'") is produced metadata-only at frame production and decoded in
        // parallel on the reduce workers, whereas an IN-list ("sym IN (...)") is decoded eagerly via
        // the multi-key merge. The parallelism itself surfaces on the parent async operator's plan.
        if (patternKeys != null) {
            sink.attr("filter").putColumnName(keyQueryPosition).val(" matches pattern");
        } else if (keyValueFuncs != null) {
            sink.attr("filter").putColumnName(keyQueryPosition).val(" IN ").val(keyValueFuncs);
        } else {
            sink.attr("filter").putColumnName(keyQueryPosition).val('=').val(symbolFunction);
        }
    }

    public static int[] buildRequiredIncludeIndices(int[] queryColToIncludeIdx) {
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
            long timestampHi,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final SourceRowCursor sourceCursor = indexReader.getSourceRowCursor(
                key,
                requiredIncludeIndices,
                timestampLo,
                timestampHi,
                circuitBreaker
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

    private RecordCursor openBackupCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor cursor = backup.getCursor(executionContext);
        return backupCursorWrapper != null ? backupCursorWrapper.of(cursor) : cursor;
    }

    private static final class NoRandomAccessBackupCursor implements NoRandomAccessRecordCursor {
        private RecordCursor delegate;

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            delegate.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void cancelTailWindow() {
            delegate.cancelTailWindow();
        }

        @Override
        public void close() {
            delegate = Misc.free(delegate);
        }

        @Override
        public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
            delegate.collectFrameMemoryPools(out);
        }

        @Override
        public void expectLastRows(long rowCount) {
            delegate.expectLastRows(rowCount);
        }

        @Override
        public void expectLimitedIteration() {
            delegate.expectLimitedIteration();
        }

        @Override
        public Record getRecord() {
            return delegate.getRecord();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return delegate.getSymbolTable(columnIndex);
        }

        @Override
        public long getTailWindowOriginalSize() {
            return delegate.getTailWindowOriginalSize();
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public boolean isKnownEmpty() {
            return delegate.isKnownEmpty();
        }

        @Override
        public boolean isSizeCheap() {
            return delegate.isSizeCheap();
        }

        @Override
        public boolean isUsingIndex() {
            return delegate.isUsingIndex();
        }

        @Override
        public void longTopK(DirectLongLongSortedList list, int columnIndex) {
            delegate.longTopK(list, columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return delegate.newSymbolTable(columnIndex);
        }

        RecordCursor of(RecordCursor delegate) {
            this.delegate = delegate;
            return this;
        }

        @Override
        public long preComputedStateSize() {
            return delegate.preComputedStateSize();
        }

        @Override
        public long remainingMasterRowCount() {
            return delegate.remainingMasterRowCount();
        }

        @Override
        public long resolveBaseRowId(long rowId) {
            return delegate.resolveBaseRowId(rowId);
        }

        @Override
        public void resumeTimer() {
            delegate.resumeTimer();
        }

        @Override
        public void setDeliveryBlocked(boolean blocked) {
            delegate.setDeliveryBlocked(blocked);
        }

        @Override
        public void setDeliveryPaused(boolean paused) {
            delegate.setDeliveryPaused(paused);
        }

        @Override
        public void setParentUsedColumns(@Nullable IntHashSet columnIndexes) {
            delegate.setParentUsedColumns(columnIndexes);
        }

        @Override
        public void setParquetDecodeHint(ParquetDecodeHint hint) {
            delegate.setParquetDecodeHint(hint);
        }

        @Override
        public void setRecordAtRows(@Nullable RowIdSource source) {
            delegate.setRecordAtRows(source);
        }

        @Override
        public long size() {
            return delegate.size();
        }

        @Override
        public long sizeEstimate() {
            return delegate.sizeEstimate();
        }

        @Override
        public long sizeUpperBound() {
            return delegate.sizeUpperBound();
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            delegate.skipRows(rowCount, maxRowsAfterSkip);
        }

        @Override
        public void suspendTimer() {
            delegate.suspendTimer();
        }

        @Override
        public void toTop() {
            delegate.toTop();
        }
    }

    private static abstract class CoveringCursor implements RecordCursor {
        protected final IntList columnIndexes;
        protected final CoveringRecord coveringRecord;
        protected final int indexColumnIndex;
        protected final boolean latestBy;
        // this cursor owns the "init()" and "cursorClosed()" lifecycle of latestByFilter
        protected final Function latestByFilter;
        protected final int[] requiredIncludeIndices;
        protected final SymbolTable[] symTablesCache;
        protected final int[] symbolIncludeCols;
        protected SqlExecutionCircuitBreaker circuitBreaker;
        // Native and Delta cursors stay on separate fields and call sites, so each site
        // keeps a single receiver type and the JIT inlines the row loop.
        protected CoveringRowCursor currentRowCursor;
        protected SourceRowCursor currentSourceCursor;
        protected PartitionFrameCursor frameCursor;
        protected TableReader tableReader;

        CoveringCursor(int indexColumnIndex, int[] queryColToIncludeIdx,
                       int[] requiredIncludeIndices, int[] symbolIncludeCols, IntList columnIndexes,
                       boolean latestBy, @Nullable Function latestByFilter, RecordMetadata metadata) {
            this.indexColumnIndex = indexColumnIndex;
            this.coveringRecord = new CoveringRecord(queryColToIncludeIdx, metadata);
            this.requiredIncludeIndices = requiredIncludeIndices;
            this.symbolIncludeCols = symbolIncludeCols;
            this.symTablesCache = symbolIncludeCols != null ? new SymbolTable[queryColToIncludeIdx.length] : null;
            this.columnIndexes = columnIndexes;
            this.latestBy = latestBy;
            this.latestByFilter = latestByFilter;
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
            final boolean isOpen = frameCursor != null;
            freeCurrentCursors();
            frameCursor = Misc.free(frameCursor);
            if (isOpen) {
                CairoException.rethrowCleanupFailure(Function.cursorClosedBestEffort(null, latestByFilter));
            }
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
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException("CoveringIndex does not support random access");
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
                            timestampHi,
                            circuitBreaker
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
                            timestampHi,
                            circuitBreaker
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

        void of(PartitionFrameCursor frameCursor, SqlExecutionContext executionContext) throws SqlException {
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
            circuitBreaker = executionContext.getCircuitBreaker();
            if (latestByFilter != null) {
                latestByFilter.init(this, executionContext);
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
                    frame.getTimestampHi(),
                    circuitBreaker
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
        private static final int INITIAL_CAPACITY = 4096;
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
        private static int maxRowsPerFrameOverride = -1;
        protected int maxRowsPerFrame;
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
        protected SqlExecutionCircuitBreaker circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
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
            framePostingReader = null;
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
            // Resuming a multi-chunk partition on the cheap O(genCount) path:
            // chunk 0 already opened the reader, extended valueMem, opened the
            // required sidecars, and primed genLookup/sidecarPrefixSum. Skip
            // openOrContinueCoveringCursor() so a concurrent write cannot fire
            // reloadConditionally() and invalidate the primed cache mid-partition
            // before freezeCoveredReaders() freezes the reader.
            if (cheapEligible
                    && cheapChunkActive
                    && pendingSymbolKey == rawSymbolKey
                    && pendingPartitionIndex == partitionIndex) {
                final AbstractPostingIndexReader reader = (AbstractPostingIndexReader) framePostingReader;
                final PageFrame cheap;
                try {
                    cheap = fillFrameForKeyCheap(reader, rawSymbolKey, partitionIndex, rowLo, rowHi, rowCap);
                } catch (Throwable t) {
                    closePendingCursor();
                    throw t;
                }
                if (cheap != SENTINEL_FALLBACK) {
                    return cheap;
                }
                clearCheapChunkState();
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
         */
        protected PageFrame finalizeFrame(
                int count,
                int partitionIndex,
                int rawSymbolKey,
                long rowLo,
                long rowHi,
                boolean materialized
        ) {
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
                    timestampHi,
                    circuitBreaker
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

        void of(
                PartitionFrameCursor frameCursor,
                int configMaxRows,
                boolean descending,
                MemoryTracker memoryTracker,
                SqlExecutionCircuitBreaker circuitBreaker
        ) {
            closePendingCursor();
            resetIterationState();
            // A factory can reuse this cursor for another execution. Release any prior
            // execution's frames against the tracker that paid for them before binding
            // the new execution's tracker.
            freeBuffers();
            this.circuitBreaker = circuitBreaker != null ? circuitBreaker : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            this.memoryTracker = memoryTracker;
            this.frameCursor = frameCursor;
            this.tableReader = frameCursor.getTableReader();
            this.maxRowsPerFrame = maxRowsPerFrameOverride >= 0 ? maxRowsPerFrameOverride : configMaxRows;
            this.descending = descending;
            this.isExhausted = false;
            columnMapping.clear();
            for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                columnMapping.addColumn(columnIndexes.getQuick(i), columnIndexes.getQuick(i), columnIndexes.getQuick(i));
            }
        }

        abstract void resetIterationState();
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
    public static final class CoveringRecord implements Record {
        private final Long256Impl long256A = new Long256Impl();
        private final Long256Impl long256B = new Long256Impl();
        private final RecordMetadata metadata;
        private final int[] queryColToIncludeIdx;
        private CoveringRow cursor;
        private SymbolTable[] includeSymbolTables;
        private long rowId;
        private int symbolKey;
        private SymbolTable symbolTable;

        public CoveringRecord(int[] queryColToIncludeIdx, RecordMetadata metadata) {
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

        public void of(CoveringRow cursor, int rawSymbolKey, long baseRowId) {
            this.cursor = cursor;
            this.symbolKey = rawSymbolKey;
            this.rowId = baseRowId;
        }

        void of(CoveringRow cursor) {
            this.cursor = cursor;
        }

        public void setIncludeSymbolTables(SymbolTable[] tables) {
            this.includeSymbolTables = tables;
        }

        void setRowId(long rowId) {
            this.rowId = rowId;
        }

        void setSymbolKey(int key) {
            this.symbolKey = key;
        }

        public void setSymbolTable(SymbolTable symbolTable) {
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
                               boolean latestBy, @Nullable Function latestByFilter, RecordMetadata metadata, MergeObserver mergeObserver) {
            super(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, symbolIncludeCols, columnIndexes, latestBy, latestByFilter, metadata);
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
                        frame.getTimestampHi(),
                        circuitBreaker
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

        @Override
        public void close() {
            closeMergeCursors();
            super.close();
        }

        @Override
        @Nullable
        PageFrame nextImpl() {
            if (multiKeys.size() == 0) {
                isExhausted = true;
                return null;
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
            final int n = multiKeys.size();
            if (indexKeys == null || indexKeys.length < n) {
                indexKeys = new int[n];
            }
            for (int i = 0; i < n; i++) {
                indexKeys[i] = TableUtils.toIndexKey(multiKeys.getQuick(i));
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
                    partFrame.getTimestampHi(),
                    circuitBreaker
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
                                boolean latestBy, @Nullable Function latestByFilter, RecordMetadata metadata) {
            super(indexColumnIndex, queryColToIncludeIdx, requiredIncludeIndices, symbolIncludeCols, columnIndexes, latestBy, latestByFilter, metadata);
            this.symbolKey = SymbolTable.VALUE_NOT_FOUND;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (frameCursor == null || symbolKey == SymbolTable.VALUE_NOT_FOUND) {
                return;
            }
            if (latestBy) {
                if (circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                }
                if (hasNextLatestBy()) {
                    counter.inc();
                }
                return;
            }
            if (currentRowCursor != null) {
                while (currentRowCursor.hasNext()) {
                    currentRowCursor.next();
                    counter.inc();
                    if (circuitBreaker != null) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                    }
                }
                currentRowCursor = Misc.free(currentRowCursor);
            }
            if (currentSourceCursor != null) {
                while (currentSourceCursor.hasNext()) {
                    currentSourceCursor.nextOrdinal();
                    counter.inc();
                    if (circuitBreaker != null) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                    }
                }
                currentSourceCursor = Misc.free(currentSourceCursor);
            }
            final int key = TableUtils.toIndexKey(symbolKey);
            PartitionFrame frame;
            while ((frame = frameCursor.next()) != null) {
                if (circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                }
                counter.add(countFrame(frame, key, circuitBreaker));
            }
        }

        @Override
        public boolean isSizeCheap() {
            return tableReader == null || !tableReader.hasAnyDelta();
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
         * <p>
         * Tables with cold Delta partitions return {@code -1} so {@code size()} never opens
         * Delta partitions or decodes inexact dedup windows without a circuit breaker; callers
         * that genuinely need the count fall through to {@link #calculateSize}.
         */
        @Override
        public long size() {
            if (frameCursor == null || latestBy || symbolKey == SymbolTable.VALUE_NOT_FOUND
                    || tableReader == null || tableReader.hasAnyDelta()) {
                return -1;
            }
            final int key = TableUtils.toIndexKey(symbolKey);
            long total = 0;
            frameCursor.toTop();
            try {
                PartitionFrame frame;
                while ((frame = frameCursor.next()) != null) {
                    total += countFrame(frame, key, null);
                }
            } finally {
                frameCursor.toTop();
            }
            return total;
        }

        private long countFrame(PartitionFrame frame, int key, @Nullable SqlExecutionCircuitBreaker cb) {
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
                    return c;
                }
                // else: genuinely MIXED gen (rare) -> fall through to the traverse below.
            }
            // Non-posting / null reader (empty -> 0), a MIXED gen, or a Delta reader: fall back
            // to the cursor traverse for THIS frame, correctness-equivalent to the metadata count.
            long count = 0;
            try (CoveringIndexCursor rc = openTimestampBoundedCursor(
                    reader,
                    key,
                    rowLo,
                    rowHi - 1,
                    null,
                    frame.getTimestampLo(),
                    frame.getTimestampHi(),
                    cb
            )) {
                if (rc instanceof SourceRowCursor sourceCursor) {
                    while (sourceCursor.hasNext()) {
                        sourceCursor.nextOrdinal();
                        count++;
                        if (cb != null) {
                            cb.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                        }
                    }
                } else if (rc instanceof CoveringRowCursor crc) {
                    while (crc.hasNext()) {
                        crc.next();
                        count++;
                        if (cb != null) {
                            cb.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                        }
                    }
                }
            }
            return count;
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
        int resolvedKey;
        // Backward-scan state: the partition currently being drained from its
        // high row-range downward, and the exclusive upper bound of the next
        // sub-frame to emit. descPartitionIndex < 0 means no partition is open.
        private int descPartitionIndex = -1;
        private long descPartitionLo;
        private long descSubHi;
        private long descTimestampHi;
        private long descTimestampLo;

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
            // If a previous fillFrameForKey left this (key, partition) mid-drain,
            // resume it before advancing the partition iterator. Two resume shapes:
            // the cheap O(genCount) path (cheapChunkActive, no parked cursor) and the
            // MIXED/fallback traverse (pendingCursor parked). For the parked-cursor
            // shape the row range is unused (the cursor owns it); for the cheap shape
            // fillFrameForKey resumes directly on the already-prepared framePostingReader
            // using the stored rowLo/clamp (pass cheapRowLo for selectKthMatch).
            if (cheapChunkActive || pendingCursor != null) {
                final long resumeRowLo = cheapChunkActive ? cheapRowLo : 0L;
                PageFrame result = fillFrameForKey(
                        pendingSymbolKey,
                        pendingPartitionIndex,
                        resumeRowLo,
                        resumeRowLo,
                        pendingTimestampLo,
                        pendingTimestampHi,
                        maxRowsPerFrame,
                        true
                );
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
        }

        /**
         * Backward scan for a negative LIMIT. The partition frame cursor was
         * opened ORDER_DESC, so it yields partitions from latest to earliest.
         * Within each partition we split the row range [partitionLo,
         * partitionHi) into sub-frames at most {@code maxRowsPerFrame} rows
         * wide and emit the highest sub-frame first. Each sub-frame is read
         * forward (ascending row ids), so rows stay ascending WITHIN a frame
         * while the frames themselves arrive in descending order -- exactly
         * what {@link AsyncFilteredNegativeLimitRecordCursor} expects from a
         * forward-scan-direction base. Because a sub-frame is at most
         * maxRowsPerFrame row ids wide it holds at most that many matching
         * rows, so a single fill (rowCap = MAX_VALUE) never parks a cursor.
         */
        @Nullable
        private PageFrame nextImplDescending() {
            while (true) {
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
                descPartitionIndex = partFrame.getPartitionIndex();
                descPartitionLo = partFrame.getRowLo();
                descSubHi = partFrame.getRowHi();
                descTimestampHi = partFrame.getTimestampHi();
                descTimestampLo = partFrame.getTimestampLo();
            }
        }
    }
}
