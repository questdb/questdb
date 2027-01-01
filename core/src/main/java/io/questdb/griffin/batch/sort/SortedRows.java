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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverBatches;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.EmittedBatches;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.RowFetch;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeOrderBy;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSort;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.function.LongConsumer;

/**
 * The rows of an ORDER BY and its LIMIT, which the Rust engine keeps and orders, see {@link NativeOrderBy}: drivers push
 * their batches, the rounds of the drivers complete the order, and each thread that reads it has a {@link Reader}. Over
 * a scan that retains its rows a row keeps its locator in place of the columns that the scan locates, which a reader
 * fetches; every other column is copied, a RECORD by its number, see {@link KeptRecords}. The drivers of
 * {@link SortedInput} fill it, or {@link BatchSort} alone.
 */
final class SortedRows implements ExecutionMemory.Kept, PipelineSink, QuietCloseable {
    // those that fit where the description was
    private static final int LOCATOR_COUNT = (int) (NativeOrderBy.DESC_SIZE / Long.BYTES);
    // what a reader takes about
    private static final long READER_BYTES = 128 << 10;
    // matches Rust ROWS_PER_SYMBOL: hand over the reader's cached sorted order when unfiltered rows cover at least 4x symbols
    private static final long ROWS_PER_SYMBOL = 4;
    // by driver
    private final DriverBatches batches;
    private final @Nullable LimitBounds bounds;
    // the columns that no locator publishes in the open execution
    private final IntList copiedColumns = new IntList();
    // of the Rust operator, the keys, the addresses of their dictionaries and the columns
    private final KeptBlock description;
    // of the SYMBOL keys whose dictionary is there from the start, by key, null for any other
    private final ObjList<NativeDictionary> dictionaries;
    // reusable scratch buffers for copying SymbolMapReader's cached sorted key order during beginOrder()
    private final ObjList<DirectIntList> sortedKeys;
    // how the input comes by the first key
    private final PhysicalSortedInput.InputOrder inputOrder;
    private final IntList keys;
    // of the Rust operator, or null
    private final @Nullable ExecutionMemory memory;
    private final RecordMetadata metadata;
    // of the columns that are RECORDs, or null when none is
    private final @Nullable KeptRecords records;
    // the bytes of a row in a batch, or -1 when they vary
    private final long rowBytes;
    // the rows of the scan, or null where no execution can locate a column
    private final @Nullable RetainedRows scanRows;
    // the segment that puts the rows out, or null for another source
    private final @Nullable DriverSegment segment;
    private final PhysicalSortedInput.TieOrder ties;
    // scan column index for dynamic Top-K bar Parquet row-group pruning, or -1 when ineligible
    private final int topKScanColumn;
    private final int topKScanColumnType;
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    // the LIMIT of the open execution ends an input in the order of the first key
    private boolean canEndInput;
    // the test hook that takes the bytes of the copies, see BatchTestHooks#setRetainedCopyObserver
    private @Nullable LongConsumer copyObserver;
    // the most bytes of the frames that the scan keeps decoded for the readers
    private long decodedBytes;
    // a driver of the segment ended its input
    private volatile boolean hasEndedInput;
    // the rounds completed the order of the open execution
    private boolean isComplete;
    private @Nullable PlanAnalysis metrics;
    // the open execution reads its input, as its LIMIT keeps a row
    private int activeDrivers;
    private boolean needsInput;
    // the Rust operator, 0 until an execution has a row to keep; it goes on with the next one
    private long orderBy;
    // the operation that the rounds of the order work for, see PlanAnalysis#stepOf
    private Object owner;
    private long rowCount;
    private @Nullable MemoryTracker tracker;

    private SortedRows(RecordMetadata metadata, IntList keys, @Nullable LimitBounds bounds, PhysicalSortedInput.InputOrder inputOrder, PhysicalSortedInput.TieOrder ties,
                       @Nullable DriverSegment segment, int driverCount, @Nullable ExecutionMemory memory) {
        assert !ties.isMirrored() || bounds == null;
        this.metadata = metadata;
        this.keys = keys;
        this.inputOrder = inputOrder;
        this.dictionaries = new ObjList<>(keys.size());
        this.sortedKeys = new ObjList<>(keys.size());
        final IntHashSet keyColumns = new IntHashSet();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int column = keyColumn(i);
            keyColumns.add(column);
            final boolean isStaticSymbol = ColumnType.isSymbol(metadata.getColumnType(column)) && metadata.isSymbolTableStatic(column);
            dictionaries.add(isStaticSymbol ? new NativeDictionary(memory) : null);
            sortedKeys.add(isStaticSymbol ? new DirectIntList(0, MemoryTag.NATIVE_TREE_CHAIN, true) : null);
        }
        this.batches = new DriverBatches(metadata, keyColumns, driverCount, memory);
        // rows that come in an order of the first key are about in the places they leave in, or in those from the other end
        final boolean isScattered = bounds == null && inputOrder == PhysicalSortedInput.InputOrder.NONE && !ties.isMirrored();
        final IntHashSet toldColumns = toldColumns(metadata, keys, bounds, ties);
        final RetainedRows retained = segment != null
                ? segment.retainRows(keyColumns, isScattered ? RowRetention.Publishing.SORTED : RowRetention.Publishing.ANY_ORDER, toldColumns) : null;
        listCopiedColumns(retained);
        this.scanRows = hasLocatedColumns() ? retained : null;
        this.records = KeptRecords.of(metadata);
        this.segment = segment;
        this.ties = ties;
        this.rowBytes = BatchCopier.forExecution(metadata).fixedRowBytes();
        this.bounds = bounds;
        int pruneCol = -1;
        int pruneColType = ColumnType.UNDEFINED;
        if (bounds != null && keys.size() > 0 && segment != null && !ties.isMirrored()) {
            final int firstKeyCol = keyColumn(0);
            final int scanCol = segment.mapTopKPruneScanColumn(firstKeyCol);
            if (scanCol >= 0) {
                final int scanType = segment.getTopKPruneScanColumnType(scanCol);
                if (isTopKPrunableKey(metadata.getColumnType(firstKeyCol), scanType)) {
                    pruneCol = scanCol;
                    pruneColType = scanType;
                }
            }
        }
        this.topKScanColumn = pruneCol;
        this.topKScanColumnType = pruneColType;
        this.memory = memory;
        this.description = new KeptBlock(memory);
    }

    private static boolean isTopKPrunableKey(int keyType, int scanType) {
        final int keyTag = ColumnType.tagOf(keyType);
        final boolean isSupportedTag = switch (keyTag) {
            case ColumnType.LONG,
                 ColumnType.TIMESTAMP,
                 ColumnType.DATE,
                 ColumnType.INT,
                 ColumnType.SHORT,
                 ColumnType.BYTE,
                 ColumnType.IPv4,
                 ColumnType.FLOAT,
                 ColumnType.DOUBLE -> true;
            default -> false;
        };
        if (!isSupportedTag) {
            return false;
        }
        if (ColumnType.setDesignatedTimestampBit(keyType, false) == ColumnType.setDesignatedTimestampBit(scanType, false)) {
            return true;
        }
        final int scanTag = ColumnType.tagOf(scanType);
        return (scanTag == ColumnType.LONG && (keyTag == ColumnType.TIMESTAMP || keyTag == ColumnType.DATE))
                || ((scanTag == ColumnType.TIMESTAMP || scanTag == ColumnType.DATE) && keyTag == ColumnType.LONG);
    }

    /**
     * The rows of {@code metadata} that {@code driverCount} drivers push, by {@code keys}, see {@link SortColumn}, for an
     * execution of {@code scope}. {@code limit}: the LIMIT over them, or null. {@code inputOrder}: how the rows come by the
     * first key. {@code segment}: the segment that puts them out, whose scan keeps their rows where it can, or null.
     */
    static SortedRows of(ExecutionScope scope, RecordMetadata metadata, IntList keys, @Nullable LimitPlan limit, PhysicalSortedInput.InputOrder inputOrder,
                         PhysicalSortedInput.TieOrder ties, @Nullable DriverSegment segment, int driverCount) throws SqlException {
        final LimitBounds bounds = limit != null
                ? PhysicalLimit.bounds(limit, limit.getChild().getOutput(), scope.getFunctionInstantiator(), scope.getExecutionContext()) : null;
        try {
            return new SortedRows(metadata, keys, bounds, inputOrder, ties, segment, driverCount, scope.getMemory());
        } catch (Throwable th) {
            Misc.free(bounds, th);
            throw th;
        }
    }

    private static boolean isToldType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN,
                 ColumnType.BYTE,
                 ColumnType.SHORT,
                 ColumnType.CHAR,
                 ColumnType.INT,
                 ColumnType.LONG,
                 ColumnType.DATE,
                 ColumnType.TIMESTAMP,
                 ColumnType.IPv4,
                 ColumnType.GEOBYTE,
                 ColumnType.GEOSHORT,
                 ColumnType.GEOINT,
                 ColumnType.GEOLONG,
                 ColumnType.UUID,
                 ColumnType.LONG256,
                 ColumnType.DECIMAL8,
                 ColumnType.DECIMAL16,
                 ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128,
                 ColumnType.DECIMAL256 -> true;
            default -> false;
        };
    }

    /**
     * Returns the output column indices whose values Rust's fixed-size sort entries decode directly via
     * {@code Shape::told}, matching {@code SortKeys::value_key} and {@code Key::has_value}.
     */
    private static @Nullable IntHashSet toldColumns(RecordMetadata metadata, IntList keys, @Nullable LimitBounds bounds,
                                                    PhysicalSortedInput.TieOrder ties) {
        if (ties.isMirrored() || keys.size() == 0) {
            return null;
        }
        int keyBytes = ties.mask() != 0 || ties.hasRowIds() || bounds != null ? Long.BYTES : 0;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int column = SortColumn.columnIndex(keys.getQuick(i));
            final int type = metadata.getColumnType(column);
            final int tag = ColumnType.tagOf(type);
            if (tag == ColumnType.VARCHAR || tag == ColumnType.STRING) {
                return null;
            }
            if (tag == ColumnType.SYMBOL) {
                // Under a LIMIT, a growing or large symbol dictionary falls back to unranked variable entries.
                if (bounds != null) {
                    return null;
                }
                keyBytes += Integer.BYTES;
            } else {
                final int size = ColumnType.sizeOf(type);
                if (size <= 0) {
                    return null;
                }
                keyBytes += size;
            }
            if (keyBytes > 32) {
                return null;
            }
        }
        IntHashSet told = null;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int column = SortColumn.columnIndex(keys.getQuick(i));
            if (isToldType(metadata.getColumnType(column))) {
                if (told == null) {
                    told = new IntHashSet();
                }
                told.add(column);
            }
        }
        return told;
    }

    @Override
    public boolean canEndInput() {
        return canEndInput;
    }

    @Override
    public void close() {
        isComplete = false;
        Throwable failure = release(null);
        destroy();
        description.destroy();
        failure = Misc.freeBestEffort(failure, batches);
        failure = Misc.freeObjListBestEffort(failure, dictionaries);
        failure = Misc.freeObjListBestEffort(failure, sortedKeys);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, bounds));
    }

    @Override
    public int combine() {
        final int caller = analysis != null ? analysis.enter(owner) : 0;
        try {
            return nextRound();
        } finally {
            if (analysis != null) {
                analysis.leave(caller);
            }
        }
    }

    /**
     * Destroys what the Rust engine has of the rows.
     */
    @Override
    public void destroy() {
        if (orderBy != 0) {
            NativeOrderBy.destroy(orderBy);
            orderBy = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
    }

    @Override
    public boolean finish(int driver) {
        NativeOrderBy.finish(orderBy, driver);
        return true;
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_TREE_CHAIN;
    }

    @Override
    public boolean merge(int part, int driver) {
        final int caller = analysis != null ? analysis.enter(owner) : 0;
        try {
            if (isComplete) {
                assert scanRows != null;
                scanRows.free(part);
            } else {
                NativeOrderBy.merge(orderBy, part);
            }
        } finally {
            if (analysis != null) {
                analysis.leave(caller);
            }
        }
        return true;
    }

    @Override
    public boolean needsInput() {
        return needsInput;
    }

    @Override
    public boolean needsMorsel(int ordinal) {
        return NativeOrderBy.needs(orderBy, ordinal);
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        if (!add(driver, ordinal, batch)) {
            assert segment != null;
            if (!hasEndedInput) {
                synchronized (this) {
                    if (!hasEndedInput) {
                        hasEndedInput = true;
                        if (metrics != null) {
                            metrics.addMetric(PlanAnalysis.Metric.EARLY_STOPPED_SORTS, 1);
                        }
                    }
                }
            }
            segment.endInput(ordinal);
        }
    }

    @Override
    public void renew() {
        // the next execution renews the operator with its LIMIT; an order too large to stay is destroyed as a whole in ExecutionMemory
        isComplete = false;
    }

    private void complete() {
        isComplete = true;
        rowCount = NativeOrderBy.rowCount(orderBy);
        if (copyObserver != null) {
            copyObserver.accept(NativeOrderBy.textBytes(orderBy));
        }
        if (!hasLocatedColumns()) {
            return;
        }
        assert scanRows != null;
        if (!scanRows.isRepublishCheap() && rowCount > BatchRuntime.BATCH_ROW_COUNT) {
            // the order interleaves the frames of the scan, so each batch returns to the frames of those before it; the
            // frames kept decoded take at most half the memory the limit leaves
            decodedBytes = freeBytes() / 2;
            scanRows.revisit(decodedBytes);
        }
    }

    /**
     * Begins the order of the open execution, unless its LIMIT keeps no row.
     */
    private void beginOrder(SymbolTableSource input, long expectedRows, long rowBound) throws SqlException {
        long limit = -1;
        int flags = ties.hasRowIds() ? NativeOrderBy.FLAG_HAS_IDS : 0;
        if (hasLocatedColumns()) {
            flags |= NativeOrderBy.FLAG_HAS_LOCATOR;
        }
        final int drivers = activeDrivers;
        if (ties.isMirrored() && drivers == 1) {
            // the rows of one driver need no sort
            flags |= NativeOrderBy.FLAG_IS_REVERSED;
        }
        if (bounds != null) {
            bounds.evaluate();
            limit = bounds.getValues().getLimit();
            if (limit == 0) {
                return;
            }
            if (!bounds.getValues().isFirstN()) {
                flags |= NativeOrderBy.FLAG_KEEPS_LAST;
            } else if (inputOrder == PhysicalSortedInput.InputOrder.SORTED) {
                flags |= NativeOrderBy.FLAG_IS_PRESORTED;
                canEndInput = true;
            }
        }
        final long description = this.description.get(
                NativeOrderBy.DESC_SIZE
                        + (long) keys.size() * (NativeSort.KEY_SIZE + Long.BYTES + NativeOrderBy.SORTED_ORDER_SIZE)
                        + NativeColumns.columnsSize(metadata.getColumnCount()),
                tracker
        );
        try {
            boolean hasSortedOrder = false;
            for (int i = 0, n = keys.size(); i < n; i++) {
                describeKey(i, description + NativeOrderBy.DESC_SIZE + (long) i * NativeSort.KEY_SIZE);
                final NativeDictionary dictionary = dictionaries.getQuick(i);
                long address = 0;
                long orderKeysAddr = 0;
                long orderCount = 0;
                if (dictionary != null) {
                    final StaticSymbolTable symbols = input.getSymbolTable(keyColumn(i)).getStaticSymbolTable();
                    assert symbols != null;
                    address = dictionary.describe(symbols, tracker);
                    // beginOrder() runs serially on the query owner thread before drivers start,
                    // so reading the backing SymbolMapReader's cached sorted key order is safe even
                    // when symbols is a SymbolTableView from a parallel TableScan / IoTableScan.
                    final SymbolMapReader reader = symbols.getBackingSymbolMapReader();
                    final long rankRows = expectedRows > 0
                            ? expectedRows
                            : (reader != null && reader.hasSortedKeys() ? rowBound : -1);
                    if (reader != null && rankRows > 0) {
                        final int symbolCount = reader.getSymbolCount();
                        if (symbolCount > 0
                                && (long) symbolCount * ROWS_PER_SYMBOL <= rankRows
                                && (long) symbolCount * Integer.BYTES * 2L <= freeBytes()) {
                            final DirectIntList list = sortedKeys.getQuick(i);
                            list.setMemoryTracker(tracker);
                            list.clear();
                            list.setCapacity(symbolCount);
                            reader.copySortedKeysTo(list);
                            if (list.size() == symbolCount) {
                                orderKeysAddr = list.getAddress();
                                orderCount = symbolCount;
                                hasSortedOrder = true;
                            }
                        }
                    }
                }
                Unsafe.putLong(dictionaryAddress(i), address);
                final long orderAddr = sortedOrderAddress(i);
                Unsafe.putLong(orderAddr + NativeOrderBy.SORTED_ORDER_KEYS_OFFSET, orderKeysAddr);
                Unsafe.putLong(orderAddr + NativeOrderBy.SORTED_ORDER_COUNT_OFFSET, orderCount);
            }
            final int columnCount = copiedColumns.size();
            final long columns = sortedOrderAddress(keys.size());
            NativeColumns.putValueColumns(columns, metadata, copiedColumns);
            Unsafe.putLong(description + NativeOrderBy.DESC_KEYS_OFFSET, description + NativeOrderBy.DESC_SIZE);
            Unsafe.putLong(description + NativeOrderBy.DESC_DICTIONARIES_OFFSET, dictionaryAddress(0));
            Unsafe.putLong(description + NativeOrderBy.DESC_KEY_COUNT_OFFSET, keys.size());
            Unsafe.putLong(description + NativeOrderBy.DESC_COLUMNS_OFFSET, columns);
            Unsafe.putLong(description + NativeOrderBy.DESC_COLUMN_COUNT_OFFSET, columnCount);
            Unsafe.putLong(description + NativeOrderBy.DESC_FLAGS_OFFSET, flags);
            Unsafe.putLong(description + NativeOrderBy.DESC_LOCATOR_OFFSET_OFFSET, RetainedRows.LOCATOR_OFFSET);
            Unsafe.putLong(description + NativeOrderBy.DESC_LIMIT_OFFSET, limit);
            Unsafe.putLong(description + NativeOrderBy.DESC_SKIP_FIRST_OFFSET, bounds != null ? bounds.getValues().getSkipFirst() : 0);
            Unsafe.putLong(description + NativeOrderBy.DESC_SKIP_LAST_OFFSET, bounds != null ? bounds.getValues().getSkipLast() : 0);
            Unsafe.putLong(description + NativeOrderBy.DESC_DRIVERS_OFFSET, drivers);
            Unsafe.putLong(description + NativeOrderBy.DESC_EXPECTED_ROWS_OFFSET, Math.max(expectedRows, 0));
            Unsafe.putLong(description + NativeOrderBy.DESC_TIE_MASK_OFFSET, ties.mask());
            Unsafe.putLong(description + NativeOrderBy.DESC_SORTED_ORDERS_OFFSET, hasSortedOrder ? sortedOrderAddress(0) : 0L);
            if (orderBy == 0) {
                orderBy = NativeOrderBy.create(ExecutionMemory.allocator(memory, getMemoryTag(), tracker), description);
                if (memory != null) {
                    memory.add(this);
                }
            } else {
                NativeOrderBy.renew(orderBy, description);
            }
        } finally {
            releaseSortedKeys();
        }
        if (topKScanColumn >= 0 && limit > 0 && orderBy != 0 && segment != null) {
            segment.setTopKPruner(orderBy, topKScanColumn, topKScanColumnType);
        }
        needsInput = true;
    }

    private void describeKey(int key, long address) {
        final int encoded = keys.getQuick(key);
        int flags = 0;
        if (SortColumn.isDesc(encoded)) {
            flags |= NativeSort.KEY_IS_DESC;
        }
        if (SortColumn.hasNullOrder(encoded)) {
            flags |= NativeSort.KEY_HAS_NULL_ORDER | (SortColumn.isNullsFirst(encoded) ? NativeSort.KEY_IS_NULLS_FIRST : 0);
        }
        final int column = keyColumn(key);
        Unsafe.putInt(address + NativeSort.KEY_COLUMN_OFFSET, column);
        Unsafe.putInt(address + NativeSort.KEY_TYPE_OFFSET, metadata.getColumnType(column));
        Unsafe.putInt(address + NativeSort.KEY_FLAGS_OFFSET, flags);
        Unsafe.putInt(address + NativeSort.KEY_SYMBOL_COUNT_OFFSET, 0);
    }

    /**
     * The dictionary that has every symbol of the key, or 0 when no batch had one, as its values are all NULL. The
     * drivers of a dictionary that a cursor computes each copy the texts of the first symbols, up to the last they met.
     */
    private long dictionary(int key) {
        if (dictionaries.getQuick(key) != null) {
            return Unsafe.getLong(dictionaryAddress(key));
        }
        return batches.widestDictionary(keyColumn(key));
    }

    private long dictionaryAddress(int key) {
        return description.getAddress() + NativeOrderBy.DESC_SIZE + (long) keys.size() * NativeSort.KEY_SIZE + (long) key * Long.BYTES;
    }

    private long sortedOrderAddress(int key) {
        return dictionaryAddress(keys.size()) + (long) key * NativeOrderBy.SORTED_ORDER_SIZE;
    }

    private void releaseSortedKeys() {
        for (int i = 0, n = sortedKeys.size(); i < n; i++) {
            final DirectIntList list = sortedKeys.getQuick(i);
            if (list != null) {
                list.close();
                list.setMemoryTracker(null);
            }
        }
    }

    /**
     * The bytes that the memory limit of the query leaves, or {@code Long.MAX_VALUE} without one.
     */
    private long freeBytes() {
        return tracker != null ? Math.max(tracker.getAvailableBytes(), 0) : Long.MAX_VALUE;
    }

    /**
     * Plans the round in which the drivers free the rows of the scan that the LIMIT left out, once the order is complete:
     * returns the number of its parts, or 0 when the rows stay.
     */
    private int freeOthers() {
        if (bounds == null || rowCount > BatchRuntime.BATCH_ROW_COUNT || !hasLocatedColumns()) {
            return 0;
        }
        assert scanRows != null;
        final int parts = scanRows.getFreeTaskCount();
        if (parts > 0) {
            // no round of the order follows that reads the description
            final long locators = description.getAddress();
            for (long lo = 0; lo < rowCount; lo += LOCATOR_COUNT) {
                final int count = (int) Math.min(LOCATOR_COUNT, rowCount - lo);
                NativeOrderBy.readLocators(orderBy, lo, count, locators);
                for (int i = 0; i < count; i++) {
                    if (!scanRows.keep(Unsafe.getLong(locators + (long) i * Long.BYTES))) {
                        return 0;
                    }
                }
            }
        }
        return parts;
    }

    private boolean hasLocatedColumns() {
        return copiedColumns.size() < metadata.getColumnCount();
    }

    private int keyColumn(int key) {
        return SortColumn.columnIndex(keys.getQuick(key));
    }

    /**
     * Lists the columns that {@code scanRows}, or null, do not locate.
     */
    private void listCopiedColumns(@Nullable RetainedRows scanRows) {
        copiedColumns.clear();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (scanRows == null || !scanRows.isLocated(i)) {
                copiedColumns.add(i);
            }
        }
    }

    /**
     * Plans the next round of the drivers, and completes the order when none follows, see {@link PipelineSink#combine}.
     */
    private int nextRound() {
        if (segment != null && topKScanColumn >= 0) {
            segment.clearTopKPruner();
        }
        if (isComplete) {
            // the drivers freed the rows that the LIMIT left out
            return 0;
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(keyColumn(i)))) {
                Unsafe.putLong(dictionaryAddress(i), dictionary(i));
            }
        }
        final int parts = NativeOrderBy.nextRound(orderBy, dictionaryAddress(0), keys.size());
        if (parts == 0) {
            complete();
            return freeOthers();
        }
        return parts;
    }

    /**
     * Takes a batch of morsel {@code morsel} from the driver, whose morsels follow the order of the input: false when no
     * row after it can be among those the LIMIT keeps.
     */
    boolean add(int driver, long morsel, BatchView batch) {
        final NativeBatch described = batches.get(driver);
        final BatchView values = described.materialize(batch);
        final long columns = described.describe(values, 0);
        long ids = 0;
        long idBase = 0;
        if (batch.hasRowIds()) {
            ids = described.describeRowIds(batch, 0);
            idBase = batch.getRowIdBase();
        }
        final int progress;
        if (records != null) {
            synchronized (records) {
                records.append(values, columns);
                progress = NativeOrderBy.push(orderBy, driver, morsel, columns, metadata.getColumnCount(), batch.getRowCount(), ids, idBase);
            }
        } else {
            progress = NativeOrderBy.push(orderBy, driver, morsel, columns, metadata.getColumnCount(), batch.getRowCount(), ids, idBase);
        }
        if (progress == NativeRowBatch.PROGRESS_FAILED) {
            throw NativeExpressions.cellError(NativeOrderBy.failure(orderBy, driver));
        }
        return progress != NativeRowBatch.PROGRESS_DONE_EARLY;
    }

    /**
     * Opens the rows for an execution over {@code input}, which opened, as steps of {@code open}: the functions of the
     * LIMIT, whose values may wait. {@code expectedRows}: the rows of the input when it tells them, or -1. {@code owner}:
     * the operation that the rounds of the order work for.
     */
    void beginOpen(SymbolTableSource input, long expectedRows, Object owner, BatchOpen open) throws SqlException {
        beginOpen(input, expectedRows, expectedRows, owner, open);
    }

    void beginOpen(SymbolTableSource input, long expectedRows, long rowBound, Object owner, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        tracker = executionContext.getMemoryTracker();
        analysis = PlanAnalysis.of(executionContext);
        copyObserver = executionContext.getCairoEngine().getBatchTestHooks().getRetainedCopyObserver();
        this.owner = owner;
        canEndInput = hasEndedInput = isComplete = needsInput = false;
        metrics = PlanAnalysis.metricsOf(executionContext);
        rowCount = 0;
        decodedBytes = 0;
        activeDrivers = segment != null ? Math.min(batches.size(), Math.max(1, segment.getActiveDriverCount())) : 1;
        batches.open(tracker, activeDrivers);
        if (records != null) {
            records.open(tracker);
        }
        if (scanRows != null) {
            scanRows.open(executionContext);
            // the scan decided as it opened which columns it is best to copy
            listCopiedColumns(scanRows);
        }
        if (bounds != null) {
            bounds.initFunctions(input, executionContext);
            if (bounds.isWaiting()) {
                open.await(_ -> beginOrder(input, expectedRows, rowBound));
                return;
            }
        }
        beginOrder(input, expectedRows, rowBound);
    }

    /**
     * The rows that the drivers kept until their input ended, those of the order among them, once it is complete.
     */
    long getHeldRowCount() {
        return NativeOrderBy.heldRows(orderBy);
    }

    /**
     * The rows of the order at most, of an input of at most {@code inputBound} rows, or of any number when that is -1.
     */
    long getRowBound(long inputBound) {
        return bounds == null ? inputBound : bounds.getValues().getRowBound(inputBound);
    }

    /**
     * The rows of the order once {@link #combine} completed it.
     */
    long getRowCount() {
        return rowCount;
    }

    /**
     * Whether the memory limit leaves room for {@code readers} threads that read the order at once.
     */
    boolean hasRoomFor(int readers) {
        return (freeBytes() - decodedBytes) / readers >= READER_BYTES;
    }

    boolean isLimited() {
        return bounds != null;
    }

    /**
     * A reader for one thread at a time, which the rows outlive. {@code isKept}: whether its fetch stays for the next
     * execution.
     */
    Reader newReader(boolean isKept) {
        return new Reader(isKept);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (segment != null && topKScanColumn >= 0) {
            segment.clearTopKPruner();
        }
        metrics = null;
        if (memory == null || !isComplete || failure != null) {
            // the operator may have stopped half way
            destroy();
        } else if (orderBy != 0) {
            // drop stale drivers from prior executions before ExecutionMemory.end() budgets non-operators
            NativeOrderBy.trimIdle(orderBy);
        }
        description.release();
        failure = batches.release(failure);
        activeDrivers = 0;
        failure = NativeDictionary.releaseAll(dictionaries, failure);
        releaseSortedKeys();
        if (records != null) {
            failure = records.release(failure);
        }
        if (scanRows != null) {
            failure = scanRows.release(failure);
        }
        if (bounds != null) {
            failure = bounds.release(failure);
        }
        tracker = null;
        return failure;
    }

    /**
     * Returns the rows of the complete order in batches, whose rows take at most their share of the query's memory
     * limit. A batch refers to values of a varying size where the rows keep them.
     */
    final class Reader {
        private final EmittedBatches emission = new EmittedBatches();
        private final @Nullable RowFetch fetch;
        private final ColumnView locators = new ColumnView();
        // the last batch: its rows, and the bytes of the values that the read wrote
        private int batchRows;
        private long valueBytes;

        private Reader(boolean isKept) {
            this.fetch = scanRows != null ? scanRows.newFetch(true, isKept ? memory : null) : null;
        }

        /**
         * Sizes the batches after the last one by the bytes it took: {@code computedBytes} are those of the values that the
         * reader's consumer computed for its rows.
         */
        void measure(long computedBytes) {
            emission.measure(batchRows, valueBytes + computedBytes, hasLocatedColumns() ? fetch : null);
        }

        /**
         * Opens the reader for an execution. {@code computedRowBytes}: the bytes the consumer computes for a row in a
         * batch, or -1 when they vary.
         */
        void open(@Nullable MemoryTracker tracker, long computedRowBytes, @Nullable PlanAnalysis metrics) {
            emission.open(tracker, rowBytes >= 0 && computedRowBytes >= 0 ? rowBytes + computedRowBytes : -1, hasLocatedColumns() ? fetch : null, metrics);
        }

        /**
         * Writes the rows of the order from row {@code lo} on, those of a batch and at most those before {@code hi}, to
         * {@code output}, whose SYMBOL columns read the dictionaries of {@code symbols}, and returns their number. A fetch
         * may wait for a read of the scan, see {@link RowFetch#fetch}: the same call then goes on.
         */
        int read(long lo, long hi, BatchView output, SymbolTableSource symbols) {
            final int count = (int) Math.min(emission.getRows(), hi - lo);
            if (!hasLocatedColumns()) {
                readCopies(lo, count, output, symbols);
            } else {
                // a fetch that waited goes on with the same rows
                if (!fetch.isPending()) {
                    readCopies(lo, count, output, symbols);
                }
                fetch.fetch(output);
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    if (scanRows.isLocated(i)) {
                        fetch.publish(i, output.getColumn(i));
                        if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                            output.getColumn(i).setSymbolTable(symbols.getSymbolTable(i));
                        }
                    }
                }
            }
            output.setRowCount(count);
            valueBytes = output.getNativeOutputs(NativeOutputs.Kind.ROWS).getWrittenBytes();
            batchRows = count;
            return count;
        }

        /**
         * Reads the columns that the order copied, and has the fetch read the others.
         */
        private void readCopies(long lo, int count, BatchView output, SymbolTableSource symbols) {
            final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            outputs.setFixedSize(rowBytes >= 0);
            final long batch = outputs.getAddress();
            NativeOrderBy.read(orderBy, lo, count, batch);
            final int copiedCount = copiedColumns.size();
            for (int i = 0; i < copiedCount; i++) {
                final int column = copiedColumns.getQuick(i);
                output.getColumn(column).ofDescriptor(NativeRowBatch.column(batch, i), outputs.allocation,
                        ColumnType.isSymbol(metadata.getColumnType(column)) ? symbols.getSymbolTable(column) : null);
                if (records != null) {
                    records.publish(column, output.getColumn(column));
                }
            }
            if (hasLocatedColumns()) {
                locators.ofDescriptor(NativeRowBatch.column(batch, copiedCount), null, null);
                fetch.add(locators, 0, 0, count);
            }
        }
    }

}
