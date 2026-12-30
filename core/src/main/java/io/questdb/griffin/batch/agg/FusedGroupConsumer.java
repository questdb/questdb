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

package io.questdb.griffin.batch.agg;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.griffin.batch.kernel.NativeOrderBy;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSort;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Narrow per-partition fused consumer attached to a {@link HashGroups} execution: either a bounded Top-N sort
 * ({@link TopN}) or a single-layer unkeyed outer aggregate ({@link OuterAgg}). Each merged partition is streamed
 * straight into the consumer and destroyed immediately without retaining partitions or running {@link HashGroupsReader}.
 */
abstract sealed class FusedGroupConsumer implements QuietCloseable permits FusedGroupConsumer.TopN, FusedGroupConsumer.OuterAgg {
    final ObjList<@Nullable NativeDictionary> columnDictionaries;
    final GroupSpec innerSpec;

    private FusedGroupConsumer(GroupSpec innerSpec) {
        this.innerSpec = innerSpec;
        final int colCount = innerSpec.getMetadata().getColumnCount();
        this.columnDictionaries = new ObjList<>(colCount);
        columnDictionaries.setPos(colCount);
    }

    final void registerSymbolDictionary(int innerCol, @Nullable ExecutionMemory memory) {
        if (innerSpec.isPassThroughStaticSymbol(innerCol) && columnDictionaries.getQuick(innerCol) == null) {
            columnDictionaries.setQuick(innerCol, new NativeDictionary(memory));
        }
    }

    abstract long createOrRenew(long existingAddress, long innerSpecHandle, long allocator, int driverCount);

    void destroySpecs() {
    }

    abstract int getColumnCount();

    abstract @Nullable SymbolTable getSymbolTable(int columnIndex, GroupOutput innerOutput);

    abstract boolean isSpecFixed();

    abstract @Nullable SymbolTable newSymbolTable(int columnIndex, GroupOutput innerOutput);

    void onComplete(long groupingAddress) {
    }

    abstract void open(
            SymbolTableSource input,
            int driverCount,
            long expectedRows,
            @Nullable MemoryTracker tracker,
            SqlExecutionContext context
    ) throws SqlException;

    abstract @Nullable Throwable release(@Nullable Throwable failure);

    long describeColumnDictionaries(SymbolTableSource input, @Nullable MemoryTracker tracker, long targetAddress) {
        final int colCount = columnDictionaries.size();
        for (int i = 0; i < colCount; i++) {
            final NativeDictionary dict = columnDictionaries.getQuick(i);
            long addr = 0;
            if (dict != null) {
                final SymbolTable table = input.getSymbolTable(innerSpec.getSymbolColumn(i));
                final StaticSymbolTable staticTable = table != null ? table.getStaticSymbolTable() : null;
                if (staticTable == null) {
                    throw CairoException.nonCritical()
                            .put("fused group consumer requires static symbol table at column ").put(i);
                }
                addr = dict.describe(staticTable, tracker);
            }
            Unsafe.putLong(targetAddress + (long) i * Long.BYTES, addr);
        }
        return targetAddress;
    }

    /**
     * Fused {@code HashGroups -> OrderBy(Top-N)} consumer.
     */
    static final class TopN extends FusedGroupConsumer {
        private final LimitBounds bounds;
        private final KeptBlock description;
        private final IntList outputColumns;
        private final IntList sortKeys;
        private long colDictsAddress;
        private long descAddress;
        private boolean isEmptyLimit;
        private long rowCount;

        TopN(
                GroupSpec innerSpec,
                IntList sortKeys,
                IntList outputColumns,
                LimitBounds bounds,
                @Nullable ExecutionMemory memory
        ) {
            super(innerSpec);
            this.sortKeys = sortKeys;
            this.outputColumns = outputColumns;
            this.bounds = bounds;
            this.description = new KeptBlock(memory);
            for (int i = 0, n = sortKeys.size(); i < n; i++) {
                registerSymbolDictionary(SortColumn.columnIndex(sortKeys.getQuick(i)), memory);
            }
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            description.destroy();
            failure = Misc.freeObjListBestEffort(failure, columnDictionaries);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, bounds));
        }

        @Override
        long createOrRenew(long existingAddress, long innerSpecHandle, long allocator, int driverCount) {
            final int innerColCount = columnDictionaries.size();
            if (existingAddress == 0) {
                return NativeGroups.createTopN(
                        innerSpecHandle,
                        descAddress,
                        colDictsAddress,
                        innerColCount,
                        allocator,
                        driverCount,
                        0,
                        0
                );
            }
            NativeGroups.renewTopN(existingAddress, driverCount, 0, descAddress, colDictsAddress, innerColCount);
            return existingAddress;
        }

        @Override
        int getColumnCount() {
            return outputColumns.size();
        }

        long getRowBound(long inputBound) {
            return bounds.getValues().getRowBound(inputBound);
        }

        long getRowCount() {
            return rowCount;
        }

        @Override
        @Nullable SymbolTable getSymbolTable(int columnIndex, GroupOutput innerOutput) {
            return innerOutput.getSymbolTable(outputColumns.getQuick(columnIndex));
        }

        boolean isEmptyLimit() {
            return isEmptyLimit;
        }

        @Override
        boolean isSpecFixed() {
            return true;
        }

        @Override
        @Nullable SymbolTable newSymbolTable(int columnIndex, GroupOutput innerOutput) {
            final int innerCol = outputColumns.getQuick(columnIndex);
            return innerSpec.getSymbolColumn(innerCol) >= 0 ? innerOutput.newSymbolTable(innerCol) : null;
        }

        @Override
        void onComplete(long groupingAddress) {
            rowCount = isEmptyLimit ? 0 : NativeGroups.topNRows(groupingAddress);
        }

        @Override
        void open(
                SymbolTableSource input,
                int driverCount,
                long expectedRows,
                @Nullable MemoryTracker tracker,
                SqlExecutionContext context
        ) throws SqlException {
            rowCount = 0;
            bounds.init(input, context);
            final LimitBounds.Values values = bounds.getValues();
            final long limit = values.getLimit();
            isEmptyLimit = limit == 0;
            final int keyCount = sortKeys.size();
            final int outCount = outputColumns.size();
            final int innerColCount = columnDictionaries.size();
            final long keysOff = NativeOrderBy.DESC_SIZE;
            final long keyDictsOff = keysOff + (long) keyCount * NativeSort.KEY_SIZE;
            final long colsOff = keyDictsOff + (long) keyCount * Long.BYTES;
            final long colDictsOff = colsOff + NativeColumns.columnsSize(outCount);
            final long totalSize = colDictsOff + (long) innerColCount * Long.BYTES;
            final long base = description.get(totalSize, tracker);
            descAddress = base;
            colDictsAddress = base + colDictsOff;
            describeColumnDictionaries(input, tracker, colDictsAddress);
            final RecordMetadata innerMeta = innerSpec.getMetadata();
            for (int i = 0; i < keyCount; i++) {
                final int encoded = sortKeys.getQuick(i);
                final int column = SortColumn.columnIndex(encoded);
                int keyFlags = 0;
                if (SortColumn.isDesc(encoded)) {
                    keyFlags |= NativeSort.KEY_IS_DESC;
                }
                if (SortColumn.hasNullOrder(encoded)) {
                    keyFlags |= NativeSort.KEY_HAS_NULL_ORDER | (SortColumn.isNullsFirst(encoded) ? NativeSort.KEY_IS_NULLS_FIRST : 0);
                }
                final long keyAddr = base + keysOff + (long) i * NativeSort.KEY_SIZE;
                Unsafe.putInt(keyAddr + NativeSort.KEY_COLUMN_OFFSET, column);
                Unsafe.putInt(keyAddr + NativeSort.KEY_TYPE_OFFSET, innerMeta.getColumnType(column));
                Unsafe.putInt(keyAddr + NativeSort.KEY_FLAGS_OFFSET, keyFlags);
                Unsafe.putInt(keyAddr + NativeSort.KEY_SYMBOL_COUNT_OFFSET, 0);
                final long dictAddr = ColumnType.isSymbol(innerMeta.getColumnType(column))
                        ? Unsafe.getLong(colDictsAddress + (long) column * Long.BYTES)
                        : 0L;
                Unsafe.putLong(base + keyDictsOff + (long) i * Long.BYTES, dictAddr);
            }
            NativeColumns.putValueColumns(base + colsOff, innerMeta, outputColumns);
            final int orderFlags = values.isFirstN() ? 0 : NativeOrderBy.FLAG_KEEPS_LAST;
            Unsafe.putLong(base + NativeOrderBy.DESC_KEYS_OFFSET, base + keysOff);
            Unsafe.putLong(base + NativeOrderBy.DESC_DICTIONARIES_OFFSET, base + keyDictsOff);
            Unsafe.putLong(base + NativeOrderBy.DESC_KEY_COUNT_OFFSET, keyCount);
            Unsafe.putLong(base + NativeOrderBy.DESC_COLUMNS_OFFSET, base + colsOff);
            Unsafe.putLong(base + NativeOrderBy.DESC_COLUMN_COUNT_OFFSET, outCount);
            Unsafe.putLong(base + NativeOrderBy.DESC_FLAGS_OFFSET, orderFlags);
            Unsafe.putLong(base + NativeOrderBy.DESC_LOCATOR_OFFSET_OFFSET, 0L);
            Unsafe.putLong(base + NativeOrderBy.DESC_LIMIT_OFFSET, limit);
            Unsafe.putLong(base + NativeOrderBy.DESC_SKIP_FIRST_OFFSET, values.getSkipFirst());
            Unsafe.putLong(base + NativeOrderBy.DESC_SKIP_LAST_OFFSET, values.getSkipLast());
            Unsafe.putLong(base + NativeOrderBy.DESC_DRIVERS_OFFSET, Math.max(driverCount, 1));
            Unsafe.putLong(base + NativeOrderBy.DESC_EXPECTED_ROWS_OFFSET, Math.max(expectedRows, 0L));
            Unsafe.putLong(base + NativeOrderBy.DESC_TIE_MASK_OFFSET, 0L);
            Unsafe.putLong(base + NativeOrderBy.DESC_SORTED_ORDERS_OFFSET, 0L);
        }

        void read(long groupingAddress, long from, int count, BatchView output, GroupOutput innerOutput) {
            final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            final long batchAddr = rows.getAddress();
            NativeGroups.topNRead(groupingAddress, from, count, batchAddr);
            final int emitted = NativeRowBatch.rowCount(batchAddr);
            output.setRowCount(emitted);
            if (emitted > 0) {
                for (int i = 0, n = outputColumns.size(); i < n; i++) {
                    final int innerCol = outputColumns.getQuick(i);
                    output.getColumn(i).ofDescriptor(
                            NativeRowBatch.column(batchAddr, i),
                            rows.allocation,
                            innerOutput.getSymbolTable(innerCol)
                    );
                }
            }
            output.clearRowIds();
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            description.release();
            descAddress = 0;
            colDictsAddress = 0;
            rowCount = 0;
            isEmptyLimit = false;
            failure = NativeDictionary.releaseAll(columnDictionaries, failure);
            return bounds.release(failure);
        }
    }

    /**
     * Fused {@code HashGroups -> single-layer unkeyed outer Aggregate} consumer.
     */
    static final class OuterAgg extends FusedGroupConsumer {
        private final IntList inputMap;
        private final boolean isOuterSpecFixed;
        private final KeptBlock mapAndDicts;
        private final ObjList<AggregateCall> outerCalls;
        private final GroupSpec outerSpec;
        private long colDictsAddress;
        private long inputMapAddress;
        private long outerSpecHandle;

        OuterAgg(
                GroupSpec innerSpec,
                GroupSpec outerSpec,
                ObjList<AggregateCall> outerCalls,
                IntList inputMap,
                @Nullable ExecutionMemory memory
        ) {
            super(innerSpec);
            this.outerSpec = outerSpec;
            this.outerCalls = outerCalls;
            this.isOuterSpecFixed = GroupSpec.hasFixedParams(outerCalls);
            this.inputMap = inputMap;
            this.mapAndDicts = new KeptBlock(memory);
            final IntList outerArgs = outerSpec.getArgumentColumns();
            for (int i = 0, n = outerArgs.size(); i < n; i++) {
                final int outerArg = outerArgs.getQuick(i);
                final int innerCol = inputMap.size() > 0 ? inputMap.getQuick(outerArg) : outerArg;
                registerSymbolDictionary(innerCol, memory);
            }
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            destroySpecs();
            mapAndDicts.destroy();
            failure = Misc.freeObjListBestEffort(failure, columnDictionaries);
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, outerCalls));
        }

        @Override
        long createOrRenew(long existingAddress, long innerSpecHandle, long allocator, int driverCount) {
            final int innerColCount = columnDictionaries.size();
            if (existingAddress == 0) {
                return NativeGroups.createOuterAgg(
                        innerSpecHandle,
                        outerSpecHandle,
                        inputMap.size() > 0 ? inputMapAddress : 0L,
                        inputMap.size(),
                        colDictsAddress,
                        innerColCount,
                        allocator,
                        driverCount,
                        0,
                        0
                );
            }
            NativeGroups.renewOuterAgg(existingAddress, driverCount, 0, colDictsAddress, innerColCount);
            return existingAddress;
        }

        @Override
        void destroySpecs() {
            if (outerSpecHandle != 0) {
                NativeGroups.destroySpec(outerSpecHandle);
                outerSpecHandle = 0;
            }
            for (int i = 0, n = outerCalls.size(); i < n; i++) {
                outerCalls.getQuick(i).release();
            }
        }

        @Override
        int getColumnCount() {
            return outerSpec.getMetadata().getColumnCount();
        }

        @Override
        @Nullable SymbolTable getSymbolTable(int columnIndex, GroupOutput innerOutput) {
            final int innerCol = resolveInnerSymbolColumn(columnIndex);
            return innerCol >= 0 ? innerOutput.getSymbolTable(innerCol) : null;
        }

        @Override
        boolean isSpecFixed() {
            return isOuterSpecFixed;
        }

        @Override
        @Nullable SymbolTable newSymbolTable(int columnIndex, GroupOutput innerOutput) {
            final int innerCol = resolveInnerSymbolColumn(columnIndex);
            return innerCol >= 0 && innerSpec.getSymbolColumn(innerCol) >= 0 ? innerOutput.newSymbolTable(innerCol) : null;
        }

        @Override
        void open(
                SymbolTableSource input,
                int driverCount,
                long expectedRows,
                @Nullable MemoryTracker tracker,
                SqlExecutionContext context
        ) throws SqlException {
            if (outerSpecHandle == 0) {
                outerSpecHandle = outerSpec.createNative(outerCalls, 0, context);
            }
            final int mapLen = inputMap.size();
            final long mapBytes = (((long) mapLen * Integer.BYTES) + 7L) & ~7L;
            final int innerColCount = columnDictionaries.size();
            final long totalSize = mapBytes + (long) innerColCount * Long.BYTES;
            final long base = totalSize > 0 ? mapAndDicts.get(totalSize, tracker) : 0L;
            inputMapAddress = base;
            for (int i = 0; i < mapLen; i++) {
                Unsafe.putInt(inputMapAddress + (long) i * Integer.BYTES, inputMap.getQuick(i));
            }
            colDictsAddress = innerColCount > 0 ? base + mapBytes : 0L;
            if (innerColCount > 0) {
                describeColumnDictionaries(input, tracker, colDictsAddress);
            }
        }

        void read(long groupingAddress, BatchView output, GroupOutput innerOutput) {
            final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            final long batchAddr = rows.getAddress();
            NativeGroups.outerRead(groupingAddress, batchAddr);
            final int emitted = NativeRowBatch.rowCount(batchAddr);
            output.setRowCount(emitted);
            if (emitted > 0) {
                for (int i = 0, n = outerSpec.getMetadata().getColumnCount(); i < n; i++) {
                    output.getColumn(i).ofDescriptor(
                            NativeRowBatch.column(batchAddr, i),
                            rows.allocation,
                            getSymbolTable(i, innerOutput)
                    );
                }
            }
            output.clearRowIds();
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            mapAndDicts.release();
            inputMapAddress = 0;
            colDictsAddress = 0;
            if (!isOuterSpecFixed) {
                destroySpecs();
            }
            return NativeDictionary.releaseAll(columnDictionaries, failure);
        }

        private int resolveInnerSymbolColumn(int outerColumnIndex) {
            final int outerSymCol = outerSpec.getSymbolColumn(outerColumnIndex);
            if (outerSymCol < 0) {
                return -1;
            }
            return inputMap.size() > 0 ? inputMap.getQuick(outerSymCol) : outerSymCol;
        }
    }
}
