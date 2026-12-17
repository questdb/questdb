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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameTouch;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

public class TouchTableFunctionFactory implements FunctionFactory {

    @Override
    public String getSignature() {
        return "touch(C)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function function = args.get(0);
        final int pos = argPositions.get(0);

        // factory belongs to the function, do not close
        final RecordCursorFactory recordCursorFactory = function.getRecordCursorFactory();
        if (recordCursorFactory == null || !recordCursorFactory.supportsPageFrameCursor()) {
            throw SqlException.$(pos, "query does not support framing execution and cannot be pre-touched");
        }

        return new TouchTableFunc(function);
    }

    private static class TouchTableFunc extends StrFunction implements UnaryFunction {
        private final Function arg;
        private final IntIntHashMap parquetColumnIds = new IntIntHashMap();
        private final IntList parquetRowGroups = new IntList();
        private final StringSink result = new StringSink();
        private final IntHashSet selectedParquetColumns = new IntHashSet();
        // Exposes result as a stateless ASCII UTF-8 view so getVarcharA()/getVarcharB()
        // never allocate a second sink or touch StrFunction's utf8SinkA/utf8SinkB.
        private final Utf8Sequence utf8Result = new Utf8Sequence() {
            @Override
            public @NotNull CharSequence asAsciiCharSequence() {
                return result;
            }

            @Override
            public byte byteAt(int index) {
                return (byte) result.charAt(index);
            }

            @Override
            public boolean isAscii() {
                return true;
            }

            @Override
            public int size() {
                return result.length();
            }

            @Override
            public @NotNull String toString() {
                return result.toString();
            }
        };
        private boolean isStateInherited;
        private boolean isStateShared;
        private boolean isTouched;
        private DirectIntList parquetColumns;
        private SqlExecutionContext sqlExecutionContext;

        public TouchTableFunc(Function arg) {
            this.arg = arg;
            arg.markShareableWithWorkers();
        }

        @Override
        public void close() {
            parquetColumns = Misc.free(parquetColumns);
            UnaryFunction.super.close();
        }

        @Override
        public void cursorClosed() {
            sqlExecutionContext = null;
            UnaryFunction.super.cursorClosed();
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public String getName() {
            return "touch";
        }

        @Override
        public CharSequence getStrA(Record rec) {
            ensureTouched();
            return result;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            ensureTouched();
            return result;
        }

        @Override
        public int getStrLen(Record rec) {
            ensureTouched();
            return result.length();
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            ensureTouched();
            return utf8Result;
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            ensureTouched();
            return utf8Result;
        }

        @Override
        public int getVarcharSize(Record rec) {
            ensureTouched();
            return result.length();
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            UnaryFunction.super.init(symbolTableSource, executionContext);
            if (isStateInherited) {
                return;
            }
            sqlExecutionContext = executionContext;
            isStateShared = false;
            if (executionContext.getIntervalPlanGeneration() < 0) {
                // ExplainPlanFactory opens the base cursor with a negative intervalPlanGeneration.
                // Freeze an empty result so neither the owner nor worker clones touch pages when
                // EXPLAIN eagerly evaluates a subquery.
                result.clear();
                isTouched = true;
            } else {
                isTouched = false;
            }
        }

        @Override
        public boolean isThreadSafe() {
            // Single-threaded queries evaluate touchTable() lazily on the first row read.
            // Parallel operators clone this function (borrowing arg's factory) and call
            // offerStateTo() on the owner thread before workers start, materializing the
            // summary once and copying it into each worker's frozen result sink.
            return false;
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof TouchTableFunc thatF) {
                // Under ExplainPlanFactory (intervalPlanGeneration < 0), init() already froze an
                // empty result with isTouched = true, so ensureTouched() is a no-op and worker
                // clones inherit the empty result without touching pages.
                ensureTouched();
                thatF.result.clear();
                thatF.result.put(result);
                thatF.isTouched = true;
                thatF.isStateInherited = this.isStateShared = true;
            }
            UnaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            UnaryFunction.super.toPlan(sink);
            if (isStateShared) {
                sink.val(" [state-shared]");
            }
        }

        private void ensureTouched() {
            if (!isTouched) {
                assert sqlExecutionContext != null;
                touchTable(sqlExecutionContext);
                isTouched = true;
            }
        }

        private void prepareParquetColumns(PageFrameCursor cursor, ParquetDecoder decoder, DirectIntList columns) {
            columns.clear();
            parquetColumnIds.clear();
            selectedParquetColumns.clear();
            for (int i = 0, n = decoder.getColumnCount(); i < n; i++) {
                parquetColumnIds.put(decoder.getColumnId(i), i);
            }
            final ColumnMapping mapping = cursor.getColumnMapping();
            for (int i = 0, n = mapping.getColumnCount(); i < n; i++) {
                int column = parquetColumnIds.get(mapping.getWriterIndex(i));
                if (column < 0 && mapping.getOriginalWriterIndex(i) >= 0) {
                    column = parquetColumnIds.get(mapping.getOriginalWriterIndex(i));
                }
                if (column >= 0 && selectedParquetColumns.add(column)) {
                    columns.add(column);
                    columns.add(decoder.getColumnType(column));
                }
            }
        }

        private void touchTable(SqlExecutionContext executionContext) {
            long dataPages = 0;
            long indexKeyPages = 0;
            long indexValuePages = 0;
            final SqlExecutionCircuitBreaker circuitBreaker = executionContext.getCircuitBreaker();
            final MemoryTracker tracker = executionContext.getMemoryTracker();
            final long trackerAddr = tracker == null ? 0 : tracker.nativeAddress();
            // factory belongs to the function, do not close
            final RecordCursorFactory recordCursorFactory = arg.getRecordCursorFactory();
            parquetRowGroups.clear();
            ParquetDecoder activeParquetDecoder = null;
            int activeParquetPartition = -1;
            int previousRowGroup = -1;
            try (PageFrameCursor pageFrameCursor = recordCursorFactory.getPageFrameCursor(executionContext, ORDER_ASC)) {
                PageFrame frame;
                final RecordMetadata metadata = recordCursorFactory.getMetadata();
                while ((frame = pageFrameCursor.next()) != null) {
                    final boolean isParquet = frame.getFormat() == PartitionFormat.PARQUET;
                    if (activeParquetDecoder != null && (!isParquet || frame.getPartitionIndex() != activeParquetPartition)) {
                        dataPages += activeParquetDecoder.touchRowGroups(parquetColumns, parquetRowGroups, circuitBreaker, trackerAddr);
                        parquetRowGroups.clear();
                        activeParquetDecoder = null;
                        activeParquetPartition = -1;
                        previousRowGroup = -1;
                    }
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    if (isParquet) {
                        if (parquetColumns == null) {
                            parquetColumns = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT, true);
                        }
                        final ParquetDecoder decoder = frame.getParquetDecoder();
                        if (frame.getPartitionIndex() != activeParquetPartition) {
                            prepareParquetColumns(pageFrameCursor, decoder, parquetColumns);
                            activeParquetDecoder = decoder;
                            activeParquetPartition = frame.getPartitionIndex();
                            previousRowGroup = -1;
                        }
                        final int rowGroup = frame.getParquetRowGroup();
                        if (rowGroup != previousRowGroup) {
                            parquetRowGroups.add(rowGroup);
                            previousRowGroup = rowGroup;
                        }
                    }
                    for (int columnIndex = 0, sz = metadata.getColumnCount(); columnIndex < sz; columnIndex++) {
                        // Parquet frames have no native pages, but their bitmap indexes are local files.
                        if (!isParquet) {
                            final long columnMemorySize = frame.getPageSize(columnIndex);
                            final long columnBaseAddress = frame.getPageAddress(columnIndex);
                            dataPages += PageFrameTouch.touchMemory(columnBaseAddress, columnMemorySize, circuitBreaker);

                            dataPages += PageFrameTouch.touchMemory(frame.getAuxPageAddress(columnIndex), frame.getAuxPageSize(columnIndex), circuitBreaker);
                        }

                        if (metadata.isColumnIndexed(columnIndex)) {
                            final IndexReader indexReader = frame.getIndexReader(columnIndex, IndexReader.DIR_BACKWARD);

                            final long keyBaseAddress = indexReader.getKeyBaseAddress();
                            final long keyMemorySize = indexReader.getKeyMemorySize();
                            indexKeyPages += PageFrameTouch.touchMemory(keyBaseAddress, keyMemorySize, circuitBreaker);

                            final long valueBaseAddress = indexReader.getValueBaseAddress();
                            final long valueMemorySize = indexReader.getValueMemorySize();
                            indexValuePages += PageFrameTouch.touchMemory(valueBaseAddress, valueMemorySize, circuitBreaker);
                        }
                    }
                }
                if (activeParquetDecoder != null) {
                    dataPages += activeParquetDecoder.touchRowGroups(parquetColumns, parquetRowGroups, circuitBreaker, trackerAddr);
                }
            } catch (SqlException e) {
                throw CairoException.nonCritical().put("cannot acquire page frame cursor during TOUCH: ").put(e.getFlyweightMessage());
            } finally {
                parquetRowGroups.clear();
            }
            result.clear();
            result.put("{\"data_pages\": ")
                    .put(dataPages)
                    .put(", \"index_key_pages\":")
                    .put(indexKeyPages)
                    .put(", \"index_values_pages\": ")
                    .put(indexValuePages)
                    .put('}');
        }
    }
}
