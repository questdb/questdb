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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Files;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

public class TouchTableFunctionFactory implements RecordFreeFunctionFactory {

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.STRING;
    }

    @Override
    public String getSignature() {
        return "touch(C)";
    }

    @Override
    public boolean isCursorArgumentReadAsPageFrames() {
        return true;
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
        final boolean hasFrames = recordCursorFactory instanceof BatchRecordCursorFactory batch
                ? batch.hasFrameRows()
                : recordCursorFactory != null && recordCursorFactory.supportsPageFrameCursor();
        if (!hasFrames) {
            throw SqlException.$(pos, "query does not support framing execution and cannot be pre-touched");
        }

        return new TouchTableFunc(function);
    }

    private static class TouchTableFunc extends StrFunction implements UnaryFunction, RecordFreeFunctionFactory.Text {
        private static final Log LOG = LogFactory.getLog(TouchTableFunc.class);

        private final Function arg;
        private final IntList frameColumns;
        private final StringSink result = new StringSink();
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
        private long dataPages;
        private long indexKeyPages;
        private long indexValuePages;
        private boolean isStateInherited;
        private boolean isStateShared;
        private boolean isTouched;
        private SqlExecutionContext sqlExecutionContext;

        public TouchTableFunc(Function arg) {
            this.arg = arg;
            if (arg.getRecordCursorFactory() instanceof BatchRecordCursorFactory batch) {
                final int n = batch.getMetadata().getColumnCount();
                frameColumns = new IntList(n);
                for (int i = 0; i < n; i++) {
                    frameColumns.add(batch.getProjectionColumn(i));
                }
            } else {
                frameColumns = null;
            }
            arg.markShareableWithWorkers();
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
            return getText(false);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return getText(true);
        }

        @Override
        public CharSequence getText(boolean secondary) {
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
            if (executionContext.isCursorRewind() && isTouched) {
                sqlExecutionContext = executionContext;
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

        private long touchMemory(long pageSize, long baseAddress, long memorySize) {
            if (baseAddress == 0) {
                return 0;
            }
            final long pageCount = (memorySize + pageSize - 1) / pageSize;

            for (long i = 0; i < pageCount; i++) {
                final byte v = Unsafe.getByte(baseAddress + i * pageSize);
                // Use the same blackhole as in async offload's column pre-touch.
                AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.add(v);
            }

            return pageCount;
        }

        private void touchFrames(PageFrameCursor pageFrameCursor, RecordMetadata metadata) {
            final long pageSize = Files.PAGE_SIZE;
            PageFrame frame;
            while ((frame = pageFrameCursor.next()) != null) {
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    final int columnIndex = frameColumns == null ? i : frameColumns.getQuick(i);

                    final long columnMemorySize = frame.getPageSize(columnIndex);
                    final long columnBaseAddress = frame.getPageAddress(columnIndex);
                    dataPages += touchMemory(pageSize, columnBaseAddress, columnMemorySize);

                    if (metadata.isColumnIndexed(i)) {
                        final IndexReader indexReader = frame.getIndexReader(columnIndex, IndexReader.DIR_BACKWARD);

                        final long keyBaseAddress = indexReader.getKeyBaseAddress();
                        final long keyMemorySize = indexReader.getKeyMemorySize();
                        indexKeyPages += touchMemory(pageSize, keyBaseAddress, keyMemorySize);

                        final long valueBaseAddress = indexReader.getValueBaseAddress();
                        final long valueMemorySize = indexReader.getValueMemorySize();
                        indexValuePages += touchMemory(pageSize, valueBaseAddress, valueMemorySize);
                    }
                }
            }
        }

        private void touchTable(SqlExecutionContext executionContext) {
            dataPages = 0;
            indexKeyPages = 0;
            indexValuePages = 0;
            // factory belongs to the function, do not close
            final RecordCursorFactory recordCursorFactory = arg.getRecordCursorFactory();
            try {
                if (recordCursorFactory instanceof BatchRecordCursorFactory batch) {
                    try (BatchExecution.Frames frames = batch.openFrames(executionContext)) {
                        touchFrames(frames.getPageFrameCursor(), batch.getMetadata());
                    }
                } else {
                    try (PageFrameCursor pageFrameCursor = recordCursorFactory.getPageFrameCursor(executionContext, ORDER_ASC)) {
                        touchFrames(pageFrameCursor, recordCursorFactory.getMetadata());
                    }
                }
            } catch (SqlException e) {
                // do not propagate
                LOG.error().$("cannot acquire page frame cursor: ").$((Sinkable) e).$();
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
