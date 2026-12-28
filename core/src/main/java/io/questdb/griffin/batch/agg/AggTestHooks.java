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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Package-local test hooks for white-box aggregation verification without widening aggregate implementation visibility.
 */
public final class AggTestHooks {
    private AggTestHooks() {
    }

    @TestOnly
    public static AggregateCall newApproxPercentileCall(int argumentType, Function percentile, int percentilePosition, int precision, int position) {
        return new PercentileCall(AggregateLowering.Family.APPROX_PERCENTILE, argumentType, percentile, percentilePosition, precision, position);
    }

    @TestOnly
    public static void putEntries(ColumnBuffer values, int count, long entries) {
        final ColumnView view = new ColumnView();
        values.publish(view, null);
        final int type = values.getType();
        final int shift = AggregateArguments.shiftOf(type);
        final Utf8SplitString varchar = new Utf8SplitString();
        final BorrowedArray array = new BorrowedArray();
        for (int row = 0; row < count; row++) {
            AggregateArguments.putEntry(view, row, type, entries + ((long) row << shift), varchar, array);
        }
    }

    @TestOnly
    public static void verifyBatchRoundsEarlyEndAndLazyPart(SqlExecutionContext context) throws Exception {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("x", ColumnType.LONG));
        final AtomicInteger begunParts = new AtomicInteger();
        final AtomicInteger lastBegunPart = new AtomicInteger(-1);
        final RoundsKernel kernel = new RoundsKernel() {
            @Override
            public boolean canEndInput() {
                return true;
            }

            @Override
            public void close() {
            }

            @Override
            public int countParts() {
                return 2;
            }

            @Override
            public RecordMetadata getMetadata() {
                return meta;
            }

            @Override
            public boolean needsInput() {
                return true;
            }

            @Override
            public RoundsKernel.Driver newDriver() {
                return new RoundsKernel.Driver() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public void finish() {
                    }

                    @Override
                    public void merge(int part) {
                    }

                    @Override
                    public int push(BatchView batch, long token) {
                        return 42;
                    }
                };
            }

            @Override
            public RoundsKernel.Reader newReader() {
                return new RoundsKernel.Reader() {
                    @Override
                    public void begin(int part) {
                        begunParts.incrementAndGet();
                        lastBegunPart.set(part);
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public boolean next(BatchView output, ObjList<SymbolTable> symbols) {
                        output.setRowCount(1);
                        return false;
                    }
                };
            }

            @Override
            public int nextRound() {
                return 0;
            }

            @Override
            public void open(SymbolTableSource input, long inputSize, @Nullable DriverSegment segment, SqlExecutionContext ctx) {
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long rowBound() {
                return 2;
            }

            @Override
            public boolean waitsAtOpen() {
                return false;
            }
        };

        final BatchRounds rounds = new BatchRounds(kernel, null);
        final BatchView in = BatchView.ofBatches(1);
        final BatchView out = BatchView.ofBatches(1);
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                rounds.beginOpen(new SymbolTableSource() {
                    @Override
                    public SymbolTable getSymbolTable(int columnIndex) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public SymbolTable newSymbolTable(int columnIndex) {
                        throw new UnsupportedOperationException();
                    }
                }, -1, open);
                open.finish();
            }
            in.setRowCount(10);
            final BatchOperator.Progress exec = rounds.execute(in, out);
            if (exec != BatchOperator.Progress.INPUT_DONE) {
                throw new AssertionError("expected INPUT_DONE for non-zero end != Integer.MAX_VALUE, got " + exec);
            }
            final BatchOperator.Progress p0 = rounds.finish(out);
            if (p0 != BatchOperator.Progress.HAVE_MORE_OUTPUT || out.getRowCount() != 1) {
                throw new AssertionError("expected HAVE_MORE_OUTPUT on part 0, got " + p0);
            }
            if (begunParts.get() != 1 || lastBegunPart.get() != 0) {
                throw new AssertionError("reader.begin(1) called eagerly before returning part 0 batch [begun="
                        + begunParts.get() + ", last=" + lastBegunPart.get() + ']');
            }
            final BatchOperator.Progress p1 = rounds.finish(out);
            if (p1 != BatchOperator.Progress.FINISHED || begunParts.get() != 2 || lastBegunPart.get() != 1) {
                throw new AssertionError("expected lazy open of part 1 [progress=" + p1 + ", begun=" + begunParts.get() + ']');
            }
            CairoException.rethrowCleanupFailure(rounds.release(null));
        } finally {
            out.close();
            in.close();
            rounds.close();
        }
    }
}
