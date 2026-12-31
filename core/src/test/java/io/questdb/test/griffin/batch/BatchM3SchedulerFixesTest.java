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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.LateRows;
import io.questdb.griffin.batch.MemoryTurns;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentScheduler;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.datetime.millitime.MillisecondClockImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestMillisecondClock;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Regression suite covering batch runtime scheduling, morsel dispatch, single-thread fast-path deferral,
 * decode-page eviction, cleanup-failure folding, and cancellation polling.
 */
public class BatchM3SchedulerFixesTest extends AbstractCairoTest {

    @Test
    public void testBatchRuntimeToBatchesIsIntegralAndPutInts() throws Exception {
        final int batch = BatchRuntime.BATCH_ROW_COUNT;
        // Boundary and non-multiple rounding
        Assert.assertEquals(batch, BatchRuntime.toBatches(0L, batch, 65_536));
        Assert.assertEquals(batch, BatchRuntime.toBatches(-1L, batch, 65_536));
        Assert.assertEquals(batch, BatchRuntime.toBatches(Long.MIN_VALUE, batch, 65_536));
        Assert.assertEquals(batch, BatchRuntime.toBatches(1L, batch, 65_536));
        Assert.assertEquals(batch, BatchRuntime.toBatches(batch, batch, 65_536));
        Assert.assertEquals(2 * batch, BatchRuntime.toBatches(batch + 1L, batch, 65_536));
        Assert.assertEquals(65_536, BatchRuntime.toBatches(65_535L, batch, 65_536));
        Assert.assertEquals(65_536, BatchRuntime.toBatches(65_536L, batch, 65_536));
        // Overflow safety near Long.MAX_VALUE (where ceilDiv(rows, batch) * batch would overflow long)
        Assert.assertEquals(65_536, BatchRuntime.toBatches(Long.MAX_VALUE, batch, 65_536));
        Assert.assertEquals(65_536, BatchRuntime.toBatches(Long.MAX_VALUE - 1L, batch, 65_536));
        Assert.assertEquals(65_536, BatchRuntime.toBatches(Long.MAX_VALUE - batch + 1L, batch, 65_536));
        Assert.assertEquals(Integer.MAX_VALUE, BatchRuntime.toBatches(Long.MAX_VALUE, batch, Integer.MAX_VALUE));
        Assert.assertEquals(Integer.MAX_VALUE, BatchRuntime.toBatches(Integer.MAX_VALUE - 1L, batch, Integer.MAX_VALUE));
        // minRows > maxRows clamps to minRows
        Assert.assertEquals(4 * batch, BatchRuntime.toBatches(1L, 4 * batch, 2 * batch));
        Assert.assertEquals(4 * batch, BatchRuntime.toBatches(Long.MAX_VALUE, 4 * batch, 2 * batch));
        // minRows == 0 and non-multiple maxRows boundaries
        Assert.assertEquals(0, BatchRuntime.toBatches(0L, 0, 65_536));
        Assert.assertEquals(batch, BatchRuntime.toBatches(1L, 0, 65_536));
        Assert.assertEquals(100, BatchRuntime.toBatches(1L, 0, 100));
        Assert.assertEquals(0, BatchRuntime.toBatches(0L, 0, 0));
        Assert.assertEquals(batch + 500, BatchRuntime.toBatches(batch + 1L, batch, batch + 500));

        // isIntegral covers BYTE, SHORT, INT, LONG only
        Assert.assertTrue(BatchRuntime.isIntegral(ColumnType.BYTE));
        Assert.assertTrue(BatchRuntime.isIntegral(ColumnType.SHORT));
        Assert.assertTrue(BatchRuntime.isIntegral(ColumnType.INT));
        Assert.assertTrue(BatchRuntime.isIntegral(ColumnType.LONG));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.BOOLEAN));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.CHAR));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.FLOAT));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.DOUBLE));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.DATE));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.TIMESTAMP));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.TIMESTAMP_NANO));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.SYMBOL));
        Assert.assertFalse(BatchRuntime.isIntegral(ColumnType.VARCHAR));

        // putInts writes contiguous 32-bit ints and returns the end address
        assertMemoryLeak(() -> {
            final IntList values = new IntList();
            values.add(Integer.MIN_VALUE);
            values.add(-1);
            values.add(0);
            values.add(42);
            values.add(Integer.MAX_VALUE);
            final long bytes = (long) values.size() * Integer.BYTES;
            final long addr = Unsafe.malloc(bytes, MemoryTag.NATIVE_DEFAULT);
            try {
                final long end = BatchRuntime.putInts(addr, values);
                Assert.assertEquals(addr + bytes, end);
                for (int i = 0; i < values.size(); i++) {
                    Assert.assertEquals(values.getQuick(i), Unsafe.getInt(addr + (long) i * Integer.BYTES));
                }
                final IntList empty = new IntList();
                Assert.assertEquals(addr, BatchRuntime.putInts(addr, empty));
            } finally {
                Unsafe.free(addr, bytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Verifies that a single-frame table (33..2048 rows) with an array-computing projection (which triggers
     * {@code SlicedInput} slicing at {@code FIRST_BATCH_ROWS = 32} even without a memory limit) feeding
     * {@code LocalSinks} ({@code GROUP BY}, {@code ORDER BY}, {@code DISTINCT}) drains all slices without asserting
     * under {@code -ea} or dropping rows beyond the first slice under {@code -da}.
     */
    @Test(timeout = 60_000)
    public void testSingleFrameSlicedArrayProjectionDrainsAllSlicesIntoLocalSinks() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertMemoryLeak(() -> {
            for (int rowCount : new int[]{33, 256, 2_048}) {
                execute("DROP TABLE IF EXISTS sf");
                execute("CREATE TABLE sf AS (SELECT (x % 17)::INT k, x::DOUBLE v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY");

                final String[] queries = {
                        // Array projection feeding GROUP BY (LocalSinks)
                        "SELECT k, count(), sum(array_sum(a)) FROM (SELECT k, ARRAY[v, v + 1.0] a FROM sf) GROUP BY k ORDER BY k",
                        // Array projection feeding unkeyed GROUP BY (LocalSinks)
                        "SELECT count(), sum(array_sum(a)) FROM (SELECT ARRAY[v, v * 2.0] a FROM sf)",
                        // Array projection feeding ORDER BY (LocalSinks)
                        "SELECT k, array_sum(a) s FROM (SELECT k, ARRAY[v, v + 1.0] a FROM sf) ORDER BY s DESC LIMIT 40",
                        // Array projection feeding DISTINCT (LocalSinks)
                        "SELECT DISTINCT k, array_sum(a) s FROM (SELECT k, ARRAY[k::DOUBLE, (k + 1)::DOUBLE] a FROM sf) ORDER BY k, s",
                        // Non-local single-frame array projection
                        "SELECT k, array_sum(a) s FROM (SELECT k, ARRAY[v, v + 1.0] a FROM sf)",
                };

                final long[] counts = new long[17];
                final double[] sums = new double[17];
                for (int x = 1; x <= rowCount; x++) {
                    final int k = x % 17;
                    counts[k]++;
                    sums[k] += 2.0 * x + 1.0;
                }
                final StringSink expected = new StringSink();

                // Array projection feeding GROUP BY (LocalSinks)
                expected.put("k\tcount\tsum\n");
                for (int k = 0; k < 17; k++) {
                    if (counts[k] > 0) {
                        expected.put(k).put('\t').put(counts[k]).put('\t').put(sums[k]).put('\n');
                    }
                }
                TestUtils.assertEquals("rowCount=" + rowCount + " sql=" + queries[0], expected, rows(queries[0]));

                // Array projection feeding unkeyed GROUP BY (LocalSinks)
                expected.clear();
                expected.put("count\tsum\n")
                        .put(rowCount).put('\t')
                        .put(3.0 * rowCount * (rowCount + 1) / 2.0).put('\n');
                TestUtils.assertEquals("rowCount=" + rowCount + " sql=" + queries[1], expected, rows(queries[1]));

                // Array projection feeding ORDER BY (LocalSinks)
                expected.clear();
                expected.put("k\ts\n");
                for (int x = rowCount, lo = Math.max(1, rowCount - 39); x >= lo; x--) {
                    expected.put(x % 17).put('\t').put(2.0 * x + 1.0).put('\n');
                }
                TestUtils.assertEquals("rowCount=" + rowCount + " sql=" + queries[2], expected, rows(queries[2]));

                // Array projection feeding DISTINCT (LocalSinks)
                expected.clear();
                expected.put("k\ts\n");
                for (int k = 0; k < 17; k++) {
                    if (counts[k] > 0) {
                        expected.put(k).put('\t').put(2.0 * k + 1.0).put('\n');
                    }
                }
                TestUtils.assertEquals("rowCount=" + rowCount + " sql=" + queries[3], expected, rows(queries[3]));

                // Non-local single-frame array projection
                expected.clear();
                expected.put("k\ts\n");
                for (int x = 1; x <= rowCount; x++) {
                    expected.put(x % 17).put('\t').put(2.0 * x + 1.0).put('\n');
                }
                TestUtils.assertEquals("rowCount=" + rowCount + " sql=" + queries[4], expected, rows(queries[4]));
            }
        });
    }

    /**
     * Verifies that a single-frame table (500 rows) with a wide variable-width projection under a tight query memory
     * limit feeding {@code GROUP BY}, {@code ORDER BY}, and {@code DISTINCT} returns every row.
     */
    @Test(timeout = 60_000)
    public void testSingleFrameVarWidthProjectionUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sfw AS (SELECT (x % 13)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT k, count(), sum(length(s)) FROM (SELECT k, rpad('v' || v, 2048, 'a')::VARCHAR s FROM sfw) GROUP BY k ORDER BY k",
                    "SELECT k, length(s) l FROM (SELECT k, rpad('v' || v, 2048, 'a')::VARCHAR s FROM sfw) ORDER BY k, l LIMIT 50",
                    "SELECT DISTINCT k, length(s) l FROM (SELECT k, rpad('k' || k, 2048, 'b')::VARCHAR s FROM sfw) ORDER BY k, l",
            };
            final long[] counts = new long[13];
            for (int x = 1; x <= 500; x++) {
                counts[x % 13]++;
            }
            final String[] expected = new String[queries.length];
            final StringSink exp = new StringSink();
            exp.put("k\tcount\tsum\n");
            for (int k = 0; k < 13; k++) {
                exp.put(k).put('\t').put(counts[k]).put('\t').put(counts[k] * 2048L).put('\n');
            }
            expected[0] = exp.toString();

            exp.clear();
            exp.put("k\tl\n");
            for (int k = 0, emitted = 0; k < 13 && emitted < 50; k++) {
                for (long j = 0; j < counts[k] && emitted < 50; j++, emitted++) {
                    exp.put(k).put("\t2048\n");
                }
            }
            expected[1] = exp.toString();

            exp.clear();
            exp.put("k\tl\n");
            for (int k = 0; k < 13; k++) {
                exp.put(k).put("\t2048\n");
            }
            expected[2] = exp.toString();

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try {
                for (int i = 0; i < queries.length; i++) {
                    TestUtils.assertEquals(queries[i], expected[i], rows(queries[i]));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Verifies that {@code BatchPipeline.driveStages()} polls the circuit breaker once per iteration across
     * {@code resumableStages} ({@code HAVE_MORE_OUTPUT}), {@code finishStage}, and {@code drainingStage} loops in
     * both {@code drain()} and filtered {@code advance()}, without double-polling on normal upstream batch pulls.
     */
    @Test(timeout = 30_000)
    public void testBatchPipelinePollsCircuitBreakerInResumableFinishAndDrainLoops() throws Exception {
        assertMemoryLeak(() -> {
            final class CountingCircuitBreaker extends AtomicBooleanCircuitBreaker {
                final AtomicInteger polls = new AtomicInteger();
                int tripOnPoll;

                CountingCircuitBreaker(CairoEngine engine, int tripOnPoll) {
                    super(engine);
                    this.tripOnPoll = tripOnPoll;
                }

                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    final int count = polls.incrementAndGet();
                    if (tripOnPoll > 0 && count >= tripOnPoll) {
                        throw CairoException.queryCancelled();
                    }
                }
            }

            // 1) resumableStages (HAVE_MORE_OUTPUT) in drain() and in advance() behind a selective filter
            for (int mode = 0; mode < 2; mode++) {
                final boolean useFilteredAdvance = mode == 1;
                final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, 5);
                final AtomicInteger executeCalls = new AtomicInteger();
                final AtomicInteger remainingInputs = new AtomicInteger(1);
                final BatchView srcView = new BatchView(1, 1);
                final BatchSource src = newLongBatchSource(srcView, remainingInputs, null);
                final BatchOperator expandingOp = new BaseSingleColOperator() {
                    @Override
                    public Progress execute(BatchView input, BatchView output) {
                        executeCalls.incrementAndGet();
                        writeSingleLong(output, 7L);
                        return Progress.HAVE_MORE_OUTPUT;
                    }
                };
                final ObjList<BatchOperator> ops = new ObjList<>(useFilteredAdvance ? 2 : 1);
                ops.add(expandingOp);
                if (useFilteredAdvance) {
                    ops.add(new DropAllFilterOperator());
                }
                final BatchPipeline pipeline = new BatchPipeline(src, ops);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                    ctx.with(breaker);
                    boolean isOpen = false;
                    try {
                        try (BatchOpen open = new BatchOpen(ctx)) {
                            pipeline.beginOpen(open);
                            isOpen = true;
                            open.finish();
                        }
                        final CairoException thrown = Assert.assertThrows(CairoException.class, () -> {
                            if (useFilteredAdvance) {
                                pipeline.advance(b -> {
                                });
                            } else {
                                pipeline.drain(b -> {
                                });
                            }
                        });
                        Assert.assertTrue("expected cancellation interruption", thrown.isInterruption());
                        // Poll 1: beginOpen, Poll 2: else-branch after input, Polls 3..5: resumableStages iterations
                        Assert.assertEquals(5, breaker.polls.get());
                        Assert.assertEquals(3, executeCalls.get());
                    } finally {
                        if (isOpen) {
                            CairoException.rethrowCleanupFailure(pipeline.release(null));
                        }
                        Misc.free(pipeline);
                    }
                }
            }

            // 2) finishStage (finish() returning HAVE_MORE_OUTPUT) in drain() and in filtered advance()
            for (int mode = 0; mode < 2; mode++) {
                final boolean useFilteredAdvance = mode == 1;
                final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, 4);
                final AtomicInteger finishCalls = new AtomicInteger();
                final AtomicInteger remainingInputs = new AtomicInteger(0);
                final BatchView srcView = new BatchView(1, 1);
                final BatchSource src = newLongBatchSource(srcView, remainingInputs, null);
                final BatchOperator finishingOp = new BaseSingleColOperator() {
                    @Override
                    public Progress finish(BatchView output) {
                        finishCalls.incrementAndGet();
                        writeSingleLong(output, 9L);
                        return Progress.HAVE_MORE_OUTPUT;
                    }
                };
                final ObjList<BatchOperator> ops = new ObjList<>(useFilteredAdvance ? 2 : 1);
                ops.add(finishingOp);
                if (useFilteredAdvance) {
                    ops.add(new DropAllFilterOperator());
                }
                final BatchPipeline pipeline = new BatchPipeline(src, ops);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                    ctx.with(breaker);
                    boolean isOpen = false;
                    try {
                        try (BatchOpen open = new BatchOpen(ctx)) {
                            pipeline.beginOpen(open);
                            isOpen = true;
                            open.finish();
                        }
                        final CairoException thrown = Assert.assertThrows(CairoException.class, () -> {
                            if (useFilteredAdvance) {
                                pipeline.advance(b -> {
                                });
                            } else {
                                pipeline.drain(b -> {
                                });
                            }
                        });
                        Assert.assertTrue("expected cancellation interruption", thrown.isInterruption());
                        // Poll 1: beginOpen, Polls 2..4: finishStage iterations (trips on 3rd finish entry)
                        Assert.assertEquals(4, breaker.polls.get());
                        Assert.assertEquals(2, finishCalls.get());
                    } finally {
                        if (isOpen) {
                            CairoException.rethrowCleanupFailure(pipeline.release(null));
                        }
                        Misc.free(pipeline);
                    }
                }
            }

            // 3) drainingStage (drainBeforeError() returning HAVE_MORE_OUTPUT) in drain() and in advance()
            for (int mode = 0; mode < 2; mode++) {
                final boolean emitZeroRows = mode == 1;
                final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, 4);
                final AtomicInteger drainCalls = new AtomicInteger();
                final AtomicInteger remainingInputs = new AtomicInteger(0);
                final BatchView srcView = new BatchView(1, 1);
                final BatchSource src = newLongBatchSource(srcView, remainingInputs, () -> CairoException.nonCritical().put("row failure"));
                final BatchOperator drainingOp = new BaseSingleColOperator() {
                    @Override
                    public Progress drainBeforeError(BatchView output) {
                        drainCalls.incrementAndGet();
                        if (emitZeroRows) {
                            output.setRowCount(0);
                        } else {
                            writeSingleLong(output, 11L);
                        }
                        return Progress.HAVE_MORE_OUTPUT;
                    }
                };
                final ObjList<BatchOperator> ops = new ObjList<>(1);
                ops.add(drainingOp);
                final BatchPipeline pipeline = new BatchPipeline(src, ops);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                    ctx.with(breaker);
                    boolean isOpen = false;
                    try {
                        try (BatchOpen open = new BatchOpen(ctx)) {
                            pipeline.beginOpen(open);
                            isOpen = true;
                            open.finish();
                        }
                        final CairoException thrown = Assert.assertThrows(CairoException.class, () -> {
                            if (emitZeroRows) {
                                pipeline.advance(b -> {
                                });
                            } else {
                                pipeline.drain(b -> {
                                });
                            }
                        });
                        Assert.assertTrue("expected cancellation interruption", thrown.isInterruption());
                        // Poll 1: beginOpen, Polls 2..4: drainingStage iterations (trips on 3rd drain entry)
                        Assert.assertEquals(4, breaker.polls.get());
                        Assert.assertEquals(2, drainCalls.get());
                    } finally {
                        if (isOpen) {
                            CairoException.rethrowCleanupFailure(pipeline.release(null));
                        }
                        Misc.free(pipeline);
                    }
                }
            }

            // 4) Normal upstream pulls poll strictly once per batch (no double-polling on the else branch)
            {
                final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, 0);
                final AtomicInteger remainingInputs = new AtomicInteger(5);
                final BatchView srcView = new BatchView(1, 1);
                final BatchSource src = newLongBatchSource(srcView, remainingInputs, null);
                final ObjList<BatchOperator> ops = new ObjList<>(1);
                ops.add(new BaseSingleColOperator());
                final BatchPipeline pipeline = new BatchPipeline(src, ops);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                    ctx.with(breaker);
                    boolean isOpen = false;
                    try {
                        try (BatchOpen open = new BatchOpen(ctx)) {
                            pipeline.beginOpen(open);
                            isOpen = true;
                            open.finish();
                        }
                        final AtomicInteger delivered = new AtomicInteger();
                        pipeline.drain(b -> delivered.incrementAndGet());
                        Assert.assertEquals(5, delivered.get());
                        // 1 (beginOpen) + 5 (else branch, once per batch) + 1 (finishStage for stage 0) = 7
                        Assert.assertEquals(7, breaker.polls.get());
                    } finally {
                        if (isOpen) {
                            CairoException.rethrowCleanupFailure(pipeline.release(null));
                        }
                        Misc.free(pipeline);
                    }
                }
            }
        });
    }

    /**
     * Verifies that {@code BatchDriver.evictParkedPagesInPlace()} closes {@code Task.wait}, calls
     * {@code target.tryCancel()}, transitions to {@code DONE}, and folds cleanup failures via {@code failDriver()}
     * when the segment is stopped.
     */
    @Test(timeout = 30_000)
    public void testEvictParkedPagesInPlaceClosesWaitAndCancelsOnStop() throws Exception {
        assertOnWorkers(2, (engine, compiler, context) -> {
            final GenericRecordMetadata metadata = newSingleLongMetadata();
            for (int scenario = 0; scenario < 2; scenario++) {
                final boolean failClose = scenario == 1;
                final AtomicInteger closeCalls = new AtomicInteger();
                final SegmentInput input = newEmptySegmentInput();
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
                stages.add(new ObjList<>());
                final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
                final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
                final BatchTestHooks hooks = engine.getBatchTestHooks();
                hooks.setSmallDataShared(true);
                boolean isOpen = false;
                try {
                    try (BatchOpen open = new BatchOpen(context)) {
                        segment.beginOpen(open);
                        isOpen = true;
                        open.finish();
                    }
                    BatchTestHooks.armReadyDriverWait(segment, 0, new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                        }

                        @Override
                        public void close() {
                            closeCalls.incrementAndGet();
                            if (failClose) {
                                throw new AssertionError("injected wait close defect");
                            }
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_NONE;
                        }
                    });
                    BatchTestHooks.markSegmentStopped(segment);
                    BatchTestHooks.evictDriverInPlace(segment, 0);
                    Assert.assertEquals("expected TaskWait.close() called once", 1, closeCalls.get());
                    Assert.assertTrue("expected task in DONE state after stopped eviction", BatchTestHooks.isDriverTaskEnded(segment, 0));
                    Assert.assertTrue("expected FiberTask.tryCancel() called after stopped eviction", BatchTestHooks.isDriverTaskCancelled(segment, 0));
                    Assert.assertEquals(failClose, BatchTestHooks.hasSegmentDefect(segment));
                } finally {
                    hooks.setSmallDataShared(false);
                    if (isOpen) {
                        CairoException.rethrowCleanupFailure(segment.release(null));
                    }
                    Misc.free(segment);
                }
            }
        });
    }

    /**
     * Verifies that {@code SideWork} closes armed and pending one-shot {@code TaskWait} registrations on resume,
     * error, {@code reset()}, {@code closeWait()}, {@code SegmentScheduler.Run.stop()}, and
     * {@code SegmentScheduler.release()}.
     */
    @Test(timeout = 30_000)
    public void testSideWorkClosesOneShotTaskWaits() throws Exception {
        assertMemoryLeak(() -> {
            // 1) SideWork resume, non-pending throw after accept, arm() throw, reset(), and closeWait()
            final AtomicInteger closedCount = new AtomicInteger();
            final AtomicBoolean shouldSuspend = new AtomicBoolean(true);
            final AtomicBoolean throwAfterAccept = new AtomicBoolean();
            final AtomicBoolean throwOnArm = new AtomicBoolean();
            final AtomicReference<Runnable> armedWake = new AtomicReference<>();
            final BatchTestHooks.SideWorkAccess work = BatchTestHooks.newSideWork(() -> {
                if (throwAfterAccept.get()) {
                    TaskWait.current().accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                        }

                        @Override
                        public void close() {
                            closedCount.incrementAndGet();
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_NONE;
                        }
                    });
                    throw new IllegalStateException("run failed after accept");
                }
                if (shouldSuspend.get()) {
                    TaskWait.current().accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                            if (throwOnArm.get()) {
                                throw new IllegalStateException("arm failed");
                            }
                            armedWake.set(wake);
                        }

                        @Override
                        public void close() {
                            closedCount.incrementAndGet();
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_NONE;
                        }
                    });
                    throw QueryPendingException.INSTANCE;
                }
            }, () -> {
            });

            // 1a) Suspend -> wake -> resume closes first one-shot wait
            Assert.assertFalse("expected first proceed to suspend", work.proceed(true));
            Assert.assertEquals(0, closedCount.get());
            Assert.assertTrue("expected wait armed and open", work.isWaiting());
            armedWake.getAndSet(null).run();
            Assert.assertFalse("expected woken after wake()", work.isWaiting());
            shouldSuspend.set(false);
            Assert.assertTrue("expected second proceed to complete", work.proceed(true));
            Assert.assertEquals("expected armed wait closed on resume", 1, closedCount.get());

            // 1b) Suspend then closeWait() without resuming (stop/release path)
            shouldSuspend.set(true);
            Assert.assertFalse("expected suspend", work.proceed(true));
            CairoException.rethrowCleanupFailure(work.closeWait(null));
            Assert.assertEquals("expected armed wait closed by closeWait()", 2, closedCount.get());
            Assert.assertFalse(work.isWaiting());

            // 1c) Suspend then reset() without resuming
            Assert.assertFalse("expected suspend", work.proceed(true));
            work.reset();
            Assert.assertEquals("expected armed wait closed by reset()", 3, closedCount.get());
            Assert.assertFalse(work.isWaiting());

            // 1d) Non-pending throw after accept() closes pending wait
            throwAfterAccept.set(true);
            final IllegalStateException runErr = Assert.assertThrows(IllegalStateException.class, () -> work.proceed(true));
            Assert.assertEquals("run failed after accept", runErr.getMessage());
            throwAfterAccept.set(false);
            Assert.assertEquals("expected pending wait closed on non-pending throw", 4, closedCount.get());
            Assert.assertFalse(work.isWaiting());

            // 1e) arm() throws -> closes wait and clears waiting state
            throwOnArm.set(true);
            final IllegalStateException armErr = Assert.assertThrows(IllegalStateException.class, () -> work.proceed(true));
            Assert.assertEquals("arm failed", armErr.getMessage());
            throwOnArm.set(false);
            Assert.assertEquals("expected armed wait closed when arm() throws", 5, closedCount.get());
            Assert.assertFalse(work.isWaiting());

            // 2) SegmentScheduler.Run.stop() and SegmentScheduler.release() close armed one-shot waits
            final AtomicInteger prepWaitClosed = new AtomicInteger();
            final AtomicInteger prepStopped = new AtomicInteger();
            final SegmentScheduler sched = new SegmentScheduler();
            sched.add(new SegmentPreparation() {
                @Override
                public boolean canOverlap() {
                    return true;
                }

                @Override
                public boolean prepare(Host host) {
                    TaskWait.current().accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                        }

                        @Override
                        public void close() {
                            prepWaitClosed.incrementAndGet();
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_NONE;
                        }
                    });
                    throw QueryPendingException.INSTANCE;
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public void stop() {
                    prepStopped.incrementAndGet();
                }
            }, 0);
            sched.add(new SegmentPreparation() {
                @Override
                public boolean canOverlap() {
                    return true;
                }

                @Override
                public boolean prepare(Host host) {
                    return true;
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public void stop() {
                }
            }, 1);
            try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                BatchTestHooks.openSegmentScheduler(sched, open);
                open.finish();
            }
            final AtomicReference<TaskWait> outerWait = new AtomicReference<>();
            final TaskWait.Sink prevSink = TaskWait.enter(outerWait::set);
            try {
                Assert.assertThrows(QueryPendingException.class, () -> BatchTestHooks.runSegmentScheduler(sched, newStubHost()));
            } finally {
                TaskWait.enter(prevSink);
                Misc.free(outerWait.getAndSet(null));
            }
            Assert.assertEquals("wait should still be armed before stop", 0, prepWaitClosed.get());
            BatchTestHooks.stopSegmentScheduler(sched);
            Assert.assertEquals(1, prepWaitClosed.get());
            Assert.assertEquals(1, prepStopped.get());
            CairoException.rethrowCleanupFailure(BatchTestHooks.releaseSegmentScheduler(sched, null));
        });
    }

    /**
     * Verifies that {@code SegmentScheduler.stopBefore()} folds cleanup failures across all matching runs in
     * {@code Run.resume()}, {@code stop()}, and {@code endRows()}, ensuring every sibling run still stops and no
     * failure masks an earlier primary failure.
     */
    @Test(timeout = 30_000)
    public void testSegmentSchedulerStopBeforeFoldsCleanupFailures() throws Exception {
        assertMemoryLeak(() -> {
            // 1) Run.resume() primary failure folds sibling closeWait() and preparation.stop() failures without aborting
            {
                final IllegalStateException primaryErr = new IllegalStateException("prep2 failed");
                final IllegalStateException waitCloseErr0 = new IllegalStateException("wait0 close failed");
                final IllegalStateException prepStopErr0 = new IllegalStateException("prep0 stop failed");
                final IllegalStateException waitCloseErr1 = new IllegalStateException("wait1 close failed");
                final IllegalStateException prepStopErr1 = new IllegalStateException("prep1 stop failed");
                final IllegalStateException prepStopErr2 = new IllegalStateException("prep2 stop failed");
                final AtomicInteger stop0 = new AtomicInteger();
                final AtomicInteger stop1 = new AtomicInteger();
                final AtomicInteger stop2 = new AtomicInteger();

                final SegmentScheduler sched = new SegmentScheduler();
                sched.add(newSuspendingFailingPrep(waitCloseErr0, prepStopErr0, stop0), 0);
                sched.add(newSuspendingFailingPrep(waitCloseErr1, prepStopErr1, stop1), 1);
                sched.add(new SegmentPreparation() {
                    @Override
                    public boolean canOverlap() {
                        return true;
                    }

                    @Override
                    public boolean isPassable() {
                        return true;
                    }

                    @Override
                    public boolean prepare(Host host) {
                        throw primaryErr;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    public void stop() {
                        stop2.incrementAndGet();
                        throw prepStopErr2;
                    }
                }, 2);
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    BatchTestHooks.openSegmentScheduler(sched, open);
                    open.finish();
                }
                final IllegalStateException thrown = Assert.assertThrows(
                        IllegalStateException.class,
                        () -> BatchTestHooks.runSegmentScheduler(sched, newStubHost())
                );
                Assert.assertSame(primaryErr, thrown);
                Assert.assertEquals(1, stop0.get());
                Assert.assertEquals(1, stop1.get());
                Assert.assertEquals(1, stop2.get());
                final Throwable[] suppressed = thrown.getSuppressed();
                Assert.assertEquals(5, suppressed.length);
                Assert.assertSame(waitCloseErr0, suppressed[0]);
                Assert.assertSame(prepStopErr0, suppressed[1]);
                Assert.assertSame(waitCloseErr1, suppressed[2]);
                Assert.assertSame(prepStopErr1, suppressed[3]);
                Assert.assertSame(prepStopErr2, suppressed[4]);
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseSegmentScheduler(sched, null));
            }

            // 2) SegmentScheduler.stop() stops every run even when earlier runs throw in closeWait() and stop()
            {
                final IllegalStateException waitCloseErr0 = new IllegalStateException("stop wait0 failed");
                final IllegalStateException prepStopErr0 = new IllegalStateException("stop prep0 failed");
                final IllegalStateException waitCloseErr1 = new IllegalStateException("stop wait1 failed");
                final IllegalStateException prepStopErr1 = new IllegalStateException("stop prep1 failed");
                final AtomicInteger stop0 = new AtomicInteger();
                final AtomicInteger stop1 = new AtomicInteger();

                final SegmentScheduler sched = new SegmentScheduler();
                sched.add(newSuspendingFailingPrep(waitCloseErr0, prepStopErr0, stop0), 0);
                sched.add(newSuspendingFailingPrep(waitCloseErr1, prepStopErr1, stop1), 1);
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    BatchTestHooks.openSegmentScheduler(sched, open);
                    open.finish();
                }
                final AtomicReference<TaskWait> outerWait = new AtomicReference<>();
                final TaskWait.Sink prevSink = TaskWait.enter(outerWait::set);
                try {
                    Assert.assertThrows(QueryPendingException.class, () -> BatchTestHooks.runSegmentScheduler(sched, newStubHost()));
                } finally {
                    TaskWait.enter(prevSink);
                    Misc.free(outerWait.getAndSet(null));
                }
                final IllegalStateException thrown = Assert.assertThrows(
                        IllegalStateException.class,
                        () -> BatchTestHooks.stopSegmentScheduler(sched)
                );
                Assert.assertSame(waitCloseErr0, thrown);
                Assert.assertEquals(1, stop0.get());
                Assert.assertEquals(1, stop1.get());
                final Throwable[] suppressed = thrown.getSuppressed();
                Assert.assertEquals(3, suppressed.length);
                Assert.assertSame(prepStopErr0, suppressed[0]);
                Assert.assertSame(waitCloseErr1, suppressed[1]);
                Assert.assertSame(prepStopErr1, suppressed[2]);
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseSegmentScheduler(sched, null));
            }

            // 3) SegmentScheduler.endRows() folds cleanup failures across all runs before the target step
            {
                final IllegalStateException waitCloseErr0 = new IllegalStateException("endRows wait0 failed");
                final IllegalStateException prepStopErr0 = new IllegalStateException("endRows prep0 failed");
                final IllegalStateException prepStopErr1 = new IllegalStateException("endRows prep1 failed");
                final AtomicInteger stop0 = new AtomicInteger();
                final AtomicInteger stop1 = new AtomicInteger();

                final SegmentScheduler sched = new SegmentScheduler();
                sched.add(newSuspendingFailingPrep(waitCloseErr0, prepStopErr0, stop0), 0);
                sched.add(newSuspendingFailingPrep(null, prepStopErr1, stop1), 1);
                sched.add(new SegmentPreparation() {
                    @Override
                    public boolean canOverlap() {
                        return true;
                    }

                    @Override
                    public boolean isPassable() {
                        return true;
                    }

                    @Override
                    public boolean prepare(Host host) {
                        return false;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    public void stop() {
                    }
                }, 2);
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    BatchTestHooks.openSegmentScheduler(sched, open);
                    open.finish();
                }
                final IllegalStateException thrown = Assert.assertThrows(
                        IllegalStateException.class,
                        () -> BatchTestHooks.runSegmentScheduler(sched, newStubHost())
                );
                Assert.assertSame(waitCloseErr0, thrown);
                Assert.assertEquals(1, stop0.get());
                Assert.assertEquals(1, stop1.get());
                final Throwable[] suppressed = thrown.getSuppressed();
                Assert.assertEquals(2, suppressed.length);
                Assert.assertSame(prepStopErr0, suppressed[0]);
                Assert.assertSame(prepStopErr1, suppressed[1]);
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseSegmentScheduler(sched, null));
            }
        });
    }

    /**
     * Verifies that {@code OrderedGather.evictParkedPages()} evicts parked drivers in place via
     * {@code IDLE_KEEPING_PAGES} and {@code BatchDriver.evictParkedPagesInPlace()} without deadlocking across
     * worker-dispatched, owner-only, paused, pre-woken {@code READY}, and delayed-ABA scenarios.
     */
    @Test(timeout = 60_000)
    public void testOrderedGatherEvictsParkedPagesInPlaceAcrossAllModes() throws Exception {
        assertOnWorkers(2, (engine, compiler, context) -> {
            // 0: worker-dispatched, 1: owner-only, 2: paused delivery,
            // 3: pre-woken to READY while owner-only, 4: delayed ABA eviction
            for (int mode = 0; mode < 5; mode++) {
                verifyOrderedGatherEvictionCase(engine, context, mode);
            }
        });
    }

    /**
     * Verifies that async-IO polls on a {@code TaskWait.Sink} fiber detect non-mapped scans at {@code openDrivers()}
     * time (skipping {@code isAloneOpen}), optimistic {@code isAloneOpen} defers {@code DriverPipeline.outputs}
     * allocation until {@code startDrivers()} confirms {@code isDirectAlone}, task-mode re-executions on a pooled
     * factory never open unused {@code DriverPipeline.outputs}, and single-thread {@code isAloneOpen} skips
     * {@code BatchDriver.circuitBreaker} allocation, {@code windowCopier.open()}, and {@code startTime}
     * initialization.
     */
    @Test(timeout = 60_000)
    public void testAsyncIoDetectionDeferredOwnedOutputsAndSingleThreadFastPath() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 500);
        assertMemoryLeak(() -> {
            final TestWorkerPool queryPool = new TestWorkerPool("batch-fastpath-query", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(queryPool, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE mapped_t AS (SELECT x, (x % 10)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

                // 1) Mapped 1T non-retaining query (isDirectAlone == true, multi-frame): defers circuitBreaker,
                //    windowCopier, startTime, and DriverPipeline.outputs; then on a subsequent task-mode execution
                //    (smallDataShared) driver0.pipeline.outputs stays unopened (isOutputsOpen == false)
                final String mappedSql = "SELECT /*+ parallel(1) */ count(), sum(x + 1) FROM mapped_t WHERE x > 10";
                final long expectedMappedCount = 5_000L - 10L;
                final long expectedMappedSum = expectedMappedCount * (12L + 5_001L) / 2L;
                final String expectedMapped = "count\tsum\n" + expectedMappedCount + "\t" + expectedMappedSum + "\n";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(mappedSql, context).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final DriverSegment seg = findDriverSegment(batchFactory);
                        Assert.assertNotNull(seg);
                        Assert.assertTrue("expected isAloneOpen on mapped 1T query", seg.isAloneOpenForTesting());
                        Assert.assertTrue("expected isDirectAlone on mapped 1T non-retaining query", seg.isDirectAloneForTesting());
                        Assert.assertEquals("expected deferred startTime on isAloneOpen", Long.MAX_VALUE, seg.getStartTimeForTesting());
                        final BatchDriver driver0 = seg.getDriverForTesting(0);
                        Assert.assertFalse("expected deferred circuitBreaker on isAloneOpen", driver0.hasCircuitBreakerForTesting());
                        Assert.assertFalse("expected windowCopier skipped on isDirectAlone", driver0.isWindowCopierOpenForTesting());
                        Assert.assertEquals("expected DriverPipeline.outputs deferred until startDrivers()", 0, driver0.getPipeline().getOwnedOutputCountForTesting());
                        Assert.assertFalse("expected DriverPipeline.outputs not yet open", driver0.getPipeline().isOutputsOpenForTesting());

                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        TestUtils.assertEquals(expectedMapped, actual);
                        Assert.assertTrue("expected DriverPipeline.outputs opened once isDirectAlone confirmed", driver0.getPipeline().isOutputsOpenForTesting());
                    }

                    // Run 2 on the same factory in task mode (smallDataShared = true): driver0 already has outputs list
                    // populated from run 1, but task-mode must not open or release them
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final DriverSegment seg = findDriverSegment(batchFactory);
                        Assert.assertNotNull(seg);
                        Assert.assertFalse("expected task mode with smallDataShared", seg.isAloneOpenForTesting());
                        final BatchDriver driver0 = seg.getDriverForTesting(0);
                        Assert.assertTrue("expected circuitBreaker initialized in task mode", driver0.hasCircuitBreakerForTesting());
                        Assert.assertFalse("task-mode execution must not open unused DriverPipeline.outputs", driver0.getPipeline().isOutputsOpenForTesting());
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        TestUtils.assertEquals(expectedMapped, actual);
                        Assert.assertFalse("task-mode execution must keep DriverPipeline.outputs closed", driver0.getPipeline().isOutputsOpenForTesting());
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }
            }, configuration, LOG);

            // 2) & 3) Explicit-IO scan (hasMappedPages() == false, isSmall == true):
            //    - Off-fiber optimistic isAloneOpen falling back to task mode via ResultBatch(..., pollSink):
            //      DriverPipeline.outputs is never allocated (0)
            //    - Direct open on a TaskWait.Sink fiber: openDrivers() detects TaskWait.currentTaskSink() != null
            //      immediately and skips isAloneOpen
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            try {
                final TestWorkerPool ioPool = new TestWorkerPool("batch-fastpath-io", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                final TestWorkerPool netPool = new TestWorkerPool("batch-fastpath-net", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(ioPool, (engine, compiler, context) -> {
                    engine.execute("CREATE TABLE io_small AS (SELECT x, (x % 10)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY", context);
                    // No parallel(1): context has 2 workers (hasContextWorkers == true); outer LIMIT + aggregate makes
                    // the scan segment non-local and non-retaining (local == null, isOutputRetained == false -> isDirectAlone == true).
                    final String ioSql = "SELECT count(), sum(y) FROM (SELECT x + 1 y FROM io_small WHERE x > 10 LIMIT 400)";
                    final String expectedIo = "count\tsum\n400\t" + (400L * (12L + 411L) / 2L) + "\n";
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(ioSql, context).getRecordCursorFactory()) {
                        final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final DriverSegment seg = findDriverSegment(batchFactory);
                            Assert.assertNotNull(seg);
                            Assert.assertTrue("expected optimistic isAloneOpen on small explicit-IO scan off-fiber", seg.isAloneOpenForTesting());
                            Assert.assertTrue("expected optimistic isDirectAlone on small explicit-IO scan off-fiber", seg.isDirectAloneForTesting());
                            final BatchDriver driver0 = seg.getDriverForTesting(0);
                            Assert.assertEquals(0, driver0.getPipeline().getOwnedOutputCountForTesting());
                            final AtomicReference<TaskWait> pendingWait = new AtomicReference<>();
                            final TaskWait.Sink pollSink = pendingWait::set;
                            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor, pollSink));
                            long countVal = -1;
                            long sumVal = -1;
                            while (true) {
                                final ResultBatch.Status status = batch.poll();
                                if (status == ResultBatch.Status.PENDING) {
                                    final TaskWait w = Objects.requireNonNull(pendingWait.getAndSet(null));
                                    try {
                                        TaskWait.awaitInPlace(w);
                                    } finally {
                                        Misc.free(w);
                                    }
                                    continue;
                                }
                                if (status == ResultBatch.Status.END) {
                                    break;
                                }
                                Assert.assertEquals(ResultBatch.Status.READY, status);
                                while (batch.remaining() > 0) {
                                    final Record r = batch.nextRow();
                                    countVal = r.getLong(0);
                                    sumVal = r.getLong(1);
                                }
                            }
                            Assert.assertEquals("count\tsum\n" + countVal + "\t" + sumVal + "\n", expectedIo);
                            Assert.assertEquals("fallback to task mode must never allocate DriverPipeline.outputs", 0, driver0.getPipeline().getOwnedOutputCountForTesting());
                            Assert.assertFalse("fallback to task mode must not leave isAloneOpen true", seg.isAloneOpenForTesting());
                        }
                    }

                    netPool.start(LOG);
                    try (SqlExecutionContextImpl netCtx = new SqlExecutionContextImpl(engine, 2).with(context.getSecurityContext())) {
                        netCtx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(ioSql, netCtx).getRecordCursorFactory()) {
                            final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                            final CountDownLatch done = new CountDownLatch(1);
                            final AtomicReference<Throwable> err = new AtomicReference<>();
                            final class SinkFiberTask extends FiberTask implements TaskWait.Sink {
                                @Override
                                public void accept(TaskWait wait) {
                                    Misc.free(wait);
                                }

                                @Override
                                protected void onDone() {
                                    done.countDown();
                                }

                                @Override
                                protected void onError(Throwable th) {
                                    err.set(th);
                                    done.countDown();
                                }

                                @Override
                                protected boolean runStep() {
                                    try (RecordCursor cursor = factory.getCursor(netCtx)) {
                                        final DriverSegment seg = findDriverSegment(batchFactory);
                                        Assert.assertNotNull(seg);
                                        Assert.assertFalse("TaskWait.Sink fiber opening explicit-IO scan with workers must not enter isAloneOpen", seg.isAloneOpenForTesting());
                                        final StringSink actual = new StringSink();
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                        TestUtils.assertEquals(expectedIo, actual);
                                    } catch (Throwable th) {
                                        err.set(th);
                                    }
                                    return true;
                                }
                            }
                            Assert.assertSame(LaunchResult.LAUNCHED, netPool.getFiberRuntime().launch(new SinkFiberTask()));
                            Assert.assertTrue(done.await(20, TimeUnit.SECONDS));
                            if (err.get() != null) {
                                throw new AssertionError(err.get());
                            }
                        }
                    } finally {
                        netPool.halt();
                    }
                }, configuration, LOG);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            }
        });
    }

    /**
     * Verifies that {@code SharedRows.finish()} and {@code SharedRows.stopIfIncomplete()} invoke
     * {@code getProducer().stop()} strictly outside the {@code SharedRows} monitor.
     */
    @Test(timeout = 30_000)
    public void testSharedRowsStopsProducerOutsideMonitor() {
        BatchWhiteBoxVerifiers.verifySharedRowsStopsProducerOutsideMonitor(sqlExecutionContext);
    }

    /**
     * Verifies that {@code BatchExecutionPool} never reuses an execution that suffered a defect (even after
     * {@code toTop()} calls {@code open()} again) or a cleanup failure during failed {@code open()}.
     */
    @Test(timeout = 60_000)
    public void testBatchExecutionPoolNeverReusesDefectiveOrFailedCleanupExecution() throws Exception {
        assertMemoryLeak(() -> {
            // 1) Hidden defect followed by toTop() + close() must not clear hasDefect or return execution to pool
            execute("CREATE TABLE pool_t AS (SELECT x FROM long_sequence(100))");
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM pool_t")) {
                final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                final BatchExecution first;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    first = batchFactory.getOpenedExecutionForTesting();
                    Assert.assertTrue(cursor.hasNext());
                    // Simulate a driver defect recorded during pass 1
                    first.markDefectForTesting();
                    // toTop() calls open() again; hasDefect must remain sticky
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue("toTop() must not clear sticky hasDefect", first.hasFailedForTesting());
                }
                // Next getCursor() must allocate a fresh BatchExecution, never reusing first
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final BatchExecution second = batchFactory.getOpenedExecutionForTesting();
                    Assert.assertNotSame("defective execution must not be returned to pool", first, second);
                    Assert.assertTrue(cursor.hasNext());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }

            // 2) Failed open() whose rollback cleanup also throws must mark sticky hasCleanupFailure and discard execution
            final AtomicBoolean failInit = new AtomicBoolean();
            final AtomicBoolean failCleanup = new AtomicBoolean();
            final IllegalStateException initErr = new IllegalStateException("open failed");
            final IllegalStateException cleanupErr = new IllegalStateException("cleanup failed");
            final RecordFreeFunctionFactory faultFactory = new RecordFreeFunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ROW;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "batch_open_cleanup_fault()";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration config, SqlExecutionContext ctx) {
                    return new BooleanFunction() {
                        @Override
                        public void cursorClosed() {
                            if (failCleanup.get()) {
                                throw cleanupErr;
                            }
                        }

                        @Override
                        public boolean getBool(Record rec) {
                            return true;
                        }

                        @Override
                        public void init(SymbolTableSource source, SqlExecutionContext executionContext) {
                            if (failInit.get()) {
                                throw initErr;
                            }
                        }
                    };
                }
            };
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("batch_open_cleanup_fault", new ObjList<>(new FunctionFactoryDescriptor(faultFactory)));
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM pool_t WHERE batch_open_cleanup_fault()")) {
                final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                final BatchExecution first;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    first = batchFactory.getOpenedExecutionForTesting();
                    Assert.assertTrue(cursor.hasNext());
                }
                // Trigger both open failure and rollback cleanup failure on first
                failInit.set(true);
                failCleanup.set(true);
                final IllegalStateException thrown = Assert.assertThrows(IllegalStateException.class, () -> factory.getCursor(sqlExecutionContext));
                Assert.assertSame(initErr, thrown);
                Assert.assertEquals(1, thrown.getSuppressed().length);
                Assert.assertSame(cleanupErr, thrown.getSuppressed()[0]);
                Assert.assertSame(first, batchFactory.getOpenedExecutionForTesting());
                Assert.assertTrue("failed rollback cleanup must mark execution failed", first.hasFailedForTesting());

                // Restore healthy execution; the next getCursor() must not reuse first
                failInit.set(false);
                failCleanup.set(false);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final BatchExecution second = batchFactory.getOpenedExecutionForTesting();
                    Assert.assertNotSame("failed-cleanup execution must not be returned to pool", first, second);
                    Assert.assertTrue(cursor.hasNext());
                }
            } finally {
                factories.remove("batch_open_cleanup_fault");
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    /**
     * Verifies that {@code DriverSegment.startTime} initializes to {@code Long.MAX_VALUE} when the circuit breaker's
     * timer is unset, and {@code setDeliveryPaused(false, true)} does not arm a spurious timeout while renewing
     * normally when a timer is set.
     */
    @Test(timeout = 60_000)
    public void testDriverSegmentStartTimeRespectsUnsetTimerAndDeliveryPause() throws Exception {
        final TestMillisecondClock clock = new TestMillisecondClock(10_000);
        final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public @NotNull MillisecondClock getClock() {
                return clock;
            }

            @Override
            public long getQueryTimeout() {
                return 200;
            }
        };
        final DefaultTestCairoConfiguration clockConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
                return cbConfig;
            }

            @Override
            public @NotNull MillisecondClock getMillisecondClock() {
                return clock;
            }
        };
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-timer", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, ignored) -> {
                engine.execute("CREATE TABLE mt AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY", ignored);
                try (
                        NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig);
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 2).with(sqlExecutionContext.getSecurityContext())
                ) {
                    ctx.with(breaker);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try (RecordCursorFactory factory = compiler.compile("SELECT sum(x) FROM mt", ctx).getRecordCursorFactory()) {
                        final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
                        // 1) Unset timer: startTime == Long.MAX_VALUE, pause/unpause does not arm a timeout
                        breaker.unsetTimer();
                        Assert.assertFalse(breaker.isTimerSet());
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final DriverSegment seg = findDriverSegment(batchFactory);
                            Assert.assertNotNull(seg);
                            Assert.assertEquals(Long.MAX_VALUE, seg.getStartTimeForTesting());
                            seg.setDeliveryPausedForTesting(true, false);
                            clock.millis += 1_000;
                            seg.setDeliveryPausedForTesting(false, true);
                            Assert.assertEquals("unpausing unset timer must keep startTime == Long.MAX_VALUE", Long.MAX_VALUE, seg.getStartTimeForTesting());
                            clock.millis += 1_000;
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(5_000L * 5_001L / 2L, cursor.getRecord().getLong(0));
                        }

                        // 2) Set timer: startTime == clock tick, unpause with renewTimeout renews it
                        breaker.resetTimer();
                        final long startTick = clock.millis;
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final DriverSegment seg = findDriverSegment(batchFactory);
                            Assert.assertNotNull(seg);
                            Assert.assertEquals(startTick, seg.getStartTimeForTesting());
                            seg.setDeliveryPausedForTesting(true, false);
                            clock.millis += 150;
                            seg.setDeliveryPausedForTesting(false, true);
                            Assert.assertEquals("unpausing active timer with renewTimeout must renew startTime", clock.millis, seg.getStartTimeForTesting());
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(5_000L * 5_001L / 2L, cursor.getRecord().getLong(0));
                        }
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }
            }, clockConfig, LOG);
        });
    }

    /**
     * Verifies that {@code StageChain.runStages()} skips redundant {@code tellDemand()}/{@code enoughRows()} after
     * stage-0 pulls and fast-skips {@code tellDemand()} once demand is steady at {@code Long.MAX_VALUE}.
     */
    @Test(timeout = 30_000)
    public void testStageChainDeduplicatesDemandPropagation() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger demandCalls = new AtomicInteger();
            final AtomicInteger enoughCalls = new AtomicInteger();
            final AtomicInteger remainingBatches = new AtomicInteger();
            final BatchView srcView = new BatchView(1, 1);
            final BatchSource src = newLongBatchSource(srcView, remainingBatches, null);
            final BatchOperator countingOp = new BaseSingleColOperator() {
                @Override
                public long demand(long outputRows) {
                    demandCalls.incrementAndGet();
                    return outputRows;
                }

                @Override
                public long enoughRows(long outputRows) {
                    enoughCalls.incrementAndGet();
                    return outputRows;
                }
            };
            final ObjList<BatchOperator> ops = new ObjList<>(1);
            ops.add(countingOp);
            final BatchPipeline pipeline = new BatchPipeline(src, ops);
            try {
                // 1) Unlimited demand (Long.MAX_VALUE) over 10 batches: steady-unlimited fast path calls demand() once total
                remainingBatches.set(10);
                demandCalls.set(0);
                enoughCalls.set(0);
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    pipeline.beginOpen(open);
                    open.finish();
                }
                int received = 0;
                while (pipeline.advance(b -> {
                }, Long.MAX_VALUE)) {
                    received++;
                }
                Assert.assertEquals(10, received);
                Assert.assertEquals("expected 1 demand() call on steady unlimited demand", 1, demandCalls.get());
                Assert.assertEquals("expected 0 enoughRows() calls without limit", 0, enoughCalls.get());
                CairoException.rethrowCleanupFailure(pipeline.release(null));

                // 2) Finite demand (1) over 10 batches: 10 pulls + 1 EOF pull + 1 finish = 12 calls
                remainingBatches.set(10);
                demandCalls.set(0);
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    pipeline.beginOpen(open);
                    open.finish();
                }
                received = 0;
                while (pipeline.advance(b -> {
                }, 1)) {
                    received++;
                }
                Assert.assertEquals(10, received);
                Assert.assertEquals("expected 12 demand() calls (zero duplicate in runStages)", 12, demandCalls.get());
                CairoException.rethrowCleanupFailure(pipeline.release(null));
            } finally {
                Misc.free(pipeline);
            }
        });
    }

    /**
     * Verifies that {@code MemoryTurns.end()} and {@code drop()} only call {@code progress.signalProgress()} when
     * {@code isShort} was or became {@code true}, avoiding per-step atomic increments on the common non-OOM path.
     */
    @Test(timeout = 30_000)
    public void testMemoryTurnsSignalsProgressOnlyWhenShort() {
        final MemoryTurns turns = new MemoryTurns();
        final AtomicInteger freeCalls = new AtomicInteger();
        final MemoryTurns.Holder holder = new MemoryTurns.Holder() {
            @Override
            public boolean freeMemory(boolean isForced) {
                freeCalls.incrementAndGet();
                return true;
            }

            @Override
            public int getMorsel() {
                return 0;
            }
        };
        turns.add(holder);
        turns.open();
        final ProgressWait wait = turns.newWait();
        try {
            final long v0 = turns.getProgressVersionForTesting();
            Assert.assertFalse(turns.begin(holder, wait));
            turns.end(holder, false);
            turns.drop(holder);
            Assert.assertEquals("non-short end()/drop() must not bump progress version", v0, turns.getProgressVersionForTesting());

            // Once a step runs short of memory, end(..., true) and subsequent end/drop signal progress
            Assert.assertFalse(turns.begin(holder, wait));
            turns.end(holder, true);
            final long v1 = turns.getProgressVersionForTesting();
            Assert.assertTrue("short end() must signal progress", v1 > v0);

            Assert.assertTrue(turns.begin(holder, wait));
            turns.end(holder, false);
            final long v2 = turns.getProgressVersionForTesting();
            Assert.assertTrue("end() while isShort must signal progress", v2 > v1);

            turns.drop(holder);
            Assert.assertTrue("drop() while isShort must signal progress", turns.getProgressVersionForTesting() > v2);
        } finally {
            wait.close();
            turns.release();
        }
    }

    /**
     * Verifies that a fiber worker encountering a synchronous claim holder in {@code MorselScheduler.claimOnce()}
     * parks promptly in {@code claimWaiters} without blocking the carrier in yield loops.
     */
    @Test(timeout = 30_000)
    public void testMorselSchedulerParksFiberPromptlyWhenClaimHeld() throws Exception {
        assertOnWorkers(2, (engine, compiler, context) -> {
            final GenericRecordMetadata metadata = newSingleLongMetadata();
            final CountDownLatch driver0InClaim = new CountDownLatch(1);
            final CountDownLatch releaseDriver0Claim = new CountDownLatch(1);
            final CountDownLatch driver1Parked = new CountDownLatch(1);
            final AtomicInteger driver1Outcome = new AtomicInteger(Integer.MIN_VALUE);
            final AtomicReference<Throwable> fiberErr = new AtomicReference<>();
            final AtomicInteger claimedMorsels = new AtomicInteger();
            final SegmentInput input = new SegmentInput() {
                @Override
                public void beginOpen(BatchOpen open) {
                }

                @Override
                public long calculateSize() {
                    return -1;
                }

                @Override
                public void close() {
                }

                @Override
                public DriverSource newDriverSource(int driver) {
                    return new DriverSource() {
                        @Override
                        public void beginOpen(BatchOpen open) {
                        }

                        @Override
                        public boolean canClaimAtOnce(int phase) {
                            return false;
                        }

                        @Override
                        public boolean claimNext(int phase, int maxRows) {
                            final int n = claimedMorsels.getAndIncrement();
                            if (n == 0) {
                                driver0InClaim.countDown();
                                try {
                                    releaseDriver0Claim.await(20, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                                return true;
                            }
                            return false;
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public @Nullable BatchView next() {
                            return null;
                        }

                        @Override
                        public @Nullable Throwable release(@Nullable Throwable failure) {
                            return failure;
                        }
                    };
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public long reportedSize() {
                    return -1;
                }

                @Override
                public void stop() {
                }
            };
            final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(2);
            stages.add(new ObjList<>());
            stages.add(new ObjList<>());
            final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
            final BatchTestHooks hooks = engine.getBatchTestHooks();
            hooks.setSmallDataShared(true);
            boolean isOpen = false;
            Thread holderThread = null;
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    isOpen = true;
                    open.finish();
                }
                BatchTestHooks.openSegmentPhases(segment);
                BatchTestHooks.renewDriverTask(segment.getDriverForTesting(0));
                BatchTestHooks.renewDriverTask(segment.getDriverForTesting(1));
                BatchTestHooks.runSegmentOnOwner(segment);
                holderThread = new Thread(() -> {
                    try {
                        BatchTestHooks.claimDriverMorsel(segment, 0, 1_024);
                    } catch (Throwable th) {
                        fiberErr.compareAndSet(null, th);
                    }
                }, "batch-claim-holder");
                holderThread.start();
                Assert.assertTrue("driver 0 did not enter claim", driver0InClaim.await(20, TimeUnit.SECONDS));

                // Run driver 1's claim on a mounted fiber worker of the dispatcher; it must park promptly in
                // claimWaiters without blocking in Thread.yield() syscalls.
                final QueryParallelFiberDispatcher dispatcher = engine.getMessageBus().getQueryParallelFiberDispatcher();
                Assert.assertNotNull("expected fiber dispatcher", dispatcher);
                final FiberTask probe = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        fiberErr.compareAndSet(null, th);
                        driver1Parked.countDown();
                    }

                    @Override
                    protected boolean runStep() {
                        try {
                            Assert.assertTrue(BatchTestHooks.tryClaimDriverIdle(segment, 1));
                            driver1Outcome.set(BatchTestHooks.claimDriverMorsel(segment, 1, 1_024));
                        } catch (Throwable th) {
                            fiberErr.compareAndSet(null, th);
                        } finally {
                            driver1Parked.countDown();
                        }
                        return true;
                    }
                };
                dispatcher.launchQueryTask(probe, null);
                Assert.assertTrue("fiber worker did not park promptly in MorselScheduler.claim()", driver1Parked.await(20, TimeUnit.SECONDS));
                if (fiberErr.get() != null) {
                    throw new AssertionError(fiberErr.get());
                }
                Assert.assertTrue("expected MorselScheduler.WAIT", BatchTestHooks.isClaimWaitOutcome(driver1Outcome.get()));
                Assert.assertFalse("expected driver 1 parked in IDLE", BatchTestHooks.isDriverTaskBusy(segment, 1));

                releaseDriver0Claim.countDown();
                holderThread.join(20_000);
                Assert.assertFalse("holder thread did not finish", holderThread.isAlive());
                if (fiberErr.get() != null) {
                    throw new AssertionError(fiberErr.get());
                }
                Assert.assertTrue("expected driver 1 woken to READY after driver 0 released claim", BatchTestHooks.isDriverTaskBusy(segment, 1));
            } finally {
                releaseDriver0Claim.countDown();
                if (holderThread != null) {
                    holderThread.join(5_000);
                }
                hooks.setSmallDataShared(false);
                if (isOpen) {
                    segment.stop();
                    CairoException.rethrowCleanupFailure(segment.release(null));
                }
                Misc.free(segment);
            }
        });
    }

    /**
     * Verifies that an unmeasured sole-allowed lookup admits when other drivers hold well within half the limit,
     * blocks when the decode share is saturated, does not wake spuriously on a partial release, and wakes once
     * capacity frees.
     */
    @Test(timeout = 30_000)
    public void testOnCapacityReleasedGuardsUnmeasuredWaiters() throws Exception {
        assertOnWorkers(2, (engine, compiler, context) -> {
            final long limitBytes = 4L << 20;
            final GenericRecordMetadata metadata = newSingleLongMetadata();
            final SegmentInput input = newEmptySegmentInput();
            final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
            stages.add(new ObjList<>());
            final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
            final MemoryTracker prevTracker = context.getMemoryTracker();
            final MemoryTracker tracker = newLimitedTracker(limitBytes);
            final QueryBudget.Handle otherHandle = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, new Object());
            final BatchTestHooks hooks = engine.getBatchTestHooks();
            boolean isOpen = false;
            boolean otherRegistered = false;
            context.setMemoryTracker(tracker);
            hooks.setSmallDataShared(true);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    isOpen = true;
                    open.finish();
                }
                BatchTestHooks.runSegmentOnOwner(segment);
                final BatchDriver driver = segment.getDriverForTesting(0);
                BatchTestHooks.renewDriverTask(driver);
                final QueryBudget budget = tracker.getBudget();
                budget.register(otherHandle);
                otherRegistered = true;
                final QueryBudget.Handle driverAccount = BatchTestHooks.getDriverPageAccount(driver);
                // Small measured reservation (2 KB out of 4 MB) must NOT deadlock an unmeasured sole-allowed lookup.
                Assert.assertTrue("expected head reservation to succeed", budget.reserveDecodePages(otherHandle, 2_000L, true, true, true, null));
                Assert.assertTrue(
                        "expected unmeasured sole-allowed lookup to admit within decode share",
                        budget.reserveDecodePages(driverAccount, 1_000L, false, true, false, null)
                );
                budget.releaseDecodePages(driverAccount, 1_000L);
                budget.releaseDecodePages(otherHandle, 2_000L);
                // Saturate half the limit (2 MB) so the decode share cannot fit an unmeasured reservation.
                final long halfLimit = limitBytes / 2;
                Assert.assertTrue("expected head reservation to succeed", budget.reserveDecodePages(otherHandle, halfLimit, true, true, true, null));
                BatchTestHooks.prepareDriverPageWait(driver, 1_000L, false);
                Assert.assertFalse(
                        "expected unmeasured reservation to block when decode share is full",
                        budget.reserveDecodePages(driverAccount, 1_000L, false, true, false, driver)
                );
                Assert.assertFalse("expected driver parked in IDLE", BatchTestHooks.isDriverTaskBusy(segment, 0));
                // Partial release: decode share still saturated -> unmeasured waiter must not wake spuriously.
                budget.releaseDecodePages(otherHandle, 500L);
                Assert.assertTrue("unmeasured waiter must keep waiting while decode share is full", driver.onCapacityReleased());
                Assert.assertFalse("unmeasured waiter was spuriously woken while decode share is full", BatchTestHooks.isDriverTaskBusy(segment, 0));
                // Full release: decodePageBytes == 0 -> waiter wakes.
                budget.releaseDecodePages(otherHandle, halfLimit - 500L);
                Assert.assertFalse("unmeasured waiter must wake once decodePageBytes == 0", driver.onCapacityReleased());
                Assert.assertTrue("unmeasured waiter task was not woken to READY", BatchTestHooks.isDriverTaskBusy(segment, 0));
            } finally {
                hooks.setSmallDataShared(false);
                if (otherRegistered) {
                    final QueryBudget budget = tracker.getBudget();
                    final long rem = otherHandle.getBytes();
                    if (rem > 0) {
                        budget.releaseDecodePages(otherHandle, rem);
                    }
                    budget.unregister(otherHandle);
                }
                if (isOpen) {
                    segment.stop();
                    CairoException.rethrowCleanupFailure(segment.release(null));
                }
                Misc.free(segment);
                tracker.getBudget().reset();
                context.setMemoryTracker(prevTracker);
                Misc.free(tracker);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testDriver0LaunchDeferredWhileOwnerDrivesAndLaunchedOnOwnerLeave() throws Exception {
        // Use a deterministic constant NanosecondClock so isYieldDue() never flakes under CI load or GC pauses.
        final DefaultTestCairoConfiguration fixedClockCfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public @NotNull NanosecondClock getNanosecondClock() {
                return () -> 1_000L;
            }

            @Override
            public ScanReadMode getBatchReadMode() {
                return ScanReadMode.MMAP;
            }
        };
        assertMemoryLeak(() -> {
            final int workers = 4;
            final TestWorkerPool pool = new TestWorkerPool("batch-driver0-defer", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // 200_000 rows exceeds LEAD_ROWS (131_072) so activeDriverCount == workers + 1 == 5 with !isLeading.
                engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(200_000))", context);
                context.setQueryEngine(QueryEngine.BATCH);
                final FiberRuntime runtime = pool.getFiberRuntime();
                final CountDownLatch held = new CountDownLatch(workers);
                final CountDownLatch release = new CountDownLatch(1);
                for (int i = 0; i < workers; i++) {
                    Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                        @Override
                        protected boolean runStep() {
                            held.countDown();
                            try {
                                Assert.assertTrue(release.await(20, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                            return true;
                        }
                    }));
                }
                Assert.assertTrue(held.await(10, TimeUnit.SECONDS));
                try {
                    // Part A: LocalSinks (GROUP BY / sum) -> owner drives driver 0 to DONE directly,
                    // launching only drivers 1..4 (exactly workers launches, zero launch for driver 0).
                    try (RecordCursorFactory factory = compiler.compile("SELECT count(*), sum(v) FROM t", context).getRecordCursorFactory()) {
                        final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(200_000L, cursor.getRecord().getLong(0));
                            Assert.assertEquals(20_000_100_000L, cursor.getRecord().getLong(1));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED) - launchesBefore;
                        Assert.assertEquals("driver 0 must not launch while owner drives it to completion", workers, launches);
                    }

                    // Part B: OrderedGather -> owner drives driver 0 until first batch yields, then launches driver 0
                    // onto the worker pool cleanly when leaving it.
                    try (RecordCursorFactory factory = compiler.compile("SELECT v FROM t WHERE v > 0", context).getRecordCursorFactory()) {
                        final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1L, cursor.getRecord().getLong(0));
                            final long launchesAfterFirstBatch = runtime.getLaunchCount(LaunchResult.LAUNCHED) - launchesBefore;
                            Assert.assertEquals("driver 0 must launch once owner leaves after first batch", workers + 1L, launchesAfterFirstBatch);
                            release.countDown();
                            long rows = 1;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals(200_000L, rows);
                        }
                    }
                } finally {
                    release.countDown();
                }
            }, fixedClockCfg, LOG);
        });
    }

    @Test(timeout = 30_000)
    public void testMorselSchedulerBoundedWindowWakeupsAndFastPathFailure() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) ->
                BatchWhiteBoxVerifiers.verifyMorselSchedulerBoundedWindowWakeupsAndFastPathFailure(engine, context));
    }

    @Test(timeout = 30_000)
    public void testWorkerDriverYieldSignalsOwner() throws Exception {
        final AtomicLong clockTicks = new AtomicLong(1_000L);
        final DefaultTestCairoConfiguration cfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public @NotNull NanosecondClock getNanosecondClock() {
                return clockTicks::get;
            }
        };
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("batch-yield-signal", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    context.setQueryEngine(QueryEngine.BATCH);
                    BatchWhiteBoxVerifiers.verifyWorkerDriverYieldSignalsOwner(engine, context, clockTicks);
                },
                cfg,
                LOG
        ));
    }

    private static DriverSegment findDriverSegment(BatchRecordCursorFactory factory) {
        return factory.getOpenedExecutionForTesting().getSegmentForTesting(0);
    }

    private static SegmentInput newEmptySegmentInput() {
        return new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return -1;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        return false;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        return null;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
    }

    private static MemoryTracker newLimitedTracker(long limitBytes) {
        return new MemoryTracker() {
            {
                Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limitBytes);
            }

            @Override
            public void close() {
                if (nativeAddress() != 0) {
                    destroyNativeBlock();
                }
            }

            @Override
            public long getQueryId() {
                return 0;
            }

            @Override
            public MemoryTrackerWorkload getWorkload() {
                return MemoryTrackerWorkload.QUERY;
            }
        };
    }

    private static BatchSource newLongBatchSource(
            BatchView srcView,
            AtomicInteger remainingBatches,
            @Nullable ErrorSupplier errorOnEmpty
    ) {
        return new BatchSource() {
            @Override
            public void beginOpen(BatchOpen open) {
                srcView.open(open.getExecutionContext().getMemoryTracker());
            }

            @Override
            public void close() {
                Misc.free(srcView);
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return null;
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return null;
            }

            @Override
            public @Nullable BatchView next() {
                if (remainingBatches.getAndDecrement() <= 0) {
                    if (errorOnEmpty != null) {
                        throw errorOnEmpty.get();
                    }
                    return null;
                }
                writeSingleLong(srcView, 42L);
                return srcView;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return srcView.release(failure);
            }
        };
    }

    private static GenericRecordMetadata newSingleLongMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        return metadata;
    }

    private static SegmentPreparation.Host newStubHost() {
        return new SegmentPreparation.Host() {
            @Override
            public boolean canPrepareAhead() {
                return true;
            }

            @Override
            public int getActiveDriverCount() {
                return 2;
            }

            @Override
            public long getDriverMaxTimestamp() {
                return Long.MAX_VALUE;
            }

            @Override
            public @Nullable MorselScan getDriverScan() {
                return null;
            }

            @Override
            public void useOneDriver() {
            }

            @Override
            public void useOwner() {
            }
        };
    }

    private static SegmentPreparation newSuspendingFailingPrep(
            @Nullable RuntimeException waitCloseErr,
            @Nullable RuntimeException stopErr,
            AtomicInteger stopCalls
    ) {
        return new SegmentPreparation() {
            @Override
            public boolean canOverlap() {
                return true;
            }

            @Override
            public boolean isPassable() {
                return true;
            }

            @Override
            public boolean prepare(Host host) {
                TaskWait.current().accept(new TaskWait() {
                    @Override
                    public void arm(Runnable wake) {
                    }

                    @Override
                    public void close() {
                        if (waitCloseErr != null) {
                            throw waitCloseErr;
                        }
                    }

                    @Override
                    public int getReason() {
                        return FiberWaitCoordinator.REASON_NONE;
                    }
                });
                throw QueryPendingException.INSTANCE;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public void stop() {
                stopCalls.incrementAndGet();
                if (stopErr != null) {
                    throw stopErr;
                }
            }
        };
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void verifyOrderedGatherEvictionCase(CairoEngine engine, SqlExecutionContext context, int mode) throws Exception {
        final long limitBytes = 4L << 20;
        // 500 KiB per driver fits 2 drivers simultaneously (1 MiB <= limit/2 - unit = 1.5 MiB), so both
        // head (driver 0 in headWaiters) and non-head (driver 1 in waiters WAIT_HEAD) park holding pages.
        final long segAPageBytes = 500_000L;
        final long segBPageBytes = 1_500_000L;
        final int batchesPerMorsel = 65; // > OrderedGather.MAX_SLOT_LEASES (64), forces park on 65th batch
        final GenericRecordMetadata metadata = newSingleLongMetadata();
        final AtomicInteger claimedMorsels = new AtomicInteger();
        final CountDownLatch bothParked = new CountDownLatch(1);
        final CountDownLatch segBWoken = new CountDownLatch(1);
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return -1;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    private final BufferPool sourcePool = new BufferPool();
                    private final BatchView view = new BatchView(1, 1, sourcePool);
                    private int batchInMorsel;
                    private int morsel = -1;
                    private boolean windowPending;

                    @Override
                    public void beginOpen(BatchOpen open) {
                        sourcePool.open(open.getExecutionContext().getMemoryTracker());
                        view.open(open.getExecutionContext().getMemoryTracker());
                        morsel = -1;
                        batchInMorsel = 0;
                        windowPending = false;
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        final int next = claimedMorsels.getAndIncrement();
                        if (next >= 2) {
                            return false;
                        }
                        morsel = next;
                        batchInMorsel = 0;
                        windowPending = true;
                        return true;
                    }

                    @Override
                    public void close() {
                        CairoException.rethrowCleanupFailure(sourcePool.release(Misc.freeBestEffort(null, view)));
                    }

                    @Override
                    public int getBatchRows() {
                        return 1;
                    }

                    @Override
                    public void limitWindow(int rows) {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        if (batchInMorsel >= batchesPerMorsel) {
                            return null;
                        }
                        windowPending = false;
                        writeSingleLong(view, (long) morsel * 1_000L + batchInMorsel);
                        batchInMorsel++;
                        return view;
                    }

                    @Override
                    public long pendingPageBytes(int windowRows) {
                        return segAPageBytes;
                    }

                    @Override
                    public int pendingWindowRows() {
                        return windowPending ? 1 : 0;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return sourcePool.release(view.release(failure));
                    }

                    @Override
                    public long windowRowBytes() {
                        return Long.BYTES;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(2);
        stages.add(new ObjList<>());
        stages.add(new ObjList<>());
        final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final MemoryTracker prevTracker = context.getMemoryTracker();
        final MemoryTracker tracker = newLimitedTracker(limitBytes);
        final BatchTestHooks hooks = engine.getBatchTestHooks();
        final QueryBudget.Handle segBHandle = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, new Object());
        final QueryBudget.CapacityWaiter segBWaiter = new QueryBudget.CapacityWaiter() {
            @Override
            public boolean isWaitingForDecodePages() {
                return segBWoken.getCount() > 0;
            }

            @Override
            public boolean onCapacityReleased() {
                if (tracker.getBudget().availableDecodePageBytes(true) >= segBPageBytes) {
                    segBWoken.countDown();
                    return false;
                }
                return true;
            }
        };
        boolean isSegBRegistered = false;
        boolean isSegBHeld = false;
        boolean isSegmentOpen = false;
        context.setMemoryTracker(tracker);
        hooks.setSmallDataShared(true);
        hooks.setGatherWaitObserver(count -> {
            if (count >= 2) {
                bothParked.countDown();
            }
        });
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                isSegmentOpen = true;
                open.finish();
            }
            Assert.assertTrue("expected OrderedGather for 2-driver ordered segment", BatchTestHooks.isOrderedGather(segment));
            // Start both drivers directly without taking a batch first so both fill MAX_SLOT_LEASES (64)
            // leases in their respective slots and park on the 65th batch while holding decode pages.
            BatchTestHooks.startSegmentDrivers(segment);
            Assert.assertTrue("drivers did not park in OrderedGather [mode=" + mode + ']', bothParked.await(20, TimeUnit.SECONDS));
            final QueryBudget budget = tracker.getBudget();
            Assert.assertEquals("expected both drivers holding decode pages [mode=" + mode + ']', 2 * segAPageBytes, budget.getDecodePageBytes());
            // Apply mode-specific non-worker / paused / pre-woken conditions before eviction
            if (mode == 1 || mode == 3) {
                BatchTestHooks.runSegmentOnOwner(segment);
            } else if (mode == 2) {
                segment.setDeliveryPausedForTesting(true, false);
            }
            if (mode == 4) {
                // Delayed ABA eviction on both drivers while isEvictingPages == false
                BatchTestHooks.evictDriverInPlace(segment, 0);
                BatchTestHooks.evictDriverInPlace(segment, 1);
                Assert.assertEquals("expected 0 decode pages after delayed ABA eviction", 0L, budget.getDecodePageBytes());
            } else {
                if (mode == 3) {
                    // Pre-wake driver 0 to READY while owner-only before eviction runs
                    Assert.assertTrue("expected owner-only driver 0 to wake from IDLE_KEEPING_PAGES to READY", BatchTestHooks.wakeDriverIfParked(segment, 0));
                }
                budget.register(segBHandle);
                isSegBRegistered = true;
                Assert.assertFalse("expected segment B decode reservation to block [mode=" + mode + ']', budget.reserveDecodePages(segBHandle, segBPageBytes, false, true, true, segBWaiter));
                budget.evictParkedPages();
                Assert.assertTrue("OrderedGather.evictParkedPages() deadlocked [mode=" + mode + ']', segBWoken.await(20, TimeUnit.SECONDS));
                Assert.assertEquals("expected 0 decode page bytes after eviction [mode=" + mode + ']', 0L, budget.getDecodePageBytes());
                Assert.assertTrue("expected segment B decode reservation to succeed after eviction [mode=" + mode + ']', budget.reserveDecodePages(segBHandle, segBPageBytes, false, true, true, null));
                isSegBHeld = true;
                if (budget.releaseDecodePages(segBHandle, segBPageBytes)) {
                    budget.wakeCapacityWaiters();
                }
                isSegBHeld = false;
                budget.unregister(segBHandle);
                isSegBRegistered = false;
            }
            if (mode == 2) {
                segment.setDeliveryPausedForTesting(false, false);
            }
            // Drain all 2 * 65 = 130 rows in exact morsel order
            int seen = 0;
            BatchView batch;
            while ((batch = segment.next()) != null) {
                for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                    final int expectedMorsel = seen / batchesPerMorsel;
                    final int expectedInMorsel = seen % batchesPerMorsel;
                    final long expectedVal = expectedMorsel * 1_000L + expectedInMorsel;
                    final ColumnView col = batch.getColumn(0);
                    final long actualVal = Unsafe.getLong(col.getDataAddress() + ((long) col.physicalRow(r) << 3));
                    Assert.assertEquals("order/value mismatch [mode=" + mode + ", seen=" + seen + ']', expectedVal, actualVal);
                    seen++;
                }
            }
            Assert.assertEquals("unexpected row count [mode=" + mode + ']', 2 * batchesPerMorsel, seen);
        } finally {
            hooks.setGatherWaitObserver(null);
            hooks.setSmallDataShared(false);
            Throwable cleanup = null;
            if (isSegBHeld) {
                try {
                    if (tracker.getBudget().releaseDecodePages(segBHandle, segBPageBytes)) {
                        tracker.getBudget().wakeCapacityWaiters();
                    }
                } catch (Throwable th) {
                    cleanup = Misc.foldCleanupFailure(cleanup, th);
                }
            }
            if (isSegBRegistered) {
                try {
                    tracker.getBudget().cancelCapacityWait(segBWaiter);
                    tracker.getBudget().unregister(segBHandle);
                } catch (Throwable th) {
                    cleanup = Misc.foldCleanupFailure(cleanup, th);
                }
            }
            if (isSegmentOpen) {
                segment.stop();
                cleanup = segment.release(cleanup);
            }
            Misc.free(segment);
            tracker.getBudget().reset();
            context.setMemoryTracker(prevTracker);
            Misc.free(tracker);
            CairoException.rethrowCleanupFailure(cleanup);
        }
    }

    /**
     * Verifies that when {@code SegmentInput#canClaimAtOnce} returns {@code true} and fast-path {@code claimNext()}
     * throws a fault on morsel 2, {@code MorselScheduler.claimOnce()} delivers morsels 0..1 in order, reports the
     * fault cleanly, wakes all waiting drivers, and leaks nothing.
     */
    @Test
    public void testFastClaimFaultDeliversOrderedErrorAndWakesWaiters() throws Exception {
        assertOnWorkers(4, (db, compiler, context) -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final AtomicInteger nextMorsel = new AtomicInteger();
            final SegmentInput input = new SegmentInput() {
                @Override
                public void beginOpen(BatchOpen open) {
                    nextMorsel.set(0);
                }

                @Override
                public long calculateSize() {
                    return -1;
                }

                @Override
                public void close() {
                }

                @Override
                public DriverSource newDriverSource(int driver) {
                    return new DriverSource() {
                        private final BufferPool sourcePool = new BufferPool();
                        private final BatchView view = new BatchView(1, 1, sourcePool);
                        private int morsel = -1;
                        private boolean isEmitted;

                        @Override
                        public void beginOpen(BatchOpen open) {
                            sourcePool.open(open.getExecutionContext().getMemoryTracker());
                            view.open(open.getExecutionContext().getMemoryTracker());
                            morsel = -1;
                            isEmitted = true;
                        }

                        @Override
                        public boolean canClaimAtOnce(int phase) {
                            return true;
                        }

                        @Override
                        public boolean claimNext(int phase, int maxRows) {
                            final int m = nextMorsel.getAndIncrement();
                            if (m == 2) {
                                throw CairoException.nonCritical().put("fast-claim fault");
                            }
                            if (m >= 6) {
                                return false;
                            }
                            morsel = m;
                            isEmitted = false;
                            return true;
                        }

                        @Override
                        public void close() {
                            CairoException.rethrowCleanupFailure(sourcePool.release(Misc.freeBestEffort(null, view)));
                        }

                        @Override
                        public int getBatchRows() {
                            return 1;
                        }

                        @Override
                        public @Nullable BatchView next() {
                            if (isEmitted) {
                                return null;
                            }
                            isEmitted = true;
                            writeSingleLong(view, morsel * 10L);
                            return view;
                        }

                        @Override
                        public @Nullable Throwable release(@Nullable Throwable failure) {
                            return sourcePool.release(view.release(failure));
                        }
                    };
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public long reportedSize() {
                    return -1;
                }

                @Override
                public void stop() {
                }
            };
            final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(4);
            for (int i = 0; i < 4; i++) {
                stages.add(new ObjList<>());
            }
            final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(db.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
            final BatchTestHooks hooks = db.getBatchTestHooks();
            hooks.setSmallDataShared(true);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    open.finish();
                }
                final IntList seen = new IntList();
                try {
                    BatchView batch;
                    while ((batch = segment.next()) != null) {
                        for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                            final ColumnView col = batch.getColumn(0);
                            seen.add((int) Unsafe.getLong(col.getDataAddress() + ((long) col.physicalRow(r) << 3)));
                        }
                    }
                    Assert.fail("expected fast-claim fault");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "fast-claim fault");
                }
                Assert.assertEquals(2, seen.size());
                Assert.assertEquals(0, seen.getQuick(0));
                Assert.assertEquals(10, seen.getQuick(1));
            } finally {
                hooks.setSmallDataShared(false);
                segment.stop();
                final Throwable cleanup = segment.release(null);
                Misc.free(segment);
                CairoException.rethrowCleanupFailure(cleanup);
            }
        });
    }

    /**
     * Verifies {@link LateRows#isSolo()} wakes at most one driver to execute the solo late-rows phase and properly
     * propagates both errors and circuit-breaker cancellation without leaving parked waiters behind.
     */
    @Test
    public void testSoloLateRowsWakesSingleDriverAndPropagatesErrorAndCancel() throws Exception {
        assertOnWorkers(4, (db, compiler, context) -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            for (int mode = 0; mode < 3; mode++) {
                final int runMode = mode; // 0 = normal, 1 = error in claimNext, 2 = cancel during solo phase
                final AtomicInteger inputMorsels = new AtomicInteger();
                final AtomicInteger lateClaims = new AtomicInteger();
                final Set<Integer> soloDrivers = ConcurrentHashMap.newKeySet();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
                final SqlExecutionContext runCtx = runMode == 2
                        ? new SqlExecutionContextImpl(db, 4).with(context.getSecurityContext(), null, null, -1, breaker)
                        : context;
                if (runMode == 2) {
                    ((SqlExecutionContextImpl) runCtx).setQueryEngine(QueryEngine.BATCH);
                }
                final SegmentInput input = new SegmentInput() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                        inputMorsels.set(0);
                    }

                    @Override
                    public long calculateSize() {
                        return -1;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public DriverSource newDriverSource(int driver) {
                        return new DriverSource() {
                            private final BufferPool sourcePool = new BufferPool();
                            private final BatchView view = new BatchView(1, 1, sourcePool);
                            private int morsel = -1;
                            private boolean isEmitted = true;

                            @Override
                            public void beginOpen(BatchOpen open) {
                                sourcePool.open(open.getExecutionContext().getMemoryTracker());
                                view.open(open.getExecutionContext().getMemoryTracker());
                                morsel = -1;
                                isEmitted = true;
                            }

                            @Override
                            public boolean canClaimAtOnce(int phase) {
                                return true;
                            }

                            @Override
                            public boolean claimNext(int phase, int maxRows) {
                                final int m = inputMorsels.getAndIncrement();
                                if (m >= 4) {
                                    return false;
                                }
                                morsel = m;
                                isEmitted = false;
                                return true;
                            }

                            @Override
                            public void close() {
                                CairoException.rethrowCleanupFailure(sourcePool.release(Misc.freeBestEffort(null, view)));
                            }

                            @Override
                            public int getBatchRows() {
                                return 1;
                            }

                            @Override
                            public @Nullable BatchView next() {
                                if (isEmitted) {
                                    return null;
                                }
                                isEmitted = true;
                                writeSingleLong(view, morsel + 1L);
                                return view;
                            }

                            @Override
                            public @Nullable Throwable release(@Nullable Throwable failure) {
                                return sourcePool.release(view.release(failure));
                            }
                        };
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    public long reportedSize() {
                        return -1;
                    }

                    @Override
                    public void stop() {
                    }
                };
                final LateRows soloLate = new LateRows() {
                    @Override
                    public boolean hasExternalRows() {
                        return false;
                    }

                    @Override
                    public boolean isSolo() {
                        return true;
                    }

                    @Override
                    public Reader newReader(int driver) {
                        return new Reader() {
                            private boolean isEmitted = true;

                            @Override
                            public boolean claimNext() {
                                soloDrivers.add(driver);
                                if (lateClaims.getAndIncrement() > 0) {
                                    return false;
                                }
                                if (runMode == 1) {
                                    throw CairoException.nonCritical().put("solo late fault");
                                }
                                if (runMode == 2) {
                                    breaker.cancel();
                                }
                                isEmitted = false;
                                return true;
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public int getEntryStage() {
                                return 1;
                            }

                            @Override
                            public boolean next(BatchView output) {
                                if (isEmitted) {
                                    return false;
                                }
                                isEmitted = true;
                                writeSingleLong(output, 999L);
                                return true;
                            }

                            @Override
                            public void open(BatchOpen open) {
                                isEmitted = true;
                            }

                            @Override
                            public @Nullable Throwable release(@Nullable Throwable failure) {
                                return failure;
                            }
                        };
                    }

                    @Override
                    public void open(SqlExecutionContext executionContext) {
                        lateClaims.set(0);
                    }
                };
                final SegmentSpec spec = new SegmentSpec();
                spec.addLateRows(soloLate, 1, -1);
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(4);
                for (int i = 0; i < 4; i++) {
                    final ObjList<BatchOperator> ops = new ObjList<>(1);
                    ops.add(new BaseSingleColOperator());
                    stages.add(ops);
                }
                final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), spec, null);
                final DriverSegment segment = new DriverSegment(db.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
                final BatchTestHooks hooks = db.getBatchTestHooks();
                hooks.setSmallDataShared(true);
                try {
                    try (BatchOpen open = new BatchOpen(runCtx)) {
                        segment.beginOpen(open);
                        open.finish();
                    }
                    final IntList seen = new IntList();
                    if (runMode == 0) {
                        BatchView batch;
                        while ((batch = segment.next()) != null) {
                            for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                                final ColumnView col = batch.getColumn(0);
                                seen.add((int) Unsafe.getLong(col.getDataAddress() + ((long) col.physicalRow(r) << 3)));
                            }
                        }
                        Assert.assertEquals(5, seen.size());
                        Assert.assertEquals(999, seen.getQuick(4));
                        Assert.assertEquals("solo late phase must run on exactly one driver", 1, soloDrivers.size());
                    } else {
                        try {
                            while (segment.next() != null) {
                                // drain until fault or cancel
                            }
                            Assert.fail("expected failure in mode=" + runMode);
                        } catch (CairoException expected) {
                            if (runMode == 1) {
                                TestUtils.assertContains(expected.getFlyweightMessage(), "solo late fault");
                            } else {
                                Assert.assertTrue(expected.isInterruption());
                            }
                        }
                        Assert.assertEquals("solo late phase must still enter at most one driver", 1, soloDrivers.size());
                    }
                } finally {
                    hooks.setSmallDataShared(false);
                    segment.stop();
                    final Throwable cleanup = segment.release(null);
                    Misc.free(segment);
                    if (runMode == 2) {
                        ((SqlExecutionContextImpl) runCtx).close();
                    }
                    CairoException.rethrowCleanupFailure(cleanup);
                }
            }
        });
    }

    /**
     * Exercises {@code LocalSinks.finishNext()} parking a driver directly inside its monitor when a round has fewer
     * remaining parts than drivers and returning {@code Finish.DONE} immediately when the final {@code combine()}
     * returns 0 parts.
     */
    @Test
    public void testLocalSinksFinishNextParksOnIncompleteRoundAndEndsOnZeroParts() throws Exception {
        assertOnWorkers(3, (db, compiler, context) -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final AtomicInteger nextMorsel = new AtomicInteger();
            final AtomicInteger combineRound = new AtomicInteger();
            final AtomicInteger mergedParts = new AtomicInteger();
            final CountDownLatch part0Entered = new CountDownLatch(1);
            final CountDownLatch part1Completed = new CountDownLatch(1);
            final SegmentInput input = new SegmentInput() {
                @Override
                public void beginOpen(BatchOpen open) {
                    nextMorsel.set(0);
                }

                @Override
                public long calculateSize() {
                    return -1;
                }

                @Override
                public void close() {
                }

                @Override
                public DriverSource newDriverSource(int driver) {
                    return new DriverSource() {
                        private final BufferPool sourcePool = new BufferPool();
                        private final BatchView view = new BatchView(1, 1, sourcePool);
                        private boolean isEmitted = true;

                        @Override
                        public void beginOpen(BatchOpen open) {
                            sourcePool.open(open.getExecutionContext().getMemoryTracker());
                            view.open(open.getExecutionContext().getMemoryTracker());
                            isEmitted = true;
                        }

                        @Override
                        public boolean canClaimAtOnce(int phase) {
                            return true;
                        }

                        @Override
                        public boolean claimNext(int phase, int maxRows) {
                            if (nextMorsel.getAndIncrement() >= 6) {
                                return false;
                            }
                            isEmitted = false;
                            return true;
                        }

                        @Override
                        public void close() {
                            CairoException.rethrowCleanupFailure(sourcePool.release(Misc.freeBestEffort(null, view)));
                        }

                        @Override
                        public int getBatchRows() {
                            return 1;
                        }

                        @Override
                        public @Nullable BatchView next() {
                            if (isEmitted) {
                                return null;
                            }
                            isEmitted = true;
                            writeSingleLong(view, 1L);
                            return view;
                        }

                        @Override
                        public @Nullable Throwable release(@Nullable Throwable failure) {
                            return sourcePool.release(view.release(failure));
                        }
                    };
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public long reportedSize() {
                    return -1;
                }

                @Override
                public void stop() {
                }
            };
            final PipelineSink sink = new PipelineSink() {
                @Override
                public int combine() {
                    return combineRound.getAndIncrement() == 0 ? 2 : 0;
                }

                @Override
                public boolean merge(int part, int driver) {
                    if (part == 0) {
                        part0Entered.countDown();
                        TestUtils.await(part1Completed);
                    } else if (part == 1) {
                        TestUtils.await(part0Entered);
                        part1Completed.countDown();
                    }
                    mergedParts.incrementAndGet();
                    return true;
                }

                @Override
                public void push(int driver, int ordinal, BatchView batch) {
                }
            };
            final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(3);
            for (int i = 0; i < 3; i++) {
                stages.add(new ObjList<>());
            }
            final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(db.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, true);
            final BatchTestHooks hooks = db.getBatchTestHooks();
            hooks.setSmallDataShared(true);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    open.finish();
                }
                segment.deliverLocally(sink);
                Assert.assertNull(segment.next());
                Assert.assertEquals(2, mergedParts.get());
                Assert.assertEquals(2, combineRound.get());
            } finally {
                hooks.setSmallDataShared(false);
                segment.stop();
                final Throwable cleanup = segment.release(null);
                Misc.free(segment);
                CairoException.rethrowCleanupFailure(cleanup);
            }
        });
    }

    /**
     * Exercises {@code LeaseDrainer} draining leases under high multi-driver contention inside {@code OrderedGather},
     * both during full ordered consumption and mid-stream error teardown, verifying exact row order and zero leaks.
     */
    @Test
    public void testLeaseDrainerHighContentionDrainsWithoutStarvationOrLeak() throws Exception {
        assertOnWorkers(4, (db, compiler, context) -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final int morsels = 12;
            final int batchesPerMorsel = 24;
            for (boolean isFailingMidStream : new boolean[]{false, true}) {
                final AtomicInteger claimed = new AtomicInteger();
                final SegmentInput input = new SegmentInput() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                        claimed.set(0);
                    }

                    @Override
                    public long calculateSize() {
                        return -1;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public DriverSource newDriverSource(int driver) {
                        return new DriverSource() {
                            private final BufferPool sourcePool = new BufferPool();
                            private final BatchView view = new BatchView(1, 1, sourcePool);
                            private int batchIndex;
                            private int morsel = -1;

                            @Override
                            public void beginOpen(BatchOpen open) {
                                sourcePool.open(open.getExecutionContext().getMemoryTracker());
                                view.open(open.getExecutionContext().getMemoryTracker());
                                morsel = -1;
                                batchIndex = batchesPerMorsel;
                            }

                            @Override
                            public boolean canClaimAtOnce(int phase) {
                                return true;
                            }

                            @Override
                            public boolean claimNext(int phase, int maxRows) {
                                final int m = claimed.getAndIncrement();
                                if (m >= morsels) {
                                    return false;
                                }
                                morsel = m;
                                batchIndex = 0;
                                return true;
                            }

                            @Override
                            public void close() {
                                CairoException.rethrowCleanupFailure(sourcePool.release(Misc.freeBestEffort(null, view)));
                            }

                            @Override
                            public int getBatchRows() {
                                return 1;
                            }

                            @Override
                            public @Nullable BatchView next() {
                                if (batchIndex >= batchesPerMorsel) {
                                    return null;
                                }
                                if (isFailingMidStream && morsel == 5 && batchIndex == 10) {
                                    throw CairoException.nonCritical().put("mid-stream drain fault");
                                }
                                writeSingleLong(view, (long) morsel * 1_000L + batchIndex);
                                batchIndex++;
                                return view;
                            }

                            @Override
                            public @Nullable Throwable release(@Nullable Throwable failure) {
                                return sourcePool.release(view.release(failure));
                            }
                        };
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }

                    @Override
                    public long reportedSize() {
                        return -1;
                    }

                    @Override
                    public void stop() {
                    }
                };
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(4);
                for (int i = 0; i < 4; i++) {
                    stages.add(new ObjList<>());
                }
                final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
                final DriverSegment segment = new DriverSegment(db.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
                final BatchTestHooks hooks = db.getBatchTestHooks();
                hooks.setSmallDataShared(true);
                try {
                    try (BatchOpen open = new BatchOpen(context)) {
                        segment.beginOpen(open);
                        open.finish();
                    }
                    int seen = 0;
                    if (!isFailingMidStream) {
                        BatchView batch;
                        while ((batch = segment.next()) != null) {
                            for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                                final long expected = (seen / batchesPerMorsel) * 1_000L + (seen % batchesPerMorsel);
                                final ColumnView col = batch.getColumn(0);
                                Assert.assertEquals(expected, Unsafe.getLong(col.getDataAddress() + ((long) col.physicalRow(r) << 3)));
                                seen++;
                            }
                        }
                        Assert.assertEquals(morsels * batchesPerMorsel, seen);
                    } else {
                        try {
                            BatchView batch;
                            while ((batch = segment.next()) != null) {
                                seen += batch.getRowCount();
                            }
                            Assert.fail("expected mid-stream drain fault");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "mid-stream drain fault");
                        }
                        Assert.assertEquals(5 * batchesPerMorsel + 10, seen);
                    }
                } finally {
                    hooks.setSmallDataShared(false);
                    segment.stop();
                    final Throwable cleanup = segment.release(null);
                    Misc.free(segment);
                    CairoException.rethrowCleanupFailure(cleanup);
                }
            }
        });
    }

    /**
     * Verifies {@link TaskWait#awaitInPlace(TaskWait, long)}, {@link TaskWaitRegistration#takeLocalWakeNanos()},
     * and {@link ProgressWait} scope cancellation across expiry, progress signals, already-armed guard, stopped
     * {@link TimerShards}, pinned fiber fallback, and primary/supplemental {@link SuspensionScope} cancellation.
     */
    @Test
    public void testTaskWaitLocalWakeNanosAndProgressWaitScopeCancellation() throws Exception {
        final TimerShards timers = new TimerShards(1, "test-local-wake", LOG);
        timers.start();
        try {
            final AsyncQueryProgressState progress = new AsyncQueryProgressState();
            final long v0 = progress.getVersion();
            final TaskWaitRegistration reg = new TaskWaitRegistration((coord, token) -> progress.register(coord, token, v0));

            // 1. Local wake timeout expires cleanly with REASON_TIMER on OS thread
            reg.of(timers, MillisecondClockImpl.INSTANCE, 15, null, CancellationBinding.NO_GENERATION, null, CancellationBinding.NO_GENERATION);
            final long localNanos = reg.takeLocalWakeNanos();
            Assert.assertEquals(15_000_000L, localNanos);
            final long t0 = System.nanoTime();
            final int expiredReason = TaskWait.awaitInPlace(reg, localNanos);
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            reg.close();
            Assert.assertEquals(FiberWaitCoordinator.REASON_TIMER, expiredReason);
            Assert.assertTrue("expected >= 10ms park, got " + elapsedMs + "ms", elapsedMs >= 10);

            // 2. Progress signal wakes awaitInPlace before timeout with REASON_PROGRESS
            final long v1 = progress.getVersion();
            final TaskWaitRegistration signalReg = new TaskWaitRegistration((coord, token) -> progress.register(coord, token, v1));
            signalReg.of(timers, MillisecondClockImpl.INSTANCE, 2_000, null, CancellationBinding.NO_GENERATION, null, CancellationBinding.NO_GENERATION);
            final long longTimeout = signalReg.takeLocalWakeNanos();
            Assert.assertEquals(2_000_000_000L, longTimeout);
            final CountDownLatch armed = new CountDownLatch(1);
            final Thread waker = new Thread(() -> {
                TestUtils.await(armed);
                progress.signalProgress();
            });
            waker.start();
            try {
                final TaskWaitRegistration armedSignalReg = new TaskWaitRegistration((coord, token) -> {
                    final boolean ok = progress.register(coord, token, v1);
                    armed.countDown();
                    return ok;
                });
                armedSignalReg.of(timers, MillisecondClockImpl.INSTANCE, 2_000, null, CancellationBinding.NO_GENERATION, null, CancellationBinding.NO_GENERATION);
                final long wakeNanos = armedSignalReg.takeLocalWakeNanos();
                final int wokenReason = TaskWait.awaitInPlace(armedSignalReg, wakeNanos);
                armedSignalReg.close();
                Assert.assertEquals(FiberWaitCoordinator.REASON_PROGRESS, wokenReason);
            } finally {
                waker.join(5_000);
                signalReg.close();
            }

            // 3. takeLocalWakeNanos() rejects calling while already armed
            final long v2 = progress.getVersion();
            final TaskWaitRegistration armedReg = new TaskWaitRegistration((coord, token) -> progress.register(coord, token, v2));
            armedReg.of(timers, MillisecondClockImpl.INSTANCE, 50, null, CancellationBinding.NO_GENERATION, null, CancellationBinding.NO_GENERATION);
            armedReg.arm(() -> {
            });
            try {
                armedReg.takeLocalWakeNanos();
                Assert.fail("expected IllegalStateException when already armed");
            } catch (IllegalStateException expected) {
                TestUtils.assertContains(expected.getMessage(), "already armed");
            } finally {
                armedReg.close();
            }

            // 4. Pinned fiber falling back to OS-thread park lazily initializes deadline instead of returning immediately
            final TestWorkerPool fiberPool = new TestWorkerPool(1, WorkerPoolMode.FIBER_HOST);
            fiberPool.start(LOG);
            final FiberRuntime runtime = fiberPool.getFiberRuntime();
            final CountDownLatch fiberDone = new CountDownLatch(1);
            final AtomicInteger pinnedReason = new AtomicInteger(-1);
            final AtomicReference<Throwable> fiberErr = new AtomicReference<>();
            final AtomicInteger pinnedElapsedMs = new AtomicInteger(-1);
            try {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        try {
                            final long vf = progress.getVersion();
                            final TaskWaitRegistration pinnedReg = new TaskWaitRegistration((coord, token) -> progress.register(coord, token, vf));
                            pinnedReg.of(null, null, 0, null, CancellationBinding.NO_GENERATION, null, CancellationBinding.NO_GENERATION);
                            jdk.internal.vm.Continuation.pin();
                            try {
                                final long start = System.nanoTime();
                                final int r = TaskWait.awaitInPlace(pinnedReg, 20_000_000L);
                                pinnedElapsedMs.set((int) ((System.nanoTime() - start) / 1_000_000L));
                                pinnedReason.set(r);
                            } finally {
                                jdk.internal.vm.Continuation.unpin();
                            }
                            pinnedReg.close();
                        } catch (Throwable th) {
                            fiberErr.set(th);
                        } finally {
                            fiberDone.countDown();
                        }
                        return true;
                    }
                }));
                Assert.assertTrue("pinned fiber task timed out", fiberDone.await(10, TimeUnit.SECONDS));
                Assert.assertNull(fiberErr.get());
                Assert.assertEquals(FiberWaitCoordinator.REASON_TIMER, pinnedReason.get());
                Assert.assertTrue("pinned fiber must honor timeout lazily, elapsed=" + pinnedElapsedMs.get() + "ms", pinnedElapsedMs.get() >= 10);
            } finally {
                fiberPool.halt();
            }

            // 5. Stopped TimerShards: takeLocalWakeNanos() returns 0 leaving timers intact so arm() fires REASON_SHUTDOWN
            timers.halt();
            final long v3 = progress.getVersion();
            final TaskWaitRegistration stoppedReg = new TaskWaitRegistration((coord, token) -> progress.register(coord, token, v3));
            stoppedReg.of(timers, MillisecondClockImpl.INSTANCE, 50, null, CancellationBinding.NO_GENERATION, null, CancellationBinding.NO_GENERATION);
            Assert.assertEquals(0L, stoppedReg.takeLocalWakeNanos());
            final int shutdownReason = TaskWait.awaitInPlace(stoppedReg, 0L);
            stoppedReg.close();
            Assert.assertEquals(FiberWaitCoordinator.REASON_SHUTDOWN, shutdownReason);
        } finally {
            timers.halt();
        }

        // 6. ProgressWait checks primary & supplemental SuspensionScope cancellation even when progress already changed
        assertMemoryLeak(() -> {
            final AsyncQueryProgressState state = new AsyncQueryProgressState();
            try (ProgressWait wait = new ProgressWait(state)) {
                wait.of(sqlExecutionContext);
                final FiberCancellationSignal primary = new FiberCancellationSignal();
                final FiberCancellationSignal supplemental = new FiberCancellationSignal();

                // Primary cancelled + progress already changed
                wait.observe();
                state.signalProgress();
                primary.cancel();
                SuspensionScope.enterCancellationSignal(primary, primary.getGeneration());
                try {
                    try {
                        wait.await();
                        Assert.fail("expected queryCancelled from primary scope signal");
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isInterruption());
                    }
                } finally {
                    SuspensionScope.enterCancellationSignal(null, CancellationBinding.NO_GENERATION);
                }

                // Supplemental cancelled + progress already changed
                wait.observe();
                state.signalProgress();
                supplemental.cancel();
                SuspensionScope.enterSupplementalCancellationSignal(supplemental, supplemental.getGeneration());
                try {
                    try {
                        wait.await();
                        Assert.fail("expected queryCancelled from supplemental scope signal");
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isInterruption());
                    }
                } finally {
                    SuspensionScope.enterSupplementalCancellationSignal(null, CancellationBinding.NO_GENERATION);
                }
            }
        });
    }

    private static void writeSingleLong(BatchView target, long value) {
        final ColumnBuffer col = target.getBuffer(0, ColumnType.LONG);
        col.clear();
        col.appendLong(value);
        col.publish(target.getColumn(0), null);
        target.setRowCount(1);
    }

    private void assertOnWorkers(int workers, WorkerAction action) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(workers, WorkerPoolMode.FIBER_HOST), (db, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            action.run(db, compiler, context);
        }, configuration, LOG));
    }

    private String rows(String sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return rows(compiler, sqlExecutionContext, sql);
        }
    }

    private static class BaseSingleColOperator implements BatchOperator {
        @Override
        public void beginOpen(SymbolTableSource symbolTables, long outputRowCount, BatchOpen open) {
        }

        @Override
        public void close() {
        }

        @Override
        public Progress execute(BatchView input, BatchView output) {
            output.slice(input, 0, input.getRowCount());
            return Progress.NEED_INPUT;
        }

        @Override
        public Progress finish(BatchView output) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }

        @Override
        public int getColumnCount() {
            return 1;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        public BatchTraits traits() {
            return BatchTraits.sameRows();
        }
    }

    private static final class DropAllFilterOperator extends BaseSingleColOperator {
        @Override
        public Progress execute(BatchView input, BatchView output) {
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }

        @Override
        public BatchTraits traits() {
            return BatchTraits.subsetRows();
        }
    }

    @FunctionalInterface
    private interface ErrorSupplier {
        RuntimeException get();
    }

    @FunctionalInterface
    private interface WorkerAction {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
