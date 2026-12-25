/*******************************************************************************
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

package io.questdb.test.griffin.engine.ops;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnarRowAppender;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.ops.InsertAsSelectOperationImpl;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongUnaryOperator;

public class InsertAsSelectWalRowCopierTest extends AbstractCairoTest {

    @Test
    public void testEligibleWalInsertSelectUsesRowCopier() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final AtomicInteger newRowCalls = new AtomicInteger();
            final WriterSource source = new WriterSource() {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return counting(engine.getTableWriterAPI(tableToken, lockReason), newRowCalls);
                }

                @Override
                public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                    return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO dst SELECT x, ts FROM src", sqlExecutionContext);
                Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, cq.getType());
                try (InsertOperation insert = cq.popInsertOperation();
                     InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                    Assert.assertEquals(5, method.execute(sqlExecutionContext));
                    method.commit();
                    Misc.free(method.popWriter());
                }
            }
            Assert.assertEquals("row copier must write every row of an ordinary WAL table", 5, newRowCalls.get());
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst").expectSize().noRandomAccess().returns("count\tsum\n5\t15\n");
        });
    }

    @Test
    public void testBusyAfterPartialInsertCommitIsNonRetryable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_mid (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_final (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            // 1. Busy during an intermediate batch (copyOrderedBatched) must throw non-retryable CairoException.
            assertBusyAfterPartialCommit("INSERT BATCH 4 INTO dst_mid SELECT x, ts FROM src", 1, true);
            // 2. Busy during final commit() after one intermediate batch must throw non-retryable CairoException.
            assertBusyAfterPartialCommit("INSERT BATCH 8 INTO dst_final SELECT x, ts FROM src", 1, false);
        });
    }

    @Test
    public void testCopyPageFramesAdaptiveTargetSizing() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Steady-state wide frame: remembers fitted chunk size instead of re-halving every commit.
            execute("CREATE TABLE pf_steady AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x FROM long_sequence(1000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final AdaptiveCopyStats steady = runAdaptiveCopy("pf_steady", 1_000_000, 60, 0, x -> 1);
            Assert.assertEquals(1000, steady.copiedRows);
            Assert.assertEquals(1000L * 1001L / 2L, steady.copiedSum);
            Assert.assertTrue("every chunk count must be positive", steady.minCount >= 1);
            Assert.assertTrue("expected target reuse (attempts=" + steady.attempts + ")", steady.attempts <= 40);
            Assert.assertTrue(steady.sawSetBatchAdaptive);

            // 2. Small leading partition + large OOMing partition: never produces negative count or collapses target to 5.
            execute("CREATE TABLE pf_two_parts (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pf_two_parts SELECT timestamp_sequence('2024-01-01', 1_000_000), x FROM long_sequence(5)");
            execute("INSERT INTO pf_two_parts SELECT timestamp_sequence('2024-01-02', 1_000_000), x + 5 FROM long_sequence(1000)");
            final AdaptiveCopyStats twoParts = runAdaptiveCopy("pf_two_parts", 1_000_000, 500, 0, x -> 1);
            Assert.assertEquals(1005, twoParts.copiedRows);
            Assert.assertEquals(1005L * 1006L / 2L, twoParts.copiedSum);
            Assert.assertTrue("every chunk count must be positive", twoParts.minCount >= 1);
            Assert.assertTrue("small leading frame must not collapse target (commits=" + twoParts.commits + ")", twoParts.commits <= 6);

            // 3. Single wide-row spike followed by normal rows: slow-start climb avoids commit explosion.
            execute("CREATE TABLE pf_spike AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x FROM long_sequence(1025)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final AdaptiveCopyStats spike = runAdaptiveCopy("pf_spike", 1_000_000, 600, 0, x -> x == 1 ? 600 : 1);
            Assert.assertEquals(1025, spike.copiedRows);
            Assert.assertEquals(1025L * 1026L / 2L, spike.copiedSum);
            Assert.assertTrue("slow-start must recover without exploding commits (commits=" + spike.commits + ")", spike.commits <= 35);

            // 4. Open transaction (uncommittedRowCount > 0 on entry): disables adaptive mode and does not commit caller rows.
            execute("CREATE TABLE pf_open AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final AdaptiveCopyStats openStats = new AdaptiveCopyStats();
            final CairoException openEx = Assert.assertThrows(
                    CairoException.class,
                    () -> runAdaptiveCopy("pf_open", 1_000_000, 10, 3, x -> 1, openStats)
            );
            Assert.assertTrue(openEx.isOutOfMemory());
            Assert.assertFalse("non-fresh transaction must not enable adaptive mode", openStats.sawSetBatchAdaptive);
            Assert.assertEquals("open transaction must not commit caller's prior rows on OOM", 0, openStats.commits);
        });
    }

    @Test
    public void testInsertBatchFailureAfterFirstBatchRollsBackSecondBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_rb (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final AtomicInteger commits = new AtomicInteger();
            final AtomicLong fakeSeqTxn = new AtomicLong(0);
            final WriterSource source = new WriterSource() {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return busyAfterPartial(engine.getTableWriterAPI(tableToken, lockReason), commits, fakeSeqTxn, 1);
                }

                @Override
                public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                    return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT BATCH 4 INTO dst_rb SELECT x, ts FROM src", sqlExecutionContext);
                try (InsertOperation insert = cq.popInsertOperation();
                     InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                    Assert.assertThrows(CairoException.class, () -> method.execute(sqlExecutionContext));
                }
            }
            drainWalQueue();
            // Batch 1 (rows 1..4) committed; batch 2 rolled back cleanly with no partial leakage.
            assertQuery("SELECT count(), sum(x) FROM dst_rb").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n4\t10\n");
            execute("INSERT INTO dst_rb VALUES (100, '1970-01-02')");
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_rb").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n5\t110\n");
        });
    }

    @Test
    public void testOutOfDateAfterPartialInsertCommitIsNonRetryable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_ood (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final AtomicInteger commits = new AtomicInteger();
            final AtomicLong fakeSeqTxn = new AtomicLong(0);
            final WriterSource source = new WriterSource() {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return failAfterPartial(
                            engine.getTableWriterAPI(tableToken, lockReason),
                            commits,
                            fakeSeqTxn,
                            1,
                            () -> TableReferenceOutOfDateException.of(tableToken)
                    );
                }

                @Override
                public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                    return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT BATCH 4 INTO dst_ood SELECT x, ts FROM src", sqlExecutionContext);
                try (InsertOperation insert = cq.popInsertOperation();
                     InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                    final CairoException ex = Assert.assertThrows(CairoException.class, () -> method.execute(sqlExecutionContext));
                    TestUtils.assertContains(ex.getFlyweightMessage(), "table reference out of date after partial insert commit");
                }
            }
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_ood").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n4\t10\n");
        });
    }

    private void assertBusyAfterPartialCommit(String sql, int busyAfterCommits, boolean busyDuringExecute) throws Exception {
        final AtomicInteger commits = new AtomicInteger();
        final AtomicLong fakeSeqTxn = new AtomicLong(0);
        final WriterSource source = new WriterSource() {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                return busyAfterPartial(engine.getTableWriterAPI(tableToken, lockReason), commits, fakeSeqTxn, busyAfterCommits);
            }

            @Override
            public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
            }
        };
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, cq.getType());
            try (InsertOperation insert = cq.popInsertOperation();
                 InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                final CairoException ex;
                if (busyDuringExecute) {
                    ex = Assert.assertThrows(CairoException.class, () -> method.execute(sqlExecutionContext));
                } else {
                    method.execute(sqlExecutionContext);
                    ex = Assert.assertThrows(CairoException.class, method::commit);
                }
                Assert.assertFalse("partial commit busy must not escape as retryable EntryUnavailableException",
                        ex instanceof EntryUnavailableException);
                TestUtils.assertContains(ex.getFlyweightMessage(), "table busy after partial insert commit");
            }
        }
    }

    private static TableWriterAPI busyAfterPartial(
            TableWriterAPI delegate,
            AtomicInteger commits,
            AtomicLong fakeSeqTxn,
            int busyAfterCommits
    ) {
        return failAfterPartial(delegate, commits, fakeSeqTxn, busyAfterCommits, () -> EntryUnavailableException.instance("injected busy"));
    }

    private static TableWriterAPI failAfterPartial(
            TableWriterAPI delegate,
            AtomicInteger commits,
            AtomicLong fakeSeqTxn,
            int failAfterCommits,
            java.util.function.Supplier<RuntimeException> failure
    ) {
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> {
                    final String name = method.getName();
                    if ("getLastSeqTxn".equals(name)) {
                        return fakeSeqTxn.get();
                    }
                    if ("commit".equals(name) || "ic".equals(name) || "commitWithRoleFence".equals(name)) {
                        if (commits.get() >= failAfterCommits) {
                            throw failure.get();
                        }
                        try {
                            final Object res = method.invoke(delegate, args);
                            commits.incrementAndGet();
                            fakeSeqTxn.incrementAndGet();
                            return res;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
    }

    private static TableWriterAPI counting(TableWriterAPI delegate, AtomicInteger newRowCalls) {
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> {
                    if ("newRow".equals(method.getName())) {
                        newRowCalls.incrementAndGet();
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
    }

    private AdaptiveCopyStats runAdaptiveCopy(
            String sourceTable,
            long batchSize,
            long budget,
            long initialUncommittedRows,
            LongUnaryOperator rowCost
    ) throws Exception {
        final AdaptiveCopyStats stats = new AdaptiveCopyStats();
        runAdaptiveCopy(sourceTable, batchSize, budget, initialUncommittedRows, rowCost, stats);
        return stats;
    }

    private void runAdaptiveCopy(
            String sourceTable,
            long batchSize,
            long budget,
            long initialUncommittedRows,
            LongUnaryOperator rowCost,
            AdaptiveCopyStats stats
    ) throws Exception {
        final long[] uncommittedRows = {initialUncommittedRows};
        final long[] uncommittedCost = {0};
        final long[] stagedRows = {0};
        final long[] stagedCost = {0};
        final long[] stagedSum = {0};

        final ColumnarRowAppender appender = (ColumnarRowAppender) Proxy.newProxyInstance(
                ColumnarRowAppender.class.getClassLoader(),
                new Class[]{ColumnarRowAppender.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "beginColumnarWrite":
                            final int rowCount = (Integer) args[0];
                            stats.attempts++;
                            stats.minCount = Math.min(stats.minCount, rowCount);
                            stagedRows[0] = rowCount;
                            stagedCost[0] = 0;
                            stagedSum[0] = 0;
                            return null;
                        case "putNativeColumn":
                            final int colIdx = (Integer) args[0];
                            final long dataAddr = (Long) args[1];
                            final int rows = (Integer) args[5];
                            if (colIdx == 1) {
                                for (int i = 0; i < rows; i++) {
                                    final long val = Unsafe.getLong(dataAddr + (long) i * Long.BYTES);
                                    stagedSum[0] += val;
                                    stagedCost[0] += rowCost.applyAsLong(val);
                                }
                            }
                            return null;
                        case "endColumnarWrite":
                            if (uncommittedCost[0] + stagedCost[0] > budget) {
                                throw CairoException.nonCritical().setOutOfMemory(true).put("simulated adaptive budget exceeded");
                            }
                            uncommittedCost[0] += stagedCost[0];
                            uncommittedRows[0] += stagedRows[0];
                            stats.copiedSum += stagedSum[0];
                            stagedRows[0] = 0;
                            stagedCost[0] = 0;
                            stagedSum[0] = 0;
                            return null;
                        case "cancelColumnarWrite":
                            stagedRows[0] = 0;
                            stagedCost[0] = 0;
                            stagedSum[0] = 0;
                            return null;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                }
        );

        try (TableReader reader = engine.getReader(sourceTable);
             SqlCompiler compiler = engine.getSqlCompiler()) {
            final TableRecordMetadata targetMeta = reader.getMetadata();
            final TableWriterAPI writer = (TableWriterAPI) Proxy.newProxyInstance(
                    TableWriterAPI.class.getClassLoader(),
                    new Class[]{TableWriterAPI.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getUncommittedRowCount" -> uncommittedRows[0];
                        case "setBatchOrdered" -> null;
                        case "setBatchAdaptive" -> {
                            stats.sawSetBatchAdaptive = true;
                            yield null;
                        }
                        case "getColumnarRowAppender" -> appender;
                        case "getMetadata" -> targetMeta;
                        case "commitWithRoleFence" -> {
                            stats.commits++;
                            uncommittedRows[0] = 0;
                            uncommittedCost[0] = 0;
                            yield null;
                        }
                        default -> throw new UnsupportedOperationException(method.getName());
                    }
            );
            final IntList writerIndexes = new IntList();
            for (int i = 0, n = targetMeta.getColumnCount(); i < n; i++) {
                writerIndexes.add(targetMeta.getColumnMetadata(i).getOriginalWriterIndex());
            }
            final CompiledQuery cq = compiler.compile("SELECT ts, x FROM " + sourceTable, sqlExecutionContext);
            try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                 PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, RecordCursorFactory.SCAN_DIRECTION_FORWARD)) {
                stats.copiedRows = InsertAsSelectOperationImpl.copyPageFrames(
                        sqlExecutionContext,
                        writer,
                        factory,
                        cursor,
                        writerIndexes,
                        targetMeta.getTimestampIndex(),
                        true,
                        batchSize,
                        -1,
                        null
                );
            }
        }
    }

    private static final class AdaptiveCopyStats {
        int attempts;
        int commits;
        long copiedRows;
        long copiedSum;
        int minCount = Integer.MAX_VALUE;
        boolean sawSetBatchAdaptive;
    }
}
