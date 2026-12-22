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
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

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
}
