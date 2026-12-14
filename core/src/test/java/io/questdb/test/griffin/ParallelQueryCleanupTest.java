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

package io.questdb.test.griffin;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.DelegatingRecordCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TimeFrame;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionResource;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor;
import io.questdb.griffin.engine.join.AbstractJoinCursor;
import io.questdb.griffin.engine.join.AbstractSymbolWrapOverCursor;
import io.questdb.griffin.engine.union.AbstractSetRecordCursor;
import io.questdb.mp.SCSequence;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class ParallelQueryCleanupTest extends AbstractCairoTest {

    @Test
    public void testBestEffortMultiCursorClosePropagatesPrimaryAndClosesSecondChild() {
        // AbstractJoinCursor
        {
            final AtomicInteger masterCloses = new AtomicInteger();
            final AtomicInteger slaveCloses = new AtomicInteger();
            final CairoException primary = CairoException.nonCritical().put("master close failure");
            final CairoException secondary = CairoException.nonCritical().put("slave close failure");
            final AbstractJoinCursor cursor = new AbstractJoinCursor(1) {
                {
                    this.masterCursor = new CloseHookRecordCursor(masterCloses, primary);
                    this.slaveCursor = new CloseHookRecordCursor(slaveCloses, secondary);
                }

                @Override
                public Record getRecord() {
                    return null;
                }

                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public long preComputedStateSize() {
                    return 0;
                }

                @Override
                public long size() {
                    return 0;
                }

                @Override
                public void toTop() {
                }
            };
            try {
                cursor.close();
                Assert.fail("expected primary failure");
            } catch (CairoException e) {
                Assert.assertSame(primary, e);
                Assert.assertEquals(1, e.getSuppressed().length);
                Assert.assertSame(secondary, e.getSuppressed()[0]);
            }
            Assert.assertEquals(1, masterCloses.get());
            Assert.assertEquals(1, slaveCloses.get());
            // Second close must be a no-op (references cleared before close attempts).
            cursor.close();
            Assert.assertEquals(1, masterCloses.get());
            Assert.assertEquals(1, slaveCloses.get());
        }

        // AbstractSetRecordCursor
        {
            final AtomicInteger aCloses = new AtomicInteger();
            final AtomicInteger bCloses = new AtomicInteger();
            final CairoException primary = CairoException.nonCritical().put("cursorA close failure");
            final AbstractSetRecordCursor cursor = new AbstractSetRecordCursor() {
                {
                    this.cursorA = new CloseHookRecordCursor(aCloses, primary);
                    this.cursorB = new CloseHookRecordCursor(bCloses, null);
                }

                @Override
                public Record getRecord() {
                    return null;
                }

                @Override
                public Record getRecordB() {
                    return null;
                }

                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public long preComputedStateSize() {
                    return 0;
                }

                @Override
                public void recordAt(Record record, long atRowId) {
                }

                @Override
                public long size() {
                    return 0;
                }

                @Override
                public void toTop() {
                }
            };
            try {
                cursor.close();
                Assert.fail("expected primary failure");
            } catch (CairoException e) {
                Assert.assertSame(primary, e);
                Assert.assertEquals(0, e.getSuppressed().length);
            }
            Assert.assertEquals(1, aCloses.get());
            Assert.assertEquals(1, bCloses.get());
            cursor.close();
            Assert.assertEquals(1, aCloses.get());
            Assert.assertEquals(1, bCloses.get());
        }

        // AbstractAsOfJoinFastRecordCursor
        {
            final AtomicInteger masterCloses = new AtomicInteger();
            final AtomicInteger slaveCloses = new AtomicInteger();
            final CairoException primary = CairoException.nonCritical().put("asof master close failure");
            final AbstractAsOfJoinFastRecordCursor cursor = new AbstractAsOfJoinFastRecordCursor(
                    1,
                    null,
                    0,
                    ColumnType.TIMESTAMP_MICRO,
                    0,
                    ColumnType.TIMESTAMP_MICRO,
                    16
            ) {
                {
                    this.masterCursor = new CloseHookRecordCursor(masterCloses, primary);
                    this.slaveTimeFrameCursor = new CloseHookTimeFrameCursor(slaveCloses, null);
                }

                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public long preComputedStateSize() {
                    return 0;
                }

                @Override
                public long size() {
                    return 0;
                }
            };
            try {
                cursor.close();
                Assert.fail("expected primary failure");
            } catch (CairoException e) {
                Assert.assertSame(primary, e);
            }
            Assert.assertEquals(1, masterCloses.get());
            Assert.assertEquals(1, slaveCloses.get());
            cursor.close();
            Assert.assertEquals(1, masterCloses.get());
            Assert.assertEquals(1, slaveCloses.get());
        }

        // AbstractSymbolWrapOverCursor
        {
            final AtomicInteger masterCloses = new AtomicInteger();
            final AtomicInteger slaveCloses = new AtomicInteger();
            final CairoException primary = CairoException.nonCritical().put("wrapover master close failure");
            final AbstractSymbolWrapOverCursor cursor = new AbstractSymbolWrapOverCursor(
                    1,
                    0,
                    null,
                    new IntList(),
                    ColumnType.TIMESTAMP_MICRO,
                    ColumnType.TIMESTAMP_MICRO
            ) {
                {
                    this.masterCursor = new CloseHookRecordCursor(masterCloses, primary);
                    this.slaveCursor = new CloseHookRecordCursor(slaveCloses, null);
                }

                @Override
                public Record getRecord() {
                    return null;
                }

                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public long preComputedStateSize() {
                    return 0;
                }

                @Override
                public long size() {
                    return 0;
                }

                @Override
                public void toTop() {
                }
            };
            try {
                cursor.close();
                Assert.fail("expected primary failure");
            } catch (CairoException e) {
                Assert.assertSame(primary, e);
            }
            Assert.assertEquals(1, masterCloses.get());
            Assert.assertEquals(1, slaveCloses.get());
            cursor.close();
            Assert.assertEquals(1, masterCloses.get());
            Assert.assertEquals(1, slaveCloses.get());
        }
    }

    @Test
    public void testJoinAndUnionBestEffortCloseDrainsParallelSlaveWorkersOnMasterGoPassiveEnomem() throws Exception {
        final String[] queries = {
                "SELECT m.id, s.id FROM master_t m CROSS JOIN (SELECT id FROM slave_t WHERE json_extract(payload, '$.k') = 'match') s LIMIT 1",
                "SELECT m.id, s.id FROM master_t m CROSS JOIN (SELECT id FROM slave_t WHERE id = 1 OR strpos(payload, 'never_found_needle_xyz') > 0) s LIMIT 1",
                "SELECT m.ts, m.id, s.id FROM master_t m ASOF JOIN (SELECT ts, id + 0 AS id FROM slave_t WHERE json_extract(payload, '$.k') = 'match') s ON (m.id = s.id) LIMIT 1",
                "SELECT id FROM master_t WHERE id = 1 UNION SELECT id FROM slave_t WHERE json_extract(payload, '$.k') = 'match' LIMIT 2"
        };

        for (boolean freeLeakedReaders : new boolean[]{true, false}) {
            final AtomicBoolean failMasterTxnMremap = new AtomicBoolean();
            final AtomicInteger masterTxnMremapFails = new AtomicInteger();
            final ConcurrentHashMap<Long, Boolean> masterTxnFds = new ConcurrentHashMap<>();
            final AtomicReference<String> masterDirPrefix = new AtomicReference<>("");

            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    masterTxnFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public int errno() {
                    if (failMasterTxnMremap.get()) {
                        return 12; // ENOMEM
                    }
                    return super.errno();
                }

                @Override
                public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                    if (failMasterTxnMremap.get() && mode == Files.MAP_RO && Boolean.TRUE.equals(masterTxnFds.get(fd))) {
                        masterTxnMremapFails.incrementAndGet();
                        return FilesFacade.MAP_FAILED;
                    }
                    return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
                }

                @Override
                public long openRO(LPSZ name) {
                    final long fd = super.openRO(name);
                    if (fd > -1 && Utf8s.endsWithAscii(name, "_txn")) {
                        final String prefix = masterDirPrefix.get();
                        if (!prefix.isEmpty()) {
                            final StringSink sink = new StringSink();
                            sink.put(name);
                            if (sink.toString().contains(prefix)) {
                                masterTxnFds.put(fd, Boolean.TRUE);
                            }
                        }
                    }
                    return fd;
                }
            };

            TestUtils.assertMemoryLeak(() -> {
                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public boolean freeLeakedReaders() {
                        return freeLeakedReaders;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return ff;
                    }

                    @Override
                    public int getSqlPageFrameMaxRows() {
                        return 256;
                    }

                    @Override
                    public int getSqlPageFrameMinRows() {
                        return 256;
                    }
                };
                final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                TestUtils.execute(pool, (db, compiler, ctx) -> {
                    db.execute("DROP TABLE IF EXISTS slave_t", ctx);
                    db.execute("""
                            CREATE TABLE slave_t (
                                ts TIMESTAMP,
                                id LONG,
                                payload VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """, ctx);
                    db.execute("""
                            INSERT INTO slave_t
                            SELECT
                                timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts,
                                x AS id,
                                CASE WHEN x <= 5 THEN '{"k":"match","p":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}'
                                     ELSE '{"k":"miss","p":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}'
                                END AS payload
                            FROM long_sequence(16000)
                            """, ctx);

                    try (SqlExecutionContextImpl writeCtx = new SqlExecutionContextImpl(db, 1)) {
                        writeCtx.with(ctx.getSecurityContext(), null);
                        for (int q = 0; q < queries.length; q++) {
                            final String sql = queries[q];
                            db.execute("DROP TABLE IF EXISTS master_t", writeCtx);
                            db.execute("""
                                    CREATE TABLE master_t (
                                        ts TIMESTAMP,
                                        id LONG
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """, writeCtx);
                            db.execute("INSERT INTO master_t VALUES ('2026-01-01T00:00:00.000000Z', 1)", writeCtx);
                            db.execute("INSERT INTO master_t VALUES ('2026-01-02T00:00:10.000000Z', 2)", writeCtx);

                            final TableToken masterToken = db.verifyTableName("master_t");
                            masterDirPrefix.set(masterToken.getDirName());
                            masterTxnFds.clear();
                            masterTxnMremapFails.set(0);

                            // Warm 2 pooled readers so one pins the old _txn mapping in MmapCache.
                            final TableReader w1 = db.getReader(masterToken);
                            final TableReader w2 = db.getReader(masterToken);
                            w1.close();
                            w2.close();

                            assertQuery(sql)
                                    .withEngine(db)
                                    .withContext(ctx)
                                    .noLeakCheck()
                                    .assertsPlanContaining("Async Filter");

                            final long leaksBefore = db.getMetrics().healthMetrics().readerLeakCounter();
                            try (RecordCursorFactory factory = db.select(sql, ctx)) {
                                final RecordCursor cursor = factory.getCursor(ctx);
                                Assert.assertTrue(cursor.hasNext());
                                if (sql.contains("UNION")) {
                                    // Advance past master row into the parallel slave branch.
                                    Assert.assertTrue(cursor.hasNext());
                                }

                                // Grow master _txn (new partition + mid-partition O3 rewrite to advance
                                // TxnScoreboardV2.max + parity step) so master.goPassive() calls mremap.
                                db.execute("INSERT INTO master_t VALUES ('2026-01-03T00:00:00.000000Z', 3)", writeCtx);
                                db.execute("INSERT INTO master_t VALUES ('2026-01-02T00:00:01.000000Z', 4)", writeCtx);
                                if ((w1.getTxFile().unsafeReadVersion() & 1L) == 0L) {
                                    db.execute("INSERT INTO master_t VALUES ('2026-01-04T00:00:00.000000Z', 5)", writeCtx);
                                }

                                failMasterTxnMremap.set(true);
                                try {
                                    cursor.close();
                                } finally {
                                    failMasterTxnMremap.set(false);
                                }

                                Assert.assertTrue("expected master _txn mremap ENOMEM to fire for: " + sql, masterTxnMremapFails.get() > 0);
                                Assert.assertEquals("expected zero busy readers immediately after close", 0, db.getBusyReaderCount());
                                Assert.assertEquals(
                                        "Layer 1 best-effort close must leave zero leaked readers for: " + sql,
                                        leaksBefore,
                                        db.getMetrics().healthMetrics().readerLeakCounter()
                                );

                                // Factory must remain reusable after the master goPassive() fault.
                                try (RecordCursor retry = factory.getCursor(ctx)) {
                                    Assert.assertTrue(retry.hasNext());
                                }
                                Assert.assertEquals(0, db.getBusyReaderCount());
                            }
                        }
                    }
                }, cfg, LOG);
            });
        }
    }

    private static RecordCursorFactory unwrapQueryProgress(RecordCursorFactory factory) {
        while (factory instanceof QueryProgress qp) {
            factory = qp.getBaseFactory();
        }
        return factory;
    }

    private static final class CloseHookRecordCursor implements RecordCursor {
        private final AtomicInteger closeCount;
        private final RuntimeException failure;

        private CloseHookRecordCursor(AtomicInteger closeCount, RuntimeException failure) {
            this.closeCount = closeCount;
            this.failure = failure;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public Record getRecord() {
            return null;
        }

        @Override
        public Record getRecordB() {
            return null;
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public void toTop() {
        }
    }

    private static final class CloseHookTimeFrameCursor implements TimeFrameCursor {
        private final AtomicInteger closeCount;
        private final RuntimeException failure;

        private CloseHookTimeFrameCursor(AtomicInteger closeCount, RuntimeException failure) {
            this.closeCount = closeCount;
            this.failure = failure;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public Record getRecord() {
            return null;
        }

        @Override
        public Record getRecordB() {
            return null;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public TimeFrame getTimeFrame() {
            return null;
        }

        @Override
        public int getTimestampIndex() {
            return 0;
        }

        @Override
        public void jumpTo(int frameIndex) {
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public boolean next() {
            return false;
        }

        @Override
        public long open() {
            return 0;
        }

        @Override
        public boolean prev() {
            return false;
        }

        @Override
        public void recordAt(Record record, long rowId) {
        }

        @Override
        public void recordAt(Record record, int frameIndex, long rowIndex) {
        }

        @Override
        public void recordAtRowIndex(Record record, long rowIndex) {
        }

        @Override
        public void seekEstimate(long timestamp) {
        }

        @Override
        public void toTop() {
        }
    }

    private static final class LeakingRecordCursor implements DelegatingRecordCursor {
        private RecordCursor base;

        @Override
        public void close() {
            // Intentionally leak base cursor to exercise QueryProgress/SqlExecutionResources safety net.
        }

        @Override
        public Record getRecord() {
            return base.getRecord();
        }

        @Override
        public Record getRecordB() {
            return base.getRecordB();
        }

        @Override
        public boolean hasNext() {
            return base.hasNext();
        }

        @Override
        public void of(RecordCursor base, SqlExecutionContext executionContext) {
            this.base = base;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            base.recordAt(record, atRowId);
        }

        @Override
        public long size() {
            return base.size();
        }

        @Override
        public void toTop() {
            base.toTop();
        }
    }

    private static final class LeakingRecordCursorFactory implements RecordCursorFactory {
        private final RecordCursorFactory baseFactory;
        private final LeakingRecordCursor cursor = new LeakingRecordCursor();

        private LeakingRecordCursorFactory(RecordCursorFactory baseFactory) {
            this.baseFactory = baseFactory;
        }

        @Override
        public void close() {
            baseFactory.close();
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            cursor.of(baseFactory.getCursor(executionContext), executionContext);
            return cursor;
        }

        @Override
        public RecordMetadata getMetadata() {
            return baseFactory.getMetadata();
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return baseFactory.recordCursorSupportsRandomAccess();
        }
    }
}
