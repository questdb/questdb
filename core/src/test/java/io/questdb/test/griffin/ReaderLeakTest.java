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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.DelegatingRecordCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlTimeoutException;
import io.questdb.griffin.engine.EmptyTableRecordCursor;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ReaderLeakTest extends AbstractCairoTest {

    @Test
    public void testLeakCleanupClosesAllResourcesOnGoPassiveEnomem() throws Exception {
        // When a leaking cursor skips closing multiple readers, QueryProgress.unregisterAndCleanup()
        // routes every remaining reader to closeAndExpel(). Even if goPassive() fails with ENOMEM
        // on _txn mremap inside closeAndExpel(), every leaked reader must close its FDs, mmaps,
        // native memory, and Parquet Rust handles and leave busyReaderCount == 0 immediately after
        // cursor.close() (before factory.close()).
        final String[] queries = {
                "SELECT ts, id, sym FROM t UNION SELECT ts, id, sym FROM t",
                "SELECT a.ts, a.id, b.id FROM t a ASOF JOIN t b",
                "SELECT a.ts, a.id, b.id FROM t a JOIN t b ON a.id = b.id",
                "SELECT ts, id, sym FROM t UNION SELECT ts, id, sym FROM t UNION SELECT ts, id, sym FROM t"
        };
        final boolean[] parquetModes = {false, true};

        for (boolean isParquet : parquetModes) {
            for (String sql : queries) {
                final int legacyExpectedReaders = sql.contains("UNION SELECT ts, id, sym FROM t UNION") ? 3 : 2;
                final AtomicBoolean isFailTxnMremap = new AtomicBoolean(false);
                final AtomicInteger txnMremapFailCount = new AtomicInteger(0);
                final ConcurrentHashMap<Long, Boolean> txnFds = new ConcurrentHashMap<>();

                final FilesFacade ff = new TestFilesFacadeImpl() {
                    @Override
                    public boolean close(long fd) {
                        txnFds.remove(fd);
                        return super.close(fd);
                    }

                    @Override
                    public int errno() {
                        if (isFailTxnMremap.get()) {
                            return 12; // ENOMEM
                        }
                        return super.errno();
                    }

                    @Override
                    public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                        if (isFailTxnMremap.get() && mode == Files.MAP_RO && Boolean.TRUE.equals(txnFds.get(fd))) {
                            txnMremapFailCount.incrementAndGet();
                            return FilesFacade.MAP_FAILED;
                        }
                        return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        long fd = super.openRO(name);
                        if (fd > -1 && Utf8s.endsWithAscii(name, "_txn")) {
                            txnFds.put(fd, Boolean.TRUE);
                        }
                        return fd;
                    }
                };

                assertMemoryLeak(ff, () -> {
                    staticOverrides.freeLeakedReaders(true);
                    execute("DROP TABLE IF EXISTS t");
                    execute("""
                            CREATE TABLE t (
                                ts TIMESTAMP,
                                id LONG,
                                sym SYMBOL
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """);
                    execute("""
                            INSERT INTO t
                            SELECT
                                timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts,
                                x AS id,
                                's' || (x % 3) AS sym
                            FROM long_sequence(20)
                            """);
                    execute("""
                            INSERT INTO t
                            SELECT
                                timestamp_sequence('2026-01-02T00:00:00.000000Z', 1_000_000L) AS ts,
                                x + 20 AS id,
                                's' || (x % 3) AS sym
                            FROM long_sequence(20)
                            """);
                    if (isParquet) {
                        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= '2026-01-01' AND ts < '2026-01-02'");
                    }

                    final TableToken token = engine.verifyTableName("t");
                    // BATCH shares one TableReader snapshot across scans of the same table.
                    final int expectedReaders = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? 1 : legacyExpectedReaders;
                    // Warm one extra pooled reader to pin the old _txn mapping in MmapCache.
                    final ObjList<TableReader> warm = new ObjList<>(expectedReaders + 1);
                    for (int i = 0; i < expectedReaders + 1; i++) {
                        warm.add(engine.getReader(token));
                    }
                    for (int i = 0; i < warm.size(); i++) {
                        warm.getQuick(i).close();
                    }

                    final long leaksBefore = engine.getMetrics().healthMetrics().readerLeakCounter();
                    try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                        ctx.with(sqlExecutionContext.getSecurityContext(), null);

                        RecordCursorFactory inner = unwrapQueryProgress(engine.select(sql, ctx));
                        RecordCursorFactory factory = new QueryProgress(
                                engine.getQueryRegistry(),
                                sql,
                                new LeakingRecordCursorFactory(inner)
                        );
                        try {
                            RecordCursor cursor = factory.getCursor(ctx);
                            Assert.assertEquals(expectedReaders, engine.getBusyReaderCount());
                            int rows = 0;
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(1);
                                rows++;
                            }
                            Assert.assertTrue(rows > 0);

                            // Grow _txn (new partition, MAP_RW bypasses MmapCache) and advance
                            // TxnScoreboardV2.max via an O3 write into an existing partition.
                            execute("INSERT INTO t VALUES ('2026-01-03T00:00:00.000000Z', 100, 's0')");
                            execute("INSERT INTO t VALUES ('2026-01-02T00:00:01.000000Z', 102, 's2')");
                            if ((warm.getQuick(0).getTxFile().unsafeReadVersion() & 1L) == 0L) {
                                execute("INSERT INTO t VALUES ('2026-01-04T00:00:00.000000Z', 103, 's1')");
                            }

                            isFailTxnMremap.set(true);
                            try {
                                cursor.close();
                                Assert.fail("Expected cursor.close() to fail on _txn mremap ENOMEM");
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "could not remap file");
                            } finally {
                                isFailTxnMremap.set(false);
                            }

                            // Every leaked reader must have attempted _txn remap and been expelled
                            // before factory.close() (which QueryCache skips in prod).
                            Assert.assertTrue(
                                    "Expected at least " + expectedReaders + " mremap failures, got " + txnMremapFailCount.get(),
                                    txnMremapFailCount.get() >= expectedReaders
                            );
                            Assert.assertEquals(0, engine.getBusyReaderCount());
                            Assert.assertEquals(
                                    leaksBefore + expectedReaders,
                                    engine.getMetrics().healthMetrics().readerLeakCounter()
                            );
                        } finally {
                            factory.close();
                        }

                        // Table remains healthy and queryable after recovery.
                        try (
                                RecordCursorFactory verifyFactory = engine.select("SELECT count() FROM t", ctx);
                                RecordCursor verifyCursor = verifyFactory.getCursor(ctx)
                        ) {
                            Assert.assertTrue(verifyCursor.hasNext());
                            Assert.assertTrue(verifyCursor.getRecord().getLong(0) >= 42);
                        }
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                });
            }
        }
    }

    @Test
    public void testMultiChildCursorBestEffortCloseOnGoPassiveEnomem() throws Exception {
        // When the first child's TableReader.goPassive() fails with ENOMEM on _txn mremap during
        // multi-child cursor close (AbstractJoinCursor, AbstractAsOfJoinFastRecordCursor,
        // AbstractSetRecordCursor), best-effort cleanup must still close every remaining child
        // cursor so zero readers leak to QueryProgress.unregisterAndCleanup().
        final String[] queries = {
                "SELECT ts, id, sym FROM t UNION SELECT ts, id, sym FROM t",
                "SELECT a.ts, a.id, b.id FROM t a ASOF JOIN t b",
                "SELECT a.ts, a.id, b.id FROM t a JOIN t b ON a.id = b.id",
                "SELECT ts, id, sym FROM t UNION SELECT ts, id, sym FROM t UNION SELECT ts, id, sym FROM t"
        };
        final boolean[] parquetModes = {false, true};

        for (boolean isParquet : parquetModes) {
            for (String sql : queries) {
                final int legacyExpectedReaders = sql.contains("UNION SELECT ts, id, sym FROM t UNION") ? 3 : 2;
                final AtomicBoolean isFailTxnMremap = new AtomicBoolean(false);
                final AtomicInteger txnMremapFailCount = new AtomicInteger(0);
                final ConcurrentHashMap<Long, Boolean> txnFds = new ConcurrentHashMap<>();

                final FilesFacade ff = new TestFilesFacadeImpl() {
                    @Override
                    public boolean close(long fd) {
                        txnFds.remove(fd);
                        return super.close(fd);
                    }

                    @Override
                    public int errno() {
                        if (isFailTxnMremap.get()) {
                            return 12; // ENOMEM
                        }
                        return super.errno();
                    }

                    @Override
                    public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                        if (isFailTxnMremap.get() && mode == Files.MAP_RO && Boolean.TRUE.equals(txnFds.get(fd))) {
                            txnMremapFailCount.incrementAndGet();
                            return FilesFacade.MAP_FAILED;
                        }
                        return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        long fd = super.openRO(name);
                        if (fd > -1 && Utf8s.endsWithAscii(name, "_txn")) {
                            txnFds.put(fd, Boolean.TRUE);
                        }
                        return fd;
                    }
                };

                assertMemoryLeak(ff, () -> {
                    staticOverrides.freeLeakedReaders(true);
                    execute("DROP TABLE IF EXISTS t");
                    execute("""
                            CREATE TABLE t (
                                ts TIMESTAMP,
                                id LONG,
                                sym SYMBOL
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """);
                    execute("""
                            INSERT INTO t
                            SELECT
                                timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts,
                                x AS id,
                                's' || (x % 3) AS sym
                            FROM long_sequence(20)
                            """);
                    execute("""
                            INSERT INTO t
                            SELECT
                                timestamp_sequence('2026-01-02T00:00:00.000000Z', 1_000_000L) AS ts,
                                x + 20 AS id,
                                's' || (x % 3) AS sym
                            FROM long_sequence(20)
                            """);
                    if (isParquet) {
                        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= '2026-01-01' AND ts < '2026-01-02'");
                    }

                    final TableToken token = engine.verifyTableName("t");
                    // BATCH shares one TableReader snapshot across scans of the same table.
                    final int expectedReaders = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? 1 : legacyExpectedReaders;
                    final ObjList<TableReader> warm = new ObjList<>(expectedReaders + 1);
                    for (int i = 0; i < expectedReaders + 1; i++) {
                        warm.add(engine.getReader(token));
                    }
                    for (int i = 0; i < warm.size(); i++) {
                        warm.getQuick(i).close();
                    }

                    final long leaksBefore = engine.getMetrics().healthMetrics().readerLeakCounter();
                    try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                        ctx.with(sqlExecutionContext.getSecurityContext(), null);

                        try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                            RecordCursor cursor = factory.getCursor(ctx);
                            Assert.assertEquals(expectedReaders, engine.getBusyReaderCount());
                            int rows = 0;
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(1);
                                rows++;
                            }
                            Assert.assertTrue(rows > 0);

                            execute("INSERT INTO t VALUES ('2026-01-03T00:00:00.000000Z', 100, 's0')");
                            execute("INSERT INTO t VALUES ('2026-01-02T00:00:01.000000Z', 102, 's2')");
                            if ((warm.getQuick(0).getTxFile().unsafeReadVersion() & 1L) == 0L) {
                                execute("INSERT INTO t VALUES ('2026-01-04T00:00:00.000000Z', 103, 's1')");
                            }

                            isFailTxnMremap.set(true);
                            try {
                                cursor.close();
                                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                                    Assert.fail("Expected cursor.close() to report _txn mremap ENOMEM cleanup failure");
                                }
                            } catch (CairoException e) {
                                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                                    throw e;
                                }
                                TestUtils.assertContains(e.getFlyweightMessage(), "could not remap file");
                            } finally {
                                isFailTxnMremap.set(false);
                            }

                            // Every child cursor closed on its own: all readers attempted _txn remap,
                            // none leaked to QueryProgress, and busyReaderCount is 0 before factory.close().
                            Assert.assertTrue(
                                    "Expected at least " + expectedReaders + " mremap failures, got " + txnMremapFailCount.get(),
                                    txnMremapFailCount.get() >= expectedReaders
                            );
                            Assert.assertEquals(0, engine.getBusyReaderCount());
                            Assert.assertEquals(
                                    leaksBefore,
                                    engine.getMetrics().healthMetrics().readerLeakCounter()
                            );

                            // The factory itself remains cleanly reusable after the close failure.
                            try (RecordCursor retryCursor = factory.getCursor(ctx)) {
                                int retryRows = 0;
                                while (retryCursor.hasNext()) {
                                    retryCursor.getRecord().getLong(1);
                                    retryRows++;
                                }
                                Assert.assertTrue(retryRows > rows);
                            }
                        }
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                });
            }
        }
    }

    @Test
    public void testLeakCleanupPreservesPrimaryExceptionWhenCloseAndExpelThrows() throws Exception {
        // When a query fails with a reused FiberLocal exception (e.g. SqlTimeoutException) and
        // QueryProgress.unregisterAndCleanup() expels multiple leaked readers whose closeAndExpel()
        // also throws, every leaked reader must still be freed, the primary exception must not be
        // replaced by the cleanup failure, and the reused FiberLocal exception must not be mutated
        // with suppressed exceptions.
        final AtomicBoolean isFailTxnMremap = new AtomicBoolean(false);
        final AtomicInteger txnMremapFailCount = new AtomicInteger(0);
        final ConcurrentHashMap<Long, Boolean> txnFds = new ConcurrentHashMap<>();

        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                txnFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public int errno() {
                if (isFailTxnMremap.get()) {
                    return 12; // ENOMEM
                }
                return super.errno();
            }

            @Override
            public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                if (isFailTxnMremap.get() && mode == Files.MAP_RO && Boolean.TRUE.equals(txnFds.get(fd))) {
                    txnMremapFailCount.incrementAndGet();
                    return FilesFacade.MAP_FAILED;
                }
                return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                long fd = super.openRO(name);
                if (fd > -1 && Utf8s.endsWithAscii(name, "_txn")) {
                    txnFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            staticOverrides.freeLeakedReaders(true);
            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        id LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO t VALUES ('2026-01-01T00:00:00.000000Z', 1)");
            execute("INSERT INTO t VALUES ('2026-01-02T00:00:10.000000Z', 2)");

            final TableToken token = engine.verifyTableName("t");
            // Warm 3 pooled readers so 1 stays idle pinning the old _txn mapping in MmapCache.
            final TableReader p1 = engine.getReader(token);
            final TableReader p2 = engine.getReader(token);
            final TableReader p3 = engine.getReader(token);
            p1.close();
            p2.close();
            p3.close();

            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                try (
                        RecordCursorFactory factory = new QueryProgress(
                                engine.getQueryRegistry(),
                                "select * from t",
                                new TwoReaderLeakingTimeoutFactory(
                                        metadata,
                                        token,
                                        () -> {
                                            try {
                                                execute("INSERT INTO t VALUES ('2026-01-03T00:00:00.000000Z', 3)");
                                                execute("INSERT INTO t VALUES ('2026-01-02T00:00:01.000000Z', 4)");
                                                if ((p1.getTxFile().unsafeReadVersion() & 1L) == 0L) {
                                                    execute("INSERT INTO t VALUES ('2026-01-04T00:00:00.000000Z', 5)");
                                                }
                                            } catch (SqlException ex) {
                                                throw new RuntimeException(ex);
                                            }
                                            isFailTxnMremap.set(true);
                                        }
                                )
                        )
                ) {
                    try {
                        factory.getCursor(sqlExecutionContext);
                        Assert.fail("Expected SqlTimeoutException");
                    } catch (SqlTimeoutException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "simulated timeout");
                        Assert.assertEquals(
                                "Reused FiberLocal exception must not accumulate suppressed cleanup failures",
                                0,
                                e.getSuppressed().length
                        );
                    } finally {
                        isFailTxnMremap.set(false);
                    }
                    Assert.assertEquals(2, txnMremapFailCount.get());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(2, engine.getMetrics().healthMetrics().readerLeakCounter());
                }
            }
        });
    }

    @Test
    public void testLeakExpelsIntervalCursorReaderWithoutDoubleClose() throws Exception {
        // AbstractIntervalPartitionFrameCursor.close() frees its reader unconditionally without an
        // isActive() guard. Expelling the leaked reader on QueryProgress cleanup marks it closed
        // and detaches it from ReaderPool, so closing the leaking factory later neither throws a
        // pool double-close error nor closes a concurrent query's reader.
        assertMemoryLeak(() -> {
            staticOverrides.freeLeakedReaders(true);
            execute(
                    """
                            CREATE TABLE x AS (
                                SELECT
                                    x AS id,
                                    timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                FROM long_sequence(20)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            TableToken token = engine.verifyTableName("x");
            // Warm ReaderPool slot 0 so the leaking query and concurrent query compete for slot 0.
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            try (
                    SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(engine, 1);
                    SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(engine, 1)
            ) {
                ctx1.with(sqlExecutionContext.getSecurityContext(), null);
                ctx2.with(sqlExecutionContext.getSecurityContext(), null);

                RecordCursorFactory inner = unwrapQueryProgress(
                        engine.select("SELECT id FROM x WHERE ts >= '2026-01-01T00:00:00.000000Z'", ctx1)
                );
                RecordCursorFactory leakingFactory = new QueryProgress(
                        engine.getQueryRegistry(),
                        "SELECT id FROM x WHERE ts >= '2026-01-01T00:00:00.000000Z'",
                        new LeakingRecordCursorFactory(inner)
                );

                // First: zero-concurrency close of the leaking factory must not throw double close.
                try (RecordCursor cursor = leakingFactory.getCursor(ctx1)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals(1, engine.getMetrics().healthMetrics().readerLeakCounter());
                leakingFactory.close();
                Assert.assertEquals(0, engine.getBusyReaderCount());

                // Second: with a concurrent query holding slot 0 before the leaking factory closes,
                // closing the leaking factory must leave the concurrent reader active and locked.
                RecordCursorFactory inner2 = unwrapQueryProgress(
                        engine.select("SELECT id FROM x WHERE ts >= '2026-01-01T00:00:00.000000Z'", ctx1)
                );
                RecordCursorFactory leakingFactory2 = new QueryProgress(
                        engine.getQueryRegistry(),
                        "SELECT id FROM x WHERE ts >= '2026-01-01T00:00:00.000000Z'",
                        new LeakingRecordCursorFactory(inner2)
                );
                try (RecordCursor cursor = leakingFactory2.getCursor(ctx1)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals(2, engine.getMetrics().healthMetrics().readerLeakCounter());

                try (
                        RecordCursorFactory q2Factory = engine.select("SELECT id FROM x", ctx2);
                        RecordCursor q2Cursor = q2Factory.getCursor(ctx2)
                ) {
                    Assert.assertEquals(1, engine.getBusyReaderCount());
                    leakingFactory2.close();
                    Assert.assertEquals(1, engine.getBusyReaderCount());

                    try {
                        execute("DROP TABLE x");
                        Assert.fail("Expected DROP TABLE to fail while Q2 holds an open cursor");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "busyReader");
                    }

                    int rowCount = 0;
                    while (q2Cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.assertEquals(20, rowCount);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
        });
    }

    @Test
    public void testLeakExpelsReaderSoDelayedFactoryCloseCannotDoubleCloseConcurrentQuery() throws Exception {
        // When QueryProgress reclaims a leaked reader with freeLeakedReaders=true, expelling the
        // reader prevents ReaderPool from handing the same ReaderPool.R instance to a concurrent
        // query whose live slot would otherwise be closed when the leaking factory shuts down.
        assertMemoryLeak(() -> {
            staticOverrides.freeLeakedReaders(true);
            execute("CREATE TABLE x AS (SELECT rnd_int() a FROM long_sequence(20))");
            TableToken token = engine.verifyTableName("x");
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            try (
                    SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(engine, 1);
                    SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(engine, 1);
                    SqlExecutionContextImpl ctx3 = new SqlExecutionContextImpl(engine, 1)
            ) {
                ctx1.with(sqlExecutionContext.getSecurityContext(), null);
                ctx2.with(sqlExecutionContext.getSecurityContext(), null);
                ctx3.with(sqlExecutionContext.getSecurityContext(), null);

                RecordCursorFactory inner = unwrapQueryProgress(engine.select("SELECT a FROM x", ctx1));
                RecordCursorFactory leakingFactory = new QueryProgress(
                        engine.getQueryRegistry(),
                        "SELECT a FROM x",
                        new LeakingRecordCursorFactory(inner)
                );

                try (RecordCursor cursor = leakingFactory.getCursor(ctx1)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals(1, engine.getMetrics().healthMetrics().readerLeakCounter());

                try (
                        RecordCursorFactory q2Factory = engine.select("SELECT a FROM x", ctx2);
                        RecordCursor q2Cursor = q2Factory.getCursor(ctx2)
                ) {
                    Assert.assertEquals(1, engine.getBusyReaderCount());

                    // Closing the leaking factory must not affect Q2's reader in slot 0.
                    leakingFactory.close();
                    Assert.assertEquals(1, engine.getBusyReaderCount());

                    // A third concurrent query must borrow a distinct slot rather than aliasing Q2.
                    try (
                            RecordCursorFactory q3Factory = engine.select("SELECT a FROM x", ctx3);
                            RecordCursor q3Cursor = q3Factory.getCursor(ctx3)
                    ) {
                        Assert.assertEquals(2, engine.getBusyReaderCount());
                        Assert.assertTrue(q3Cursor.hasNext());
                    }
                    Assert.assertEquals(1, engine.getBusyReaderCount());

                    try {
                        execute("DROP TABLE x");
                        Assert.fail("Expected DROP TABLE to fail while Q2 holds an open cursor");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "busyReader");
                    }

                    int rowCount = 0;
                    while (q2Cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.assertEquals(20, rowCount);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
        });
    }

    @Test
    public void testLeakPrevention() throws Exception {
        assertMemoryLeak(() -> {
            staticOverrides.freeLeakedReaders(true);
            // assemble factory
            engine.execute("create table x as (select rnd_int() a from long_sequence(20))");
            TableToken token = engine.verifyTableName("x");
            try (TableMetadata metadata = engine.getTableMetadata(token)) {

                // select all columns
                IntList columnIndexes = new IntList();
                IntList columnSizes = new IntList();
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    columnIndexes.add(i);
                    columnSizes.add(ColumnType.pow2SizeOf(metadata.getColumnType(i)));
                }

                try (
                        RecordCursorFactory factory = new QueryProgress(
                                engine.getQueryRegistry(),
                                "select * from x",
                                new LeakingRecordCursorFactory(
                                        new PageFrameRecordCursorFactory(
                                                engine.getConfiguration(),
                                                metadata,
                                                new FullPartitionFrameCursorFactory(
                                                        token,
                                                        TableUtils.ANY_TABLE_VERSION,
                                                        TestUtils.tableDescriptor(metadata),
                                                        PartitionFrameCursorFactory.ORDER_ASC,
                                                        null,
                                                        false
                                                ),
                                                new PageFrameRowCursorFactory(PartitionFrameCursorFactory.ORDER_ASC),
                                                false,
                                                null,
                                                true,
                                                columnIndexes,
                                                columnSizes,
                                                true,
                                                metadata.getTimestampIndex() != -1,
                                                false
                                        )
                                )
                        )
                ) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor(
                                """
                                        a
                                        -1148479920
                                        315515118
                                        1548800833
                                        -727724771
                                        73575701
                                        -948263339
                                        1326447242
                                        592859671
                                        1868723706
                                        -847531048
                                        -1191262516
                                        -2041844972
                                        -1436881714
                                        -1575378703
                                        806715481
                                        1545253512
                                        1569490116
                                        1573662097
                                        -409854405
                                        339631474
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true
                        );
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(1, engine.getMetrics().healthMetrics().readerLeakCounter());
                }
            }
        });
    }

    @Test
    public void testLeakPreventionMultipleReaders() throws Exception {
        // A query that leaks two or more readers exercises the cleanup loop in
        // QueryProgress.unregisterAndCleanup. Each leaked reader still references the
        // QueryProgress as its pool supervisor, so closing it re-enters onResourceReturned()
        // -> readers.remove(). A fixed-index walk (Misc.freeObjListAndClear) would resize the
        // list mid-iteration and skip the second reader - leaving it borrowed (pool capacity
        // lost) and tripping an assertion under -ea. Both readers must return to the pool.
        assertMemoryLeak(() -> {
            staticOverrides.freeLeakedReaders(true);
            engine.execute("create table x as (select rnd_int() a from long_sequence(20))");
            TableToken token = engine.verifyTableName("x");
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                try (
                        RecordCursorFactory factory = new QueryProgress(
                                engine.getQueryRegistry(),
                                "select * from x",
                                new TwoReaderLeakingFactory(metadata, token)
                        )
                ) {
                    //noinspection EmptyTryBlock
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        // Opening then closing the cursor leaks both borrowed readers; the
                        // close path must free both without throwing.
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(2, engine.getMetrics().healthMetrics().readerLeakCounter());
                }
            }
        });
    }

    @Test
    public void testSQLErrorsAreRecordedInMetrics() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table abc(a int, b int, c int)");
            Rnd rnd = TestUtils.generateRandom(LOG);
            int n = rnd.nextInt(10);
            for (int i = 0; i < n; i++) {
                assertException("select x from abc", 7, "Invalid column: x");
            }
            Assert.assertEquals(n, engine.getMetrics().healthMetrics().queryErrorCounter());
        });
    }

    private static RecordCursorFactory unwrapQueryProgress(RecordCursorFactory factory) {
        while (factory instanceof QueryProgress qp) {
            factory = qp.getBaseFactory();
        }
        return factory;
    }

    private static class LeakingRecordCursor implements DelegatingRecordCursor {
        private RecordCursor base;

        @Override
        public void close() {
            // don't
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

    private static class TwoReaderLeakingFactory extends AbstractRecordCursorFactory {
        private final TableToken token;

        private TwoReaderLeakingFactory(RecordMetadata metadata, TableToken token) {
            super(metadata);
            this.token = token;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            // Borrow two readers through the supervised path so both land in the QueryProgress
            // leaked-readers list, then return a no-op-close cursor so neither is returned when
            // the cursor closes. The borrowed references are intentionally discarded: ownership
            // passes to the QueryProgress supervisor, whose cleanup must free them.
            executionContext.getReader(token);
            executionContext.getReader(token);
            return EmptyTableRecordCursor.INSTANCE;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }
    }

    private static class TwoReaderLeakingTimeoutFactory extends AbstractRecordCursorFactory {
        private final Runnable beforeThrow;
        private final TableToken token;

        private TwoReaderLeakingTimeoutFactory(RecordMetadata metadata, TableToken token, Runnable beforeThrow) {
            super(metadata);
            this.token = token;
            this.beforeThrow = beforeThrow;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            executionContext.getReader(token);
            executionContext.getReader(token);
            beforeThrow.run();
            throw SqlTimeoutException.timeout("simulated timeout");
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }
    }

    private static class LeakingRecordCursorFactory implements RecordCursorFactory {
        private final RecordCursorFactory baseFactory;
        private final LeakingRecordCursor cursor = new LeakingRecordCursor();

        public LeakingRecordCursorFactory(RecordCursorFactory baseFactory) {
            this.baseFactory = baseFactory;
        }

        @Override
        public void close() {
            try {
                // BATCH checks out pooled executions that baseFactory.close() does not own;
                // close the leaked inner cursor here so delayed factory close tests that the
                // expelled reader cannot double-close a concurrent query and frees execution memory.
                if (cursor.base != null && baseFactory.supportsConcurrentExecutions()) {
                    Misc.free(cursor.base);
                    cursor.base = null;
                }
            } finally {
                this.baseFactory.close();
            }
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
