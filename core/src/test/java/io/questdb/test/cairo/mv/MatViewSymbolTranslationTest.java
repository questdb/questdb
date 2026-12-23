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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.mv.MatViewColumnMapping;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewSymbolTranslationCache;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.SqlCompiler;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class MatViewSymbolTranslationTest extends AbstractCairoTest {

    @Test
    public void testAlterMatViewAsSwitchingAndRemovingSymbolColumn() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP,
                        sym1 SYMBOL,
                        sym2 SYMBOL,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A1', 'B1', 1),
                        ('2024-01-01T00:20:00.000000Z', 'A2', 'B2', 2),
                        ('2024-01-01T00:30:00.000000Z', 'A3', 'B3', 3),
                        ('2024-01-01T00:40:00.000000Z', 'A4', 'B4', 4)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym1 AS sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache for sym1 -> sym.
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'A1', 'B1', 10)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(4, cache.getCachedSymbolCount(1));

            // Switch the view SQL to group by sym2 instead of sym1.
            execute("""
                    ALTER MATERIALIZED VIEW mv AS (
                        SELECT ts, sym2 AS sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    )
                    """);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();

            Assert.assertTrue("switching base symbol column must reset cache", cache.getResetCount() >= 1);
            assertQuery("SELECT ts, sym, total FROM mv ORDER BY sym").expectSize().noLeakCheck().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tB1\t11
                    2024-01-01T00:00:00.000000Z\tB2\t2
                    2024-01-01T00:00:00.000000Z\tB3\t3
                    2024-01-01T00:00:00.000000Z\tB4\t4
                    """);

            // Now switch the view SQL so it produces no static SYMBOL column at all.
            execute("""
                    ALTER MATERIALIZED VIEW mv AS (
                        SELECT ts, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    )
                    """);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();

            Assert.assertEquals(0, cache.getCachedSymbolCount(1));
            assertQuery("SELECT ts, sym, total FROM mv").timestamp("ts").expectSize().noLeakCheck().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\t\t20
                    """);
        });
    }

    @Test
    public void testBaseTableChangeSymbolCapacityResetsCache() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 16, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 's0', 1),
                        ('2024-01-01T00:20:00.000000Z', 's1', 2),
                        ('2024-01-01T00:30:00.000000Z', 's2', 3),
                        ('2024-01-01T00:40:00.000000Z', 's3', 4)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Populate cache.
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 's0', 10)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            // Change base table symbol capacity (allocates new columnNameTxn on base).
            execute("ALTER TABLE base ALTER COLUMN sym SYMBOL CAPACITY 128");
            drainWalQueue();

            execute("INSERT INTO base VALUES ('2024-01-01T00:55:00.000000Z', 's1', 20)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(1, cache.getResetCount());
            cache.resetStats();

            // Next refresh must hit the newly warmed cache without another reset.
            execute("INSERT INTO base VALUES ('2024-01-01T00:56:00.000000Z', 's2', 30)");
            drainWalAndMatViewQueues();
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(4, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            assertQuery("SELECT ts, sym, total FROM mv ORDER BY sym").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\ts0\t11
                    2024-01-01T00:00:00.000000Z\ts1\t22
                    2024-01-01T00:00:00.000000Z\ts2\t33
                    2024-01-01T00:00:00.000000Z\ts3\t4
                    """);
        });
    }

    @Test
    public void testBaseTableDropAndAddSymbolColumnResetsCache() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'OLD_A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'OLD_B', 2),
                        ('2024-01-01T00:30:00.000000Z', 'OLD_C', 3),
                        ('2024-01-01T00:40:00.000000Z', 'OLD_D', 4)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache: base keys 0..3 -> OLD_A..OLD_D.
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'OLD_A', 10)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(4, cache.getMissCount());

            // Drop and re-add sym on base table so keys 0, 1 now map to NEW_X, NEW_Y.
            execute("ALTER TABLE base DROP COLUMN sym");
            execute("ALTER TABLE base ADD COLUMN sym SYMBOL");
            drainWalAndMatViewQueues();

            execute("""
                    INSERT INTO base (ts, sym, v) VALUES
                        ('2024-01-01T01:10:00.000000Z', 'NEW_X', 100),
                        ('2024-01-01T01:20:00.000000Z', 'NEW_Y', 200)
                    """);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();

            Assert.assertTrue("cache must reset after base column drop+add", cache.getResetCount() >= 1);
            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\t\t20
                    2024-01-01T01:00:00.000000Z\tNEW_X\t100
                    2024-01-01T01:00:00.000000Z\tNEW_Y\t200
                    """);
        });
    }

    @Test
    public void testBasicCacheWarmupAndHitAcrossRefreshes() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'BTC', 100.0),
                        ('2024-01-01T00:20:00.000000Z', 'ETH', 50.0),
                        ('2024-01-01T00:30:00.000000Z', 'SOL', 25.0),
                        ('2024-01-01T00:40:00.000000Z', 'AVAX', 10.0)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(price) AS total, count() AS cnt
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            // Initial refresh ran with initialSymbolCount == 0 (empty view), so fast path skipped.
            Assert.assertEquals(0, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            // Refresh 2 triggers WAL segment roll (4 rows >= rollover 4) and loads initialSymbolCount = 4.
            // Each of the 4 symbols translates once on miss and enters the cache.
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'BTC', 10.0)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(0, cache.getHitCount());
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(4, cache.getCachedSymbolCount(1));

            // Refresh 3: all 4 symbols must hit the cache with zero misses!
            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:55:00.000000Z', 'ETH', 5.0)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(4, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            // Refresh 4 (new hour bucket with same symbols): still 100% cache hits!
            cache.resetStats();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T01:10:00.000000Z', 'BTC', 1.0),
                        ('2024-01-01T01:20:00.000000Z', 'ETH', 2.0),
                        ('2024-01-01T01:30:00.000000Z', 'SOL', 3.0),
                        ('2024-01-01T01:40:00.000000Z', 'AVAX', 4.0)
                    """);
            drainWalAndMatViewQueues();

            Assert.assertEquals(4, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            assertQuery("SELECT ts, sym, total, cnt FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal\tcnt
                    2024-01-01T00:00:00.000000Z\tAVAX\t10.0\t1
                    2024-01-01T00:00:00.000000Z\tBTC\t110.0\t2
                    2024-01-01T00:00:00.000000Z\tETH\t55.0\t2
                    2024-01-01T00:00:00.000000Z\tSOL\t25.0\t1
                    2024-01-01T01:00:00.000000Z\tAVAX\t4.0\t1
                    2024-01-01T01:00:00.000000Z\tBTC\t1.0\t1
                    2024-01-01T01:00:00.000000Z\tETH\t2.0\t1
                    2024-01-01T01:00:00.000000Z\tSOL\t3.0\t1
                    """);
        });
    }

    @Test
    public void testCacheOomResilienceOnOpenAndPut() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000),
                        'sym_' || x,
                        x
                    FROM long_sequence(600)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            final TableToken baseToken = engine.verifyTableName("base");
            final TableToken viewToken = engine.verifyTableName("mv");
            final MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache();
            try (
                    TableReader baseReader = engine.getReader(baseToken);
                    WalWriter walWriter = engine.getWalWriter(viewToken);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                        compiler.getAsm(),
                        factory.getMetadata(),
                        walWriter.getMetadata(),
                        false,
                        configuration
                );
                // 1) Force OOM during initial cache open (restoreInitialCapacity).
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                    final long savedLimit = Unsafe.getRssMemLimit();
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                    try {
                        MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache);
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                    }
                    // Must fall back cleanly without throwing.
                    copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                    row.cancel();
                    MatViewColumnMapping.resetSymbolTranslation(copier);
                }
                Assert.assertEquals(0, cache.getCachedSymbolCount(1));

                // 2) Open cache normally, populate first 10 keys in ascending order (page 0), then force OOM on page 1
                // so putIfPageExists fills remaining page-0 keys (advancing maxCachedBaseKey) without allocating.
                try (
                        RecordCursorFactory seqFactory = compiler.compile("SELECT ts, sym, v AS total FROM base", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor cursor = seqFactory.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier seqCopier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(),
                            seqFactory.getMetadata(),
                            walWriter.getMetadata(),
                            false,
                            configuration
                    );
                    Assert.assertTrue(cursor.hasNext());
                    boolean prepared = false;
                    int rows = 0;
                    final long savedLimit = Unsafe.getRssMemLimit();
                    try {
                        do {
                            final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                            if (!prepared) {
                                MatViewColumnMapping.prepareSymbolTranslation(seqCopier, cursor, walWriter, cache);
                                prepared = true;
                            }
                            if (rows == 256) {
                                // Page 0 holds keys 0..255; force OOM on key 256 (page 1).
                                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                            }
                            seqCopier.copy(sqlExecutionContext, cursor.getRecord(), row);
                            row.cancel();
                            rows++;
                        } while (cursor.hasNext());
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                        MatViewColumnMapping.resetSymbolTranslation(seqCopier);
                    }
                    Assert.assertEquals(600, rows);
                    Assert.assertEquals(256, cache.getCachedSymbolCount(1));
                }

                // Also test OOM during put() while page 0 still has empty slots (keys 0..9 then key 300 triggers OOM,
                // then key 20 is stored via putIfPageExists and advances maxCachedBaseKey).
                cache.close();
                try (
                        RecordCursorFactory sparseOomFactory = compiler.compile(
                                "SELECT ts, sym, v AS total FROM base WHERE v <= 10 OR v = 300 OR v = 20 ORDER BY CASE WHEN v = 300 THEN 1 WHEN v = 20 THEN 2 ELSE 0 END, v",
                                sqlExecutionContext
                        ).getRecordCursorFactory();
                        RecordCursor cursor = sparseOomFactory.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier oomCopier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(),
                            sparseOomFactory.getMetadata(),
                            walWriter.getMetadata(),
                            false,
                            configuration
                    );
                    Assert.assertTrue(cursor.hasNext());
                    boolean prepared = false;
                    int rows = 0;
                    final long savedLimit = Unsafe.getRssMemLimit();
                    try {
                        do {
                            final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                            if (!prepared) {
                                MatViewColumnMapping.prepareSymbolTranslation(oomCopier, cursor, walWriter, cache);
                                prepared = true;
                            }
                            if (rows == 10) {
                                // Key for v=300 needs a new page / hash map -> hits OOM and sets isOomStopped=true;
                                // next row (v=20) lives in page 0 -> stored via putIfPageExists!
                                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                            }
                            oomCopier.copy(sqlExecutionContext, cursor.getRecord(), row);
                            row.cancel();
                            rows++;
                        } while (cursor.hasNext());
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                        MatViewColumnMapping.resetSymbolTranslation(oomCopier);
                    }
                    Assert.assertEquals(12, rows);
                    Assert.assertEquals(11, cache.getCachedSymbolCount(1));
                }
                walWriter.rollback();
            } finally {
                cache.close();
            }
        });
    }

    @Test
    public void testCastErrorReportsFailingColumnWithTranslatedSymbol() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 2);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, val VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', '10'),
                        ('2024-01-01T00:20:00.000000Z', 'B', '20')
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv (ts TIMESTAMP, sym SYMBOL, val INT) AS (
                        SELECT ts, sym, first(val) AS val
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache cleanly.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'A', '30')");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));

            // Insert a row that triggers ImplicitCastException on val (VARCHAR -> INT) alongside translated sym.
            execute("INSERT INTO base VALUES ('2024-01-01T01:10:00.000000Z', 'A', 'not_an_int')");
            drainWalAndMatViewQueues();

            final MatViewState state = getViewState("mv");
            Assert.assertTrue(state.isInvalid());
            Assert.assertTrue(state.tryLock());
            try {
                TestUtils.assertContains(state.getInvalidationReason(), "[from=val, to=val]");
            } finally {
                state.unlock();
            }
            // Cached committed view symbols remain valid after rollback.
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));
        });
    }

    @Test
    public void testComputedAndFallbackSymbolColumns() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, txt STRING, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'aa', 's1', 1),
                        ('2024-01-01T00:20:00.000000Z', 'bb', 's2', 2),
                        ('2024-01-01T02:10:00.000000Z', 'aa', 's1', 3),
                        ('2024-01-01T02:20:00.000000Z', 'bb', 's2', 4)
                    """);
            drainWalQueue();

            // 1) Computed symbol (upper(sym)::SYMBOL), STRING -> SYMBOL, first(sym).
            execute("""
                    CREATE MATERIALIZED VIEW mv_computed (
                        ts TIMESTAMP,
                        up_sym SYMBOL,
                        txt_sym SYMBOL,
                        first_sym SYMBOL,
                        total LONG
                    ) AS (
                        SELECT ts, upper(sym)::SYMBOL AS up_sym, txt AS txt_sym, first(sym) AS first_sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Trigger two refreshes so mv_computed warms up and exercises steady-state fallback paths.
            execute("INSERT INTO base VALUES ('2024-01-01T02:30:00.000000Z', 'aa', 's1', 10)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('2024-01-01T02:40:00.000000Z', 'bb', 's2', 20)");
            drainWalAndMatViewQueues();

            assertQuery("SELECT ts, up_sym, txt_sym, first_sym, total FROM mv_computed ORDER BY ts, up_sym")
                    .timestamp("ts").expectSize().noLeakCheck().returns("""
                    ts\tup_sym\ttxt_sym\tfirst_sym\ttotal
                    2024-01-01T00:00:00.000000Z\tAA\ts1\taa\t1
                    2024-01-01T00:00:00.000000Z\tBB\ts2\tbb\t2
                    2024-01-01T02:00:00.000000Z\tAA\ts1\taa\t13
                    2024-01-01T02:00:00.000000Z\tBB\ts2\tbb\t24
                    """);
            // Computed view has no static SYMBOL->SYMBOL columns so cache stays empty.
            Assert.assertEquals(0, getCache("mv_computed").getHitCount());
            Assert.assertEquals(0, getCache("mv_computed").getMissCount());

            // 2) Exercise SAMPLE BY ... FILL(NULL) (NullIncludingSymbolTable) and FILL('missing_const') (FillValueSymbolTable)
            // directly through MatViewColumnMapping + MatViewSymbolTranslationCache into a WAL table.
            execute("CREATE TABLE fill_dst (ts TIMESTAMP, sym SYMBOL, total LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO fill_dst VALUES ('2024-01-01T00:00:00.000000Z', 'aa', 0), ('2024-01-01T00:00:00.000000Z', 'bb', 0)");
            drainWalQueue();
            engine.releaseInactive();

            final MatViewSymbolTranslationCache fillCache = new MatViewSymbolTranslationCache();
            try (
                    WalWriter w = engine.getWalWriter(engine.verifyTableName("fill_dst"));
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                try (
                        RecordCursorFactory f1 = compiler.compile("SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h FILL(NULL)", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c1 = f1.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f1.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c1, w, copier, fillCache);
                    Assert.assertEquals(2, fillCache.getCachedSymbolCount(1));
                }
                // FillValueSymbolTable ('missing_const' not in base symbol table) must fall back cleanly.
                try (
                        RecordCursorFactory f2 = compiler.compile("SELECT ts, first(sym) AS sym, sum(v) AS total FROM base SAMPLE BY 1h FILL('missing_const', 0)", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c2 = f2.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f2.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c2, w, copier, fillCache);
                }
                w.commit();
            } finally {
                fillCache.close();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM fill_dst WHERE sym = 'missing_const'").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count
                    1
                    """);
        });
    }

    @Test
    public void testDenseAndSparseSymbolDistributions() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 100);

            execute("CREATE TABLE base (ts TIMESTAMP, id LONG, sym SYMBOL CAPACITY 4096, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // 1,500 distinct symbols crossing multiple 256-slot DirectIntIntPagedMap pages.
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000),
                        x,
                        'S_' || x,
                        x
                    FROM long_sequence(1_500)
                    """);
            drainWalQueue();

            // Dense view: sees all 1,500 symbols.
            execute("""
                    CREATE MATERIALIZED VIEW mv_dense AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            // Sparse view: only sees 10 high-index symbols (keys 1400..1499 step 10).
            execute("""
                    CREATE MATERIALIZED VIEW mv_sparse AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        WHERE id >= 1_400 AND id % 10 = 0
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Refresh 2 populates both caches.
            execute("INSERT INTO base VALUES ('2024-01-01T00:59:00.000000Z', 1_450, 'S_1450', 1)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache denseCache = getCache("mv_dense");
            final MatViewSymbolTranslationCache sparseCache = getCache("mv_sparse");
            Assert.assertEquals(1_500, denseCache.getCachedSymbolCount(1));
            Assert.assertEquals(11, sparseCache.getCachedSymbolCount(1));

            // Refresh 3 hits both caches 100%.
            denseCache.resetStats();
            sparseCache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:59:01.000000Z', 1_450, 'S_1450', 2)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(1_500, denseCache.getHitCount());
            Assert.assertEquals(0, denseCache.getMissCount());
            Assert.assertEquals(11, sparseCache.getHitCount());
            Assert.assertEquals(0, sparseCache.getMissCount());

            assertQuery("SELECT count(), sum(total) FROM mv_dense").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum
                    1500\t1125753
                    """);
            assertQuery("SELECT count(), sum(total) FROM mv_sparse").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum
                    11\t15953
                    """);
        });
    }

    @Test
    public void testJoinedNonWalLookupTableTruncateResetsCache() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE dim (id INT, label SYMBOL)");
            execute("INSERT INTO dim VALUES (1, 'ALPHA'), (2, 'BETA')");

            execute("CREATE TABLE base (ts TIMESTAMP, dim_id INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 1, 10),
                        ('2024-01-01T00:20:00.000000Z', 2, 20)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv WITH BASE base AS (
                        SELECT b.ts, d.label, sum(b.v) AS total
                        FROM base b
                        JOIN dim d ON b.dim_id = d.id
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache: dim keys 0 -> ALPHA, 1 -> BETA.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 1, 5)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));

            // Hard-truncate non-WAL dim table: keys 0, 1 now map to GAMMA, DELTA!
            execute("TRUNCATE TABLE dim");
            execute("INSERT INTO dim VALUES (1, 'GAMMA'), (2, 'DELTA')");

            execute("INSERT INTO base VALUES ('2024-01-01T01:10:00.000000Z', 1, 100), ('2024-01-01T01:20:00.000000Z', 2, 200)");
            drainWalAndMatViewQueues();

            Assert.assertTrue("hard truncate of joined symbol table must reset cache", cache.getResetCount() >= 1);
            assertQuery("SELECT ts, label, total FROM mv ORDER BY ts, label").timestamp("ts").expectSize().returns("""
                    ts\tlabel\ttotal
                    2024-01-01T00:00:00.000000Z\tALPHA\t15
                    2024-01-01T00:00:00.000000Z\tBETA\t20
                    2024-01-01T01:00:00.000000Z\tDELTA\t200
                    2024-01-01T01:00:00.000000Z\tGAMMA\t100
                    """);
        });
    }

    @Test
    public void testMultipleSymbolColumnsAndDuplicateBaseColumn() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, exch SYMBOL, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'NYSE', 'AAPL', 1),
                        ('2024-01-01T00:20:00.000000Z', 'NASDAQ', 'MSFT', 2),
                        ('2024-01-01T00:30:00.000000Z', 'NYSE', 'MSFT', 3),
                        ('2024-01-01T00:40:00.000000Z', 'NASDAQ', 'AAPL', 4)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, exch, sym AS s1, sym AS s2, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Refresh 2 populates all 3 symbol column caches (exch, s1, s2).
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'NYSE', 'AAPL', 10)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1)); // exch
            Assert.assertEquals(2, cache.getCachedSymbolCount(2)); // s1
            Assert.assertEquals(2, cache.getCachedSymbolCount(3)); // s2

            // Refresh 3 hits all 3 columns for all 4 groups = 12 hits, 0 misses.
            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:55:00.000000Z', 'NASDAQ', 'MSFT', 20)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(12, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            assertQuery("SELECT ts, exch, s1, s2, total FROM mv ORDER BY exch, s1").expectSize().returns("""
                    ts\texch\ts1\ts2\ttotal
                    2024-01-01T00:00:00.000000Z\tNASDAQ\tAAPL\tAAPL\t4
                    2024-01-01T00:00:00.000000Z\tNASDAQ\tMSFT\tMSFT\t22
                    2024-01-01T00:00:00.000000Z\tNYSE\tAAPL\tAAPL\t11
                    2024-01-01T00:00:00.000000Z\tNYSE\tMSFT\tMSFT\t3
                    """);
        });
    }

    @Test
    public void testNewSymbolsArrivingAcrossRefreshesAndMultiBucketRepeat() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 2)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache for A, B.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'A', 10)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));

            // Insert 2 brand-new symbols (C, D) across TWO hourly buckets in the SAME refresh transaction!
            // Bucket 1: C, D miss keyOf and enter WalWriter.symbolMaps.
            // Bucket 2: C, D hit WalWriter.symbolMaps inside putSymResolved; A hits translation cache!
            cache.resetStats();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T01:10:00.000000Z', 'A', 1),
                        ('2024-01-01T01:20:00.000000Z', 'C', 2),
                        ('2024-01-01T01:30:00.000000Z', 'D', 3),
                        ('2024-01-01T02:10:00.000000Z', 'A', 4),
                        ('2024-01-01T02:20:00.000000Z', 'C', 5),
                        ('2024-01-01T02:30:00.000000Z', 'D', 6)
                    """);
            drainWalAndMatViewQueues();

            // A hit twice; C and D were local (>= initialSymbolCount) so not cached yet.
            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));

            // Next refresh rolls WAL segment (6 rows >= 4), so C and D become committed (< initialSymbolCount)
            // and enter the cache on miss.
            cache.resetStats();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T02:40:00.000000Z', 'C', 50),
                        ('2024-01-01T02:50:00.000000Z', 'D', 60)
                    """);
            drainWalAndMatViewQueues();

            Assert.assertEquals(1, cache.getHitCount()); // A
            Assert.assertEquals(2, cache.getMissCount()); // C, D learned once
            Assert.assertEquals(4, cache.getCachedSymbolCount(1));

            // One more refresh: A, C, D all hit cache with 0 misses!
            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T02:55:00.000000Z', 'D', 1)");
            drainWalAndMatViewQueues();
            Assert.assertEquals(3, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t11
                    2024-01-01T00:00:00.000000Z\tB\t2
                    2024-01-01T01:00:00.000000Z\tA\t1
                    2024-01-01T01:00:00.000000Z\tC\t2
                    2024-01-01T01:00:00.000000Z\tD\t3
                    2024-01-01T02:00:00.000000Z\tA\t4
                    2024-01-01T02:00:00.000000Z\tC\t55
                    2024-01-01T02:00:00.000000Z\tD\t67
                    """);
        });
    }

    @Test
    public void testNullEmptyAndUtf8Symbols() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            final String longSym = "L".repeat(300);
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES "
                    + "('2024-01-01T00:10:00.000000Z', '', 1), "
                    + "('2024-01-01T00:20:00.000000Z', 'café_日本語_🚀', 2), "
                    + "('2024-01-01T00:30:00.000000Z', '" + longSym + "', 3)");
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // First NULL arrives only AFTER view symbol table already exists (so symbolMapNullFlags starts false).
            execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', NULL, 10)");
            drainWalAndMatViewQueues();

            // Verify view's SymbolMapReader reports containsNullValue() == true!
            try (TableReader mvReader = engine.getReader("mv")) {
                Assert.assertTrue(mvReader.getSymbolMapReader(1).containsNullValue());
            }

            // Refresh again with an all-NULL hour bucket plus warm-cache hits on hour 0.
            final MatViewSymbolTranslationCache cache = getCache("mv");
            cache.resetStats();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:50:00.000000Z', 'café_日本語_🚀', 20),
                        ('2024-01-01T01:10:00.000000Z', NULL, 100)
                    """);
            drainWalAndMatViewQueues();

            Assert.assertEquals(3, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns(
                    "ts\tsym\ttotal\n"
                            + "2024-01-01T00:00:00.000000Z\t\t10\n"
                            + "2024-01-01T00:00:00.000000Z\t\t1\n"
                            + "2024-01-01T00:00:00.000000Z\t" + longSym + "\t3\n"
                            + "2024-01-01T00:00:00.000000Z\tcafé_日本語_🚀\t22\n"
                            + "2024-01-01T01:00:00.000000Z\t\t100\n"
            );
            assertQuery("SELECT count() FROM mv WHERE sym IS NULL").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count
                    2
                    """);
            assertQuery("SELECT count() FROM mv WHERE sym = ''").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count
                    1
                    """);
        });
    }

    @Test
    public void testParallelAndSerialExecutionModesWithO3() throws Exception {
        for (boolean parallel : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, String.valueOf(parallel));
                setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

                execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO base VALUES
                            ('2024-01-01T01:10:00.000000Z', 'A', 1),
                            ('2024-01-01T01:20:00.000000Z', 'B', 2),
                            ('2024-01-01T01:30:00.000000Z', 'C', 3),
                            ('2024-01-01T01:40:00.000000Z', 'D', 4)
                        """);
                drainWalQueue();

                execute("""
                        CREATE MATERIALIZED VIEW mv AS (
                            SELECT ts, sym, sum(v) AS total
                            FROM base
                            SAMPLE BY 1h
                        ) PARTITION BY DAY
                        """);
                drainWalAndMatViewQueues();
                engine.releaseInactive();

                // Out-of-order write into an earlier hour populates cache.
                execute("""
                        INSERT INTO base VALUES
                            ('2024-01-01T00:10:00.000000Z', 'A', 10),
                            ('2024-01-01T00:20:00.000000Z', 'B', 20)
                        """);
                drainWalAndMatViewQueues();

                final MatViewSymbolTranslationCache cache = getCache("mv");
                Assert.assertEquals(2, cache.getCachedSymbolCount(1));

                // Second O3 write hits cache.
                cache.resetStats();
                execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'A', 5)");
                drainWalAndMatViewQueues();

                Assert.assertEquals(2, cache.getHitCount());
                Assert.assertEquals(0, cache.getMissCount());

                assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                        ts\tsym\ttotal
                        2024-01-01T00:00:00.000000Z\tA\t15
                        2024-01-01T00:00:00.000000Z\tB\t20
                        2024-01-01T01:00:00.000000Z\tA\t1
                        2024-01-01T01:00:00.000000Z\tB\t2
                        2024-01-01T01:00:00.000000Z\tC\t3
                        2024-01-01T01:00:00.000000Z\tD\t4
                        """);
            });
            // Clean up between loop iterations.
            tearDown();
            setUp();
        }
    }

    @Test
    public void testProjectedNameMappedAndDroppedColumnView() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'X', 1),
                        ('2024-01-01T00:20:00.000000Z', 'Y', 2)
                    """);
            drainWalQueue();

            // Reordered columns + extra unmapped view column + extra ignored query column.
            execute("""
                    CREATE MATERIALIZED VIEW mv (
                        extra INT,
                        ts TIMESTAMP,
                        total LONG,
                        sym SYMBOL
                    ) AS (
                        SELECT ts, sym, sum(v) AS total, count() AS ignored_cnt
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            Assert.assertNotNull(getViewState("mv").getRecordProjectionForTesting());

            // Warm cache.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'X', 10)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(3));

            // Hit cache on projected view.
            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 'Y', 20)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            // Drop the unmapped 'extra' column so view has a tombstoned slot before sym.
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN extra");
            drainWalAndMatViewQueues();

            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'X', 100)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            assertQuery("SELECT ts, total, sym FROM mv ORDER BY sym").expectSize().returns("""
                    ts\ttotal\tsym
                    2024-01-01T00:00:00.000000Z\t111\tX
                    2024-01-01T00:00:00.000000Z\t22\tY
                    """);
        });
    }

    @Test
    public void testRefreshFullAndRangeKeepCacheWarm() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 2),
                        ('2024-01-01T01:10:00.000000Z', 'A', 3),
                        ('2024-01-01T01:20:00.000000Z', 'B', 4)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'A', 10)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));

            // FULL refresh uses truncateSoft (keeps symbol maps), so cache stays warm with 0 resets and 0 misses!
            cache.resetStats();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();

            Assert.assertEquals(4, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            // RANGE refresh also hits cache with 0 misses!
            cache.resetStats();
            execute("REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T00:59:59.999999Z'");
            drainWalAndMatViewQueues();

            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t11
                    2024-01-01T00:00:00.000000Z\tB\t2
                    2024-01-01T01:00:00.000000Z\tA\t3
                    2024-01-01T01:00:00.000000Z\tB\t4
                    """);
        });
    }

    @Test
    public void testStaleWalWriterWatermarkFallsBackSafely() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'S0', 1),
                        ('2024-01-01T00:20:00.000000Z', 'S1', 2)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            final TableToken viewToken = engine.verifyTableName("mv");
            // Acquire staleWriter while view has only 2 committed symbols (initialSymbolCount == 2).
            try (WalWriter staleWriter = engine.getWalWriter(viewToken)) {
                Assert.assertEquals(2, staleWriter.getSymbolCountWatermark(1));

                // Add 2 more symbols and refresh via another writer so view now has 4 symbols on disk.
                execute("""
                        INSERT INTO base VALUES
                            ('2024-01-01T00:30:00.000000Z', 'S2', 3),
                            ('2024-01-01T00:40:00.000000Z', 'S3', 4)
                        """);
                drainWalAndMatViewQueues();
                engine.releaseInactive();

                // Warm cache with all 4 symbols (viewKeys 0..3).
                execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'S0', 10)");
                drainWalAndMatViewQueues();

                final MatViewSymbolTranslationCache cache = getCache("mv");
                Assert.assertEquals(4, cache.getCachedSymbolCount(1));

                // Now copy all 4 symbols through staleWriter (whose initialSymbolCount is still 2!).
                // Keys < 2 hit fast path; keys >= 2 must fall back to slow path (local WAL diff) without corrupting WAL!
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile("SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(),
                            factory.getMetadata(),
                            staleWriter.getMetadata(),
                            false,
                            configuration
                    );
                    cache.resetStats();
                    boolean prepared = false;
                    try {
                        while (cursor.hasNext()) {
                            final TableWriter.Row row = staleWriter.newRow(cursor.getRecord().getTimestamp(0) + 3_600_000_000L);
                            if (!prepared) {
                                MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, staleWriter, cache);
                                prepared = true;
                            }
                            copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                            row.append();
                        }
                    } finally {
                        MatViewColumnMapping.resetSymbolTranslation(copier);
                    }
                    staleWriter.commitWithParams(
                            1704070800_000_000L,
                            1704074400_000_000L,
                            WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                    Assert.assertEquals(2, cache.getHitCount());
                    Assert.assertEquals(2, cache.getMissCount());
                }
            }
            drainWalQueue();

            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tS0\t11
                    2024-01-01T00:00:00.000000Z\tS1\t2
                    2024-01-01T00:00:00.000000Z\tS2\t3
                    2024-01-01T00:00:00.000000Z\tS3\t4
                    2024-01-01T01:00:00.000000Z\tS0\t11
                    2024-01-01T01:00:00.000000Z\tS1\t2
                    2024-01-01T01:00:00.000000Z\tS2\t3
                    2024-01-01T01:00:00.000000Z\tS3\t4
                    """);
        });
    }

    @Test
    public void testTableReaderSwapDoesNotResetCache() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 2)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache using ReaderPool slot #0.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'A', 10)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));
            cache.resetStats();

            // Hold ReaderPool slot #0 open so the next refresh MUST acquire a different TableReader instance!
            try (TableReader pinnedReader = engine.getReader("base")) {
                Assert.assertNotNull(pinnedReader);
                execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 'B', 20)");
                drainWalAndMatViewQueues();
            }

            Assert.assertEquals("switching TableReader instances must not reset cache", 0, cache.getResetCount());
            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            assertQuery("SELECT ts, sym, total FROM mv ORDER BY sym").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t11
                    2024-01-01T00:00:00.000000Z\tB\t22
                    """);
        });
    }

    @Test
    public void testTimestampAndSymbolOnlyView() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'S1'),
                        ('2024-01-01T00:20:00.000000Z', 'S2')
                    """);
            drainWalQueue();

            // Projected mapping with ONLY (ts, sym) (count() ignored by name mapping) -> nonSymbolCopier == null!
            execute("""
                    CREATE MATERIALIZED VIEW mv_only (ts TIMESTAMP, sym SYMBOL) AS (
                        SELECT ts, sym, count() AS ignored_cnt
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Reversed projected mapping with ONLY (sym, ts) -> nonSymbolCopier == null, projection != null!
            execute("""
                    CREATE MATERIALIZED VIEW mv_proj (sym SYMBOL, ts TIMESTAMP) AS (
                        SELECT ts, sym, count() AS ignored_cnt
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            Assert.assertNotNull(getViewState("mv_only").getRecordProjectionForTesting());
            Assert.assertNotNull(getViewState("mv_proj").getRecordProjectionForTesting());

            // Refresh 2 warms caches.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'S1')");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache idCache = getCache("mv_only");
            final MatViewSymbolTranslationCache projCache = getCache("mv_proj");
            idCache.resetStats();
            projCache.resetStats();

            // Refresh 3 hits caches with 0 misses.
            execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 'S2')");
            drainWalAndMatViewQueues();

            Assert.assertEquals(2, idCache.getHitCount());
            Assert.assertEquals(0, idCache.getMissCount());
            Assert.assertEquals(2, projCache.getHitCount());
            Assert.assertEquals(0, projCache.getMissCount());

            assertQuery("SELECT ts, sym FROM mv_only ORDER BY sym").expectSize().noLeakCheck().returns("""
                    ts\tsym
                    2024-01-01T00:00:00.000000Z\tS1
                    2024-01-01T00:00:00.000000Z\tS2
                    """);
            assertQuery("SELECT sym, ts FROM mv_proj ORDER BY sym").expectSize().noLeakCheck().returns("""
                    sym\tts
                    S1\t2024-01-01T00:00:00.000000Z
                    S2\t2024-01-01T00:00:00.000000Z
                    """);

            // Also verify identity copier with ONLY (ts, sym) (no non-symbol columns, projection == null).
            execute("CREATE TABLE id_dst (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO id_dst VALUES ('2024-01-01T00:00:00.000000Z', 'S1'), ('2024-01-01T00:00:00.000000Z', 'S2')");
            drainWalQueue();
            engine.releaseInactive();

            final MatViewSymbolTranslationCache directCache = new MatViewSymbolTranslationCache();
            try (
                    WalWriter w = engine.getWalWriter(engine.verifyTableName("id_dst"));
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory f = compiler.compile("SELECT ts, sym FROM base", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                        compiler.getAsm(), f.getMetadata(), w.getMetadata(), true, configuration
                );
                Assert.assertNull(MatViewColumnMapping.getRecordProjection(copier));
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    copyAllWithTranslation(c, w, copier, directCache);
                }
                Assert.assertEquals(2, directCache.getCachedSymbolCount(1));
                w.rollback();
            } finally {
                directCache.close();
            }
        });
    }

    @Test
    public void testViewCapacityAutoGrowAndDropReaddResetsCache() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 2);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 1024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 2)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv (ts TIMESTAMP, sym SYMBOL CAPACITY 16, total LONG) AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'A', 10)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));

            // 1) Insert enough distinct symbols in hour 1 to trigger automatic view symbol capacity growth
            // once (16 -> 32, which rebuilds mv's symbol table under a new symbolTableNameTxn!).
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T01:00:00.000000Z', 1_000_000),
                        'auto_' || x,
                        1
                    FROM long_sequence(20)
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Refresh hour 0: WalWriter sees the new view symbolTableNameTxn and resets cache once.
            execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 'B', 20)");
            drainWalAndMatViewQueues();
            Assert.assertEquals(1, cache.getResetCount());

            // Subsequent refresh stays warm (no spurious reset on next segment roll).
            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'A', 5)");
            drainWalAndMatViewQueues();
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            // 2) Drop and re-add sym on the view so it gets a new column slot and new symbolTableNameTxn.
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sym");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('2024-01-01T00:51:00.000000Z', 'A', 1)");
            drainWalAndMatViewQueues();
            // No translated symbol column while sym is dropped -> cache closed.
            Assert.assertEquals(0, cache.getCachedSymbolCount(1));

            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN sym SYMBOL");
            drainWalQueue();
            engine.releaseInactive();

            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm cache for new sym slot, then hit it.
            execute("INSERT INTO base VALUES ('2024-01-01T00:52:00.000000Z', 'B', 2)");
            drainWalAndMatViewQueues();
            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:53:00.000000Z', 'A', 3)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());
            assertQuery("SELECT ts, sym, total FROM mv WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY sym")
                    .noLeakCheck().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t20
                    2024-01-01T00:00:00.000000Z\tB\t24
                    """);
        });
    }

    @Test
    public void testViewUnrelatedColumnDdlKeepsCacheWarmAndDropColumnPrunes() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 2);

            execute("CREATE TABLE base (ts TIMESTAMP, sym1 SYMBOL, sym2 SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 'X', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 'Y', 2)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym1, sym2, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Warm both symbol column caches.
            execute("INSERT INTO base VALUES ('2024-01-01T00:30:00.000000Z', 'A', 'X', 10)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));
            Assert.assertEquals(2, cache.getCachedSymbolCount(2));

            // Adding an unrelated column to the view must NOT reset existing symbol caches.
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN extra INT");
            drainWalQueue();

            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 'B', 'Y', 20)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(4, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            // Dropping sym2 from the view must prune and free sym2's cache slot while keeping sym1 warm!
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sym2");
            drainWalQueue();

            cache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'A', 'X', 100)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(2, cache.getCachedSymbolCount(1));
            Assert.assertEquals(0, cache.getCachedSymbolCount(2));
            Assert.assertEquals(2, cache.getHitCount());
            Assert.assertEquals(0, cache.getMissCount());

            assertQuery("SELECT ts, sym1, total FROM mv ORDER BY sym1").expectSize().returns("""
                    ts\tsym1\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t111
                    2024-01-01T00:00:00.000000Z\tB\t22
                    """);
        });
    }

    @Test
    public void testWalWriterPutSymResolvedAndMatViewStateCloseRace() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 'E0', 1), ('2024-01-01T00:01:00.000000Z', 'E1', 2)");
            drainWalQueue();
            engine.releaseInactive();

            final TableToken token = engine.verifyTableName("t");
            try (WalWriter w = engine.getWalWriter(token)) {
                Assert.assertEquals(TableUtils.COLUMN_NAME_TXN_NONE, w.getSymbolTableNameTxn(-1));
                Assert.assertEquals(TableUtils.COLUMN_NAME_TXN_NONE, w.getSymbolTableNameTxn(999));
                Assert.assertEquals(2, w.getSymbolCountWatermark(1));

                // 1) Existing symbol with empty utf16Map -> returns < 2, does not populate utf16Map.
                TableWriter.Row row = w.newRow(100_000L);
                Assert.assertEquals(0, w.putSymResolved(1, "E0"));
                row.putInt(2, 10);
                row.append();

                // 2) Brand-new symbol with empty utf16Map -> assigns local key 2.
                row = w.newRow(200_000L);
                Assert.assertEquals(2, w.putSymResolved(1, "N0"));
                row.putInt(2, 20);
                row.append();

                // 3) Repeat of brand-new symbol with non-empty utf16Map -> hits utf16Map, returns 2.
                row = w.newRow(300_000L);
                Assert.assertEquals(2, w.putSymResolved(1, "N0"));
                row.putInt(2, 30);
                row.append();

                // 4) Existing symbol with non-empty utf16Map -> probes utf16Map (miss), finds 1 in reader.
                row = w.newRow(400_000L);
                Assert.assertEquals(1, w.putSymResolved(1, "E1"));
                row.putInt(2, 40);
                row.append();

                // 5) Second brand-new symbol with non-empty utf16Map -> assigns local key 3.
                row = w.newRow(500_000L);
                Assert.assertEquals(3, w.putSymResolved(1, "N1"));
                row.putInt(2, 50);
                row.append();

                // 6) Null via putSymResolved and putSymNull.
                row = w.newRow(600_000L);
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, w.putSymResolved(1, null));
                row.putInt(2, 60);
                row.append();

                row = w.newRow(700_000L);
                w.putSymNull(1);
                row.putInt(2, 70);
                row.append();

                // 7) Non-symbol column throws UnsupportedOperationException.
                row = w.newRow(800_000L);
                try {
                    w.putSymResolved(2, "bad");
                    Assert.fail("expected UnsupportedOperationException");
                } catch (UnsupportedOperationException expected) {
                    row.cancel();
                }

                w.commit();
            }
            drainWalQueue();

            assertQuery("SELECT sym, v FROM t ORDER BY v").expectSize().noLeakCheck().returns("""
                    sym\tv
                    E0\t1
                    E1\t2
                    E0\t10
                    N0\t20
                    N0\t30
                    E1\t40
                    N1\t50
                    \t60
                    \t70
                    """);

            // Also verify MatViewState.close() while latched defers freeing the translation cache to tryCloseIfClosed(),
            // and markAsDropped() + tryCloseIfDropped() frees it cleanly as well.
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, sym, count() AS cnt
                        FROM t
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            execute("INSERT INTO t VALUES ('2024-01-01T00:02:00.000000Z', 'E0', 99)");
            drainWalAndMatViewQueues();

            final MatViewState state = getViewState("mv");
            Assert.assertEquals(0, state.getSymbolTranslationCacheForTesting().getCachedSymbolCount(-1));
            Assert.assertTrue(state.getSymbolTranslationCacheForTesting().getCachedSymbolCount(1) > 0);
            Assert.assertTrue(state.tryLock());
            try {
                // Close while latch is held -> sets closed=true, cannot lock.
                state.close();
                Assert.assertTrue(state.getSymbolTranslationCacheForTesting().getCachedSymbolCount(1) > 0);
            } finally {
                state.unlock();
            }
            state.tryCloseIfClosed();
            Assert.assertEquals(0, state.getSymbolTranslationCacheForTesting().getCachedSymbolCount(1));

            // Test tryCloseIfDropped() path on a second view.
            execute("""
                    CREATE MATERIALIZED VIEW mv2 AS (
                        SELECT ts, sym, count() AS cnt
                        FROM t
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            execute("INSERT INTO t VALUES ('2024-01-01T00:03:00.000000Z', 'E1', 100)");
            drainWalAndMatViewQueues();
            final MatViewState state2 = getViewState("mv2");
            Assert.assertTrue(state2.getSymbolTranslationCacheForTesting().getCachedSymbolCount(1) > 0);
            state2.markAsDropped();
            state2.tryCloseIfDropped();
            Assert.assertEquals(0, state2.getSymbolTranslationCacheForTesting().getCachedSymbolCount(1));
        });
    }

    @Test
    public void testSymbolToStringNullLiteralBaseSwitchAndCursorFallbacks() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base1 (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE base2 (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base1 VALUES
                        ('2024-01-01T00:10:00.000000Z', 'B1_A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B1_B', 2)
                    """);
            execute("""
                    INSERT INTO base2 VALUES
                        ('2024-01-01T00:10:00.000000Z', 'B2_X', 10),
                        ('2024-01-01T00:20:00.000000Z', 'B2_Y', 20)
                    """);
            drainWalQueue();

            // 1) View mapping query SYMBOL -> view STRING, plus a NULL literal alongside a translated SYMBOL column.
            execute("""
                    CREATE MATERIALIZED VIEW mv_mixed (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        sym_as_str STRING,
                        null_col INT,
                        total LONG
                    ) AS (
                        SELECT ts, sym, sym AS sym_as_str, NULL AS null_col, sum(v) AS total
                        FROM base1
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // 2) Identity view with NULL literal alongside translated SYMBOL column.
            execute("""
                    CREATE MATERIALIZED VIEW mv_id_null (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        null_col INT,
                        total LONG
                    ) AS (
                        SELECT ts, sym, NULL AS null_col, sum(v) AS total
                        FROM base1
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            execute("INSERT INTO base1 VALUES ('2024-01-01T00:30:00.000000Z', 'B1_A', 5)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache mixedCache = getCache("mv_mixed");
            Assert.assertEquals(2, mixedCache.getCachedSymbolCount(1));
            Assert.assertEquals(0, mixedCache.getCachedSymbolCount(2)); // sym_as_str is STRING, not translated!

            // Switch mv_mixed's base table from base1 to base2 (same column name 'sym', different table dir!).
            execute("""
                    ALTER MATERIALIZED VIEW mv_mixed WITH BASE base2 AS (
                        SELECT ts, sym, sym AS sym_as_str, NULL AS null_col, sum(v) AS total
                        FROM base2
                        SAMPLE BY 1h
                    )
                    """);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv_mixed FULL");
            drainWalAndMatViewQueues();

            Assert.assertTrue("switching base table dir must reset cache", mixedCache.getResetCount() >= 1);
            assertQuery("SELECT ts, sym, sym_as_str, null_col, total FROM mv_mixed ORDER BY sym")
                    .expectSize().noLeakCheck().returns("""
                    ts\tsym\tsym_as_str\tnull_col\ttotal
                    2024-01-01T00:00:00.000000Z\tB2_X\tB2_X\tnull\t10
                    2024-01-01T00:00:00.000000Z\tB2_Y\tB2_Y\tnull\t20
                    """);
            assertQuery("SELECT ts, sym, null_col, total FROM mv_id_null ORDER BY sym")
                    .expectSize().noLeakCheck().returns("""
                    ts\tsym\tnull_col\ttotal
                    2024-01-01T00:00:00.000000Z\tB1_A\tnull\t6
                    2024-01-01T00:00:00.000000Z\tB1_B\tnull\t2
                    """);

            // 3) Direct cursor fallback tests: cursor throwing UnsupportedOperationException, returning null SymbolTable,
            // and returning a SymbolTable with supportsKeyValueAccess() == false.
            final MatViewSymbolTranslationCache directCache = new MatViewSymbolTranslationCache();
            try (
                    WalWriter w = engine.getWalWriter(engine.verifyTableName("base1"));
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory f = compiler.compile("SELECT ts, sym, v FROM base1", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                        compiler.getAsm(), f.getMetadata(), w.getMetadata(), true, configuration
                );
                for (int mode = 0; mode < 3; mode++) {
                    final int testMode = mode;
                    try (RecordCursor realCursor = f.getCursor(sqlExecutionContext)) {
                        final RecordCursor stubCursor = new RecordCursor() {
                            @Override
                            public void close() {
                            }

                            @Override
                            public Record getRecord() {
                                return realCursor.getRecord();
                            }

                            @Override
                            public Record getRecordB() {
                                return realCursor.getRecordB();
                            }

                            @Override
                            public SymbolTable getSymbolTable(int columnIndex) {
                                return switch (testMode) {
                                    case 0 -> throw new UnsupportedOperationException();
                                    case 1 -> null;
                                    default -> new SymbolTable() {
                                        @Override
                                        public CharSequence valueBOf(int key) {
                                            return realCursor.getSymbolTable(columnIndex).valueBOf(key);
                                        }

                                        @Override
                                        public CharSequence valueOf(int key) {
                                            return realCursor.getSymbolTable(columnIndex).valueOf(key);
                                        }
                                    };
                                };
                            }

                            @Override
                            public boolean hasNext() {
                                return realCursor.hasNext();
                            }

                            @Override
                            public long preComputedStateSize() {
                                return realCursor.preComputedStateSize();
                            }

                            @Override
                            public void recordAt(Record record, long atRowId) {
                                realCursor.recordAt(record, atRowId);
                            }

                            @Override
                            public long size() {
                                return realCursor.size();
                            }

                            @Override
                            public void toTop() {
                                realCursor.toTop();
                            }
                        };
                        copyAllWithTranslation(stubCursor, w, copier, directCache);
                    }
                }
                Assert.assertEquals(0, directCache.getHitCount());
                Assert.assertEquals(0, directCache.getMissCount());
                w.rollback();
            } finally {
                directCache.close();
            }
        });
    }

    private static void copyAllWithTranslation(
            RecordCursor cursor,
            WalWriter walWriter,
            RecordToRowCopier copier,
            MatViewSymbolTranslationCache cache
    ) {
        boolean prepared = false;
        try {
            while (cursor.hasNext()) {
                final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                if (!prepared) {
                    MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache);
                    prepared = true;
                }
                copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                row.append();
            }
        } finally {
            if (prepared) {
                MatViewColumnMapping.resetSymbolTranslation(copier);
            }
        }
    }

    private static MatViewSymbolTranslationCache getCache(String viewName) {
        return getViewState(viewName).getSymbolTranslationCacheForTesting();
    }

    private static MatViewState getViewState(String viewName) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName(viewName));
        Assert.assertNotNull(state);
        return state;
    }
}
