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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SymbolMapReaderImpl;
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
import io.questdb.griffin.SqlException;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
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

            // Switch the view SQL so it produces no static SYMBOL column at all.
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

            // Partial ALTER MATERIALIZED VIEW ... AS on a two-symbol view: unmapping sym2
            // (while sym2 stays in view metadata) must prune sym2's cache slot while keeping sym1 warm.
            execute("""
                    CREATE MATERIALIZED VIEW mv2 AS (
                        SELECT ts, sym1, sym2, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            execute("INSERT INTO base VALUES ('2024-01-01T00:55:00.000000Z', 'A1', 'B1', 5)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache2 = getCache("mv2");
            Assert.assertEquals(4, cache2.getCachedSymbolCount(1));
            Assert.assertEquals(4, cache2.getCachedSymbolCount(2));
            cache2.resetStats();

            execute("""
                    ALTER MATERIALIZED VIEW mv2 AS (
                        SELECT ts, sym1, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    )
                    """);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv2 FULL");
            drainWalAndMatViewQueues();

            Assert.assertEquals(4, cache2.getHitCount());
            Assert.assertEquals(0, cache2.getMissCount());
            Assert.assertEquals(4, cache2.getCachedSymbolCount(1));
            Assert.assertEquals(0, cache2.getCachedSymbolCount(2));
            assertQuery("SELECT ts, sym1, sym2, total FROM mv2 ORDER BY sym1").expectSize().noLeakCheck().returns("""
                    ts\tsym1\tsym2\ttotal
                    2024-01-01T00:00:00.000000Z\tA1\t\t16
                    2024-01-01T00:00:00.000000Z\tA2\t\t2
                    2024-01-01T00:00:00.000000Z\tA3\t\t3
                    2024-01-01T00:00:00.000000Z\tA4\t\t4
                    """);

            // Switching sym1 to first(sym1) keeps isSymbolTableStatic()==true but drops SymbolMapReaderImpl
            // backing; prepareSymbolTranslation must close and release column 1's off-heap cache immediately.
            execute("""
                    ALTER MATERIALIZED VIEW mv2 AS (
                        SELECT ts, first(sym1) AS sym1, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    )
                    """);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv2 FULL");
            drainWalAndMatViewQueues();

            Assert.assertEquals(0, cache2.getCachedSymbolCount(1));
            Assert.assertEquals(0, cache2.getAllocatedBytes());
            Assert.assertEquals(0, engine.getMatViewSymbolTranslationCacheBudget().getUsedBytes());
        });
    }

    @Test
    public void testBasePartitionDropDetachAndAttachKeepCacheWarm() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-02T00:10:00.000000Z', 'B', 2),
                        ('2024-01-03T00:10:00.000000Z', 'C', 3),
                        ('2024-01-04T00:10:00.000000Z', 'D', 4)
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

            // Warm cache: base keys 0..3 -> A..D.
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-04T01:10:00.000000Z', 'A', 10),
                        ('2024-01-04T01:20:00.000000Z', 'B', 20),
                        ('2024-01-04T01:30:00.000000Z', 'C', 30),
                        ('2024-01-04T01:40:00.000000Z', 'D', 40)
                    """);
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(4, cache.getCachedSymbolCount(1));

            // DROP, DETACH and ATTACH PARTITION each move the base truncate version, yet keep every base
            // symbol key: the refresh after each must translate all 4 symbols from the warm cache.
            final TableToken baseToken = engine.verifyTableName("base");
            final long truncateVersionBefore = getBaseTruncateVersion(baseToken);
            cache.resetStats();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
            drainWalAndMatViewQueues();
            Assert.assertEquals(truncateVersionBefore + 1, getBaseTruncateVersion(baseToken));
            // Close the pooled base reader, as the pool does once it idles: the next refresh opens a new one,
            // while the refreshes after DETACH and ATTACH reload the pooled reader.
            engine.releaseInactive();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-04T02:10:00.000000Z', 'A', 100),
                        ('2024-01-04T02:20:00.000000Z', 'B', 200),
                        ('2024-01-04T02:30:00.000000Z', 'C', 300),
                        ('2024-01-04T02:40:00.000000Z', 'D', 400)
                    """);
            drainWalAndMatViewQueues();
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(4, cache.getHitCount());

            cache.resetStats();
            execute("ALTER TABLE base DETACH PARTITION LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            Assert.assertEquals(truncateVersionBefore + 2, getBaseTruncateVersion(baseToken));
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-04T03:10:00.000000Z', 'A', 1_000),
                        ('2024-01-04T03:20:00.000000Z', 'B', 2_000),
                        ('2024-01-04T03:30:00.000000Z', 'C', 3_000),
                        ('2024-01-04T03:40:00.000000Z', 'D', 4_000)
                    """);
            drainWalAndMatViewQueues();
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(4, cache.getHitCount());

            try (Path detached = new Path(); Path attachable = new Path()) {
                detached.of(configuration.getDbRoot()).concat(baseToken).concat("2024-01-02").put(TableUtils.DETACHED_DIR_MARKER).$();
                attachable.of(configuration.getDbRoot()).concat(baseToken).concat("2024-01-02").put(configuration.getAttachPartitionSuffix()).$();
                Assert.assertEquals(0, Files.rename(detached.$(), attachable.$()));
            }
            cache.resetStats();
            execute("ALTER TABLE base ATTACH PARTITION LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            Assert.assertEquals(truncateVersionBefore + 3, getBaseTruncateVersion(baseToken));
            // The refresh of the attached range translates its single row, B, from the cache.
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(1, cache.getHitCount());
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-04T04:10:00.000000Z', 'A', 10_000),
                        ('2024-01-04T04:20:00.000000Z', 'B', 20_000),
                        ('2024-01-04T04:30:00.000000Z', 'C', 30_000),
                        ('2024-01-04T04:40:00.000000Z', 'D', 40_000)
                    """);
            drainWalAndMatViewQueues();
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(5, cache.getHitCount());

            // Neither DROP nor DETACH PARTITION removes the view's rows.
            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t1
                    2024-01-02T00:00:00.000000Z\tB\t2
                    2024-01-03T00:00:00.000000Z\tC\t3
                    2024-01-04T00:00:00.000000Z\tD\t4
                    2024-01-04T01:00:00.000000Z\tA\t10
                    2024-01-04T01:00:00.000000Z\tB\t20
                    2024-01-04T01:00:00.000000Z\tC\t30
                    2024-01-04T01:00:00.000000Z\tD\t40
                    2024-01-04T02:00:00.000000Z\tA\t100
                    2024-01-04T02:00:00.000000Z\tB\t200
                    2024-01-04T02:00:00.000000Z\tC\t300
                    2024-01-04T02:00:00.000000Z\tD\t400
                    2024-01-04T03:00:00.000000Z\tA\t1000
                    2024-01-04T03:00:00.000000Z\tB\t2000
                    2024-01-04T03:00:00.000000Z\tC\t3000
                    2024-01-04T03:00:00.000000Z\tD\t4000
                    2024-01-04T04:00:00.000000Z\tA\t10000
                    2024-01-04T04:00:00.000000Z\tB\t20000
                    2024-01-04T04:00:00.000000Z\tC\t30000
                    2024-01-04T04:00:00.000000Z\tD\t40000
                    """);
        });
    }

    @Test
    public void testBaseSymbolReaderDataVersionMovesOnTruncateOnly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-02T00:10:00.000000Z', 'B', 2),
                        ('2024-01-03T00:10:00.000000Z', 'C', 3)
                    """);
            drainWalQueue();

            // DROP PARTITION moves the truncate version and keeps the data version, TRUNCATE moves both. A reader
            // that reloads across each and a reader that opens after it both give the symbol map the data version.
            final long dataVersion;
            final long truncateVersion;
            try (TableReader reader = getReader("base")) {
                dataVersion = reader.getDataVersion();
                truncateVersion = reader.getTxFile().getTruncateVersion();
                // A new table starts at data version 0 and truncate version 0.
                Assert.assertEquals(0, dataVersion);
                Assert.assertEquals(0, truncateVersion);
                assertBaseSymbolReaderDataVersion(reader, dataVersion);

                execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
                drainWalQueue();
                reader.reload();
                Assert.assertEquals(truncateVersion + 1, reader.getTxFile().getTruncateVersion());
                assertBaseSymbolReaderDataVersion(reader, dataVersion);
            }
            engine.releaseInactive();
            try (TableReader reader = getReader("base")) {
                Assert.assertEquals(truncateVersion + 1, reader.getTxFile().getTruncateVersion());
                assertBaseSymbolReaderDataVersion(reader, dataVersion);

                execute("TRUNCATE TABLE base");
                drainWalQueue();
                reader.reload();
                Assert.assertEquals(truncateVersion + 2, reader.getTxFile().getTruncateVersion());
                assertBaseSymbolReaderDataVersion(reader, dataVersion + 1);
            }
            engine.releaseInactive();
            try (TableReader reader = getReader("base")) {
                Assert.assertEquals(truncateVersion + 2, reader.getTxFile().getTruncateVersion());
                assertBaseSymbolReaderDataVersion(reader, dataVersion + 1);
                final SymbolMapReaderImpl tableSymbolReader = (SymbolMapReaderImpl) reader.getSymbolMapReader(1);
                Assert.assertEquals(reader.getMetadata().getTableId(), tableSymbolReader.getTableId());

                // A symbol map that no table reader opened has neither a table id nor a data version.
                try (
                        SymbolMapReaderImpl standaloneReader = new SymbolMapReaderImpl(
                                configuration,
                                tableSymbolReader.getTableDir(),
                                "sym",
                                tableSymbolReader.getColumnNameTxn(),
                                tableSymbolReader.getSymbolCount(),
                                null,
                                0
                        )
                ) {
                    Assert.assertEquals(-1, standaloneReader.getDataVersion());
                    Assert.assertEquals(-1, standaloneReader.getTableId());
                    Assert.assertEquals("C", standaloneReader.valueOf(2).toString());
                }
            }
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
    public void testBaseTruncateResetsCache() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 2),
                        ('2024-01-01T00:30:00.000000Z', 'C', 3),
                        ('2024-01-01T00:40:00.000000Z', 'D', 4)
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

            // Warm cache: base keys 0..3 -> A..D.
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T01:10:00.000000Z', 'A', 10),
                        ('2024-01-01T01:20:00.000000Z', 'B', 20),
                        ('2024-01-01T01:30:00.000000Z', 'C', 30),
                        ('2024-01-01T01:40:00.000000Z', 'D', 40)
                    """);
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            // TRUNCATE moves the base data version, which resets the cache once: the refresh after it translates all
            // 4 symbols through their text, and the one after that hits the cache again. A WAL TRUNCATE keeps the
            // base symbol maps, KEEP SYMBOL MAPS or not, so here the reset only costs time;
            // testJoinedNonWalLookupTableTruncateResetsCache covers a TRUNCATE that gives the keys other values.
            cache.resetStats();
            execute("TRUNCATE TABLE base");
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T02:10:00.000000Z', 'A', 100),
                        ('2024-01-01T02:20:00.000000Z', 'B', 200),
                        ('2024-01-01T02:30:00.000000Z', 'C', 300),
                        ('2024-01-01T02:40:00.000000Z', 'D', 400)
                    """);
            drainWalAndMatViewQueues();
            Assert.assertEquals(1, cache.getResetCount());
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(0, cache.getHitCount());

            cache.resetStats();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T03:10:00.000000Z', 'A', 1_000),
                        ('2024-01-01T03:20:00.000000Z', 'B', 2_000),
                        ('2024-01-01T03:30:00.000000Z', 'C', 3_000),
                        ('2024-01-01T03:40:00.000000Z', 'D', 4_000)
                    """);
            drainWalAndMatViewQueues();
            Assert.assertEquals(0, cache.getResetCount());
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(4, cache.getHitCount());

            // TRUNCATE removes no view rows.
            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t1
                    2024-01-01T00:00:00.000000Z\tB\t2
                    2024-01-01T00:00:00.000000Z\tC\t3
                    2024-01-01T00:00:00.000000Z\tD\t4
                    2024-01-01T01:00:00.000000Z\tA\t10
                    2024-01-01T01:00:00.000000Z\tB\t20
                    2024-01-01T01:00:00.000000Z\tC\t30
                    2024-01-01T01:00:00.000000Z\tD\t40
                    2024-01-01T02:00:00.000000Z\tA\t100
                    2024-01-01T02:00:00.000000Z\tB\t200
                    2024-01-01T02:00:00.000000Z\tC\t300
                    2024-01-01T02:00:00.000000Z\tD\t400
                    2024-01-01T03:00:00.000000Z\tA\t1000
                    2024-01-01T03:00:00.000000Z\tB\t2000
                    2024-01-01T03:00:00.000000Z\tC\t3000
                    2024-01-01T03:00:00.000000Z\tD\t4000
                    """);
        });
    }

    @Test
    public void testBaseTtlEvictionKeepsCacheWarm() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY TTL 2 DAYS WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-05T00:10:00.000000Z', 'A', 1),
                        ('2024-01-05T00:20:00.000000Z', 'B', 2),
                        ('2024-01-05T00:30:00.000000Z', 'C', 3),
                        ('2024-01-05T00:40:00.000000Z', 'D', 4)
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

            // Warm cache: base keys 0..3 -> A..D.
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-05T01:10:00.000000Z', 'A', 10),
                        ('2024-01-05T01:20:00.000000Z', 'B', 20),
                        ('2024-01-05T01:30:00.000000Z', 'C', 30),
                        ('2024-01-05T01:40:00.000000Z', 'D', 40)
                    """);
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(4, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            // Each batch carries a late row older than the TTL: its commit creates the row's partition and TTL
            // evicts it at once, which moves the base truncate version. The base symbol keys stay, so every
            // refresh translates every row from the warm cache.
            final TableToken baseToken = engine.verifyTableName("base");
            final long truncateVersionBefore = getBaseTruncateVersion(baseToken);
            for (int i = 0; i < 3; i++) {
                final int hour = 2 + i;
                cache.resetStats();
                execute("""
                        INSERT INTO base VALUES
                            ('2024-01-01T0%d:10:00.000000Z', 'A', 1_000_000),
                            ('2024-01-05T0%d:10:00.000000Z', 'A', 100),
                            ('2024-01-05T0%d:20:00.000000Z', 'B', 200),
                            ('2024-01-05T0%d:30:00.000000Z', 'C', 300),
                            ('2024-01-05T0%d:40:00.000000Z', 'D', 400)
                        """.formatted(i, hour, hour, hour, hour));
                drainWalQueue();
                if (i == 1) {
                    // Close the pooled base reader, as the pool does once it idles: the refresh after this
                    // eviction opens a new one, while the others reload the pooled reader.
                    engine.releaseInactive();
                }
                drainWalAndMatViewQueues();
                Assert.assertEquals(truncateVersionBefore + i + 1, getBaseTruncateVersion(baseToken));
                // The late row stretches the transaction back to 2024-01-01, and the refresh clips that range to
                // the remaining partition: it recomputes buckets 00:00 to the new hour of 2024-01-05, each with
                // the same 4 symbols.
                Assert.assertEquals(0, cache.getResetCount());
                Assert.assertEquals(0, cache.getMissCount());
                Assert.assertEquals(4L * (hour + 1), cache.getHitCount());
            }

            assertQuery("SELECT count() FROM base WHERE ts < '2024-01-05'").expectSize().noRandomAccess().returns("""
                    count
                    0
                    """);
            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-05T00:00:00.000000Z\tA\t1
                    2024-01-05T00:00:00.000000Z\tB\t2
                    2024-01-05T00:00:00.000000Z\tC\t3
                    2024-01-05T00:00:00.000000Z\tD\t4
                    2024-01-05T01:00:00.000000Z\tA\t10
                    2024-01-05T01:00:00.000000Z\tB\t20
                    2024-01-05T01:00:00.000000Z\tC\t30
                    2024-01-05T01:00:00.000000Z\tD\t40
                    2024-01-05T02:00:00.000000Z\tA\t100
                    2024-01-05T02:00:00.000000Z\tB\t200
                    2024-01-05T02:00:00.000000Z\tC\t300
                    2024-01-05T02:00:00.000000Z\tD\t400
                    2024-01-05T03:00:00.000000Z\tA\t100
                    2024-01-05T03:00:00.000000Z\tB\t200
                    2024-01-05T03:00:00.000000Z\tC\t300
                    2024-01-05T03:00:00.000000Z\tD\t400
                    2024-01-05T04:00:00.000000Z\tA\t100
                    2024-01-05T04:00:00.000000Z\tB\t200
                    2024-01-05T04:00:00.000000Z\tC\t300
                    2024-01-05T04:00:00.000000Z\tD\t400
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
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 100_000),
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

            final TableToken viewToken = engine.verifyTableName("mv");
            final NativeMemoryBudget budget = new NativeMemoryBudget(1_048_576);
            final MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(budget, 1_048_576);
            try (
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
                // 1) Force OOM during the initial table allocation (2 KB) on the first miss.
                // Budget reservation must roll back cleanly to 0 and subsequent rows must fall back.
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                    MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache);
                    final long savedLimit = Unsafe.getRssMemLimit();
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                    try {
                        copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                        row.cancel();
                        Assert.assertTrue(cursor.hasNext());
                        final TableWriter.Row row2 = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                        copier.copy(sqlExecutionContext, cursor.getRecord(), row2);
                        row2.cancel();
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                        MatViewColumnMapping.resetSymbolTranslation(copier);
                    }
                }
                Assert.assertEquals(0, cache.getCachedSymbolCount(1));
                Assert.assertEquals(0, cache.getAllocatedBytes());
                Assert.assertEquals(0, budget.getUsedBytes());

                // 2) Allocate initial 2 KB table (8 buckets = 256 slots), then force OOM before tryGrow() doubles to 4 KB.
                // Growth must roll back delta from budget, switch to in-place eviction at 2 KB,
                // and continue serving cache hits while RSS limit stays pinned.
                cache.close();
                try (
                        RecordCursorFactory seqFactory = compiler.compile("SELECT ts, sym, v AS total FROM base ORDER BY v", sqlExecutionContext).getRecordCursorFactory();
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
                    boolean isPrepared = false;
                    int rows = 0;
                    final long savedLimit = Unsafe.getRssMemLimit();
                    try {
                        do {
                            final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                            if (!isPrepared) {
                                MatViewColumnMapping.prepareSymbolTranslation(seqCopier, cursor, walWriter, cache);
                                isPrepared = true;
                            }
                            if (rows == 1) {
                                // Initial 2 KB table is now allocated; block the 4 KB realloc in tryGrow().
                                Assert.assertEquals(2_048, cache.getAllocatedBytes(1));
                                Assert.assertEquals(2_048, budget.getUsedBytes());
                                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                            }
                            seqCopier.copy(sqlExecutionContext, cursor.getRecord(), row);
                            row.cancel();
                            rows++;
                        } while (cursor.hasNext());

                        // Table stayed capped at 2 KB and evicted older entries in place.
                        Assert.assertEquals(600, rows);
                        Assert.assertEquals(2_048, cache.getAllocatedBytes(1));
                        Assert.assertEquals(2_048, budget.getUsedBytes());
                        Assert.assertTrue("expected evictions after OOM blocked growth", cache.getEvictionCount() > 0);
                        Assert.assertTrue(cache.getCachedSymbolCount(1) <= 256);

                        // Re-read the last row (v=600, MRU in its set) while RSS limit is still pinned: must hit cache!
                        cache.resetStats();
                        final TableWriter.Row hitRow = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                        seqCopier.copy(sqlExecutionContext, cursor.getRecord(), hitRow);
                        hitRow.cancel();
                        Assert.assertEquals(1, cache.getHitCount());
                        Assert.assertEquals(0, cache.getMissCount());
                    } finally {
                        Unsafe.setRssMemLimit(savedLimit);
                        MatViewColumnMapping.resetSymbolTranslation(seqCopier);
                    }
                }
                walWriter.rollback();
            } finally {
                cache.close();
            }
            Assert.assertEquals(0, budget.getUsedBytes());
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
            // Invalidating the view releases its off-heap symbol translation cache immediately.
            Assert.assertEquals(0, cache.getCachedSymbolCount(1));

            // Also verify base-table invalidation (setInvalidState via DROP TABLE base) closes the cache.
            execute("""
                    CREATE MATERIALIZED VIEW mv_inv AS (
                        SELECT ts, sym, count() AS cnt
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 'A', '40')");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache invCache = getCache("mv_inv");
            Assert.assertEquals(2, invCache.getCachedSymbolCount(1));

            execute("DROP TABLE base");
            drainWalAndMatViewQueues();
            Assert.assertTrue(getViewState("mv_inv").isInvalid());
            Assert.assertEquals(0, invCache.getCachedSymbolCount(1));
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
            // None of mv_computed's columns expose a SymbolMapReaderImpl backing reader, so cache stays empty.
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
            assertQuery("SELECT ts, sym, total FROM fill_dst ORDER BY ts, sym, total").timestamp("ts").expectSize().noLeakCheck().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\taa\t0
                    2024-01-01T00:00:00.000000Z\taa\t1
                    2024-01-01T00:00:00.000000Z\taa\t3
                    2024-01-01T00:00:00.000000Z\tbb\t0
                    2024-01-01T00:00:00.000000Z\tbb\t2
                    2024-01-01T01:00:00.000000Z\taa\tnull
                    2024-01-01T01:00:00.000000Z\tbb\tnull
                    2024-01-01T01:00:00.000000Z\tmissing_const\t0
                    2024-01-01T02:00:00.000000Z\taa\t13
                    2024-01-01T02:00:00.000000Z\taa\t37
                    2024-01-01T02:00:00.000000Z\tbb\t24
                    """);
        });
    }

    @Test
    public void testDenseAndSparseSymbolDistributions() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 100);

            execute("CREATE TABLE base (ts TIMESTAMP, id LONG, sym SYMBOL CAPACITY 16_384, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // 8,500 distinct symbols force multiple 2x growths of the 32-way table (2 KB -> 256 KB).
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 100_000),
                        x,
                        'S_' || x,
                        x
                    FROM long_sequence(8_500)
                    """);
            drainWalQueue();

            // Dense view: sees all 8,500 symbols.
            execute("""
                    CREATE MATERIALIZED VIEW mv_dense AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            // Sparse view: only sees 11 high-index symbols (keys >= 8,400, step 10 -> non-identity baseKey != viewKey).
            execute("""
                    CREATE MATERIALIZED VIEW mv_sparse AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        WHERE id >= 8_400 AND id % 10 = 0
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Refresh 2 populates both caches (growing denseCache across multiple doublings).
            execute("INSERT INTO base VALUES ('2024-01-01T00:59:00.000000Z', 8_450, 'S_8450', 1)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache denseCache = getCache("mv_dense");
            final MatViewSymbolTranslationCache sparseCache = getCache("mv_sparse");
            Assert.assertEquals(262_144, denseCache.getAllocatedBytes(1));
            Assert.assertEquals(8_500L, denseCache.getCachedSymbolCount(1) + denseCache.getEvictionCount());
            Assert.assertTrue(denseCache.getCachedSymbolCount(1) >= 8_300);
            Assert.assertEquals(11, sparseCache.getCachedSymbolCount(1));

            // Refresh 3 finds every key in the caches.
            denseCache.resetStats();
            sparseCache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:59:01.000000Z', 8_450, 'S_8450', 2)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(8_500, denseCache.getHitCount());
            Assert.assertEquals(0, denseCache.getMissCount());
            Assert.assertEquals(11, sparseCache.getHitCount());
            Assert.assertEquals(0, sparseCache.getMissCount());

            // So does refresh 4.
            denseCache.resetStats();
            sparseCache.resetStats();
            execute("INSERT INTO base VALUES ('2024-01-01T00:59:02.000000Z', 8_450, 'S_8450', 3)");
            drainWalAndMatViewQueues();

            Assert.assertEquals(8_500, denseCache.getHitCount());
            Assert.assertEquals(0, denseCache.getMissCount());
            Assert.assertEquals(11, sparseCache.getHitCount());
            Assert.assertEquals(0, sparseCache.getMissCount());

            // Verify every single one of the 8,500 dense rows has the exact expected symbol value matching its total.
            assertQuery("""
                    SELECT count(), sum(total)
                    FROM mv_dense
                    WHERE sym = 'S_' || total OR (sym = 'S_8450' AND total = 8456)
                    """).expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum
                    8500\t36129256
                    """);
            // Verify every sparse row's exact symbol string and total (where baseKey ~ 8400+ != viewKey 0..10).
            assertQuery("SELECT ts, sym, total FROM mv_sparse ORDER BY sym").expectSize().noLeakCheck().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tS_8400\t8400
                    2024-01-01T00:00:00.000000Z\tS_8410\t8410
                    2024-01-01T00:00:00.000000Z\tS_8420\t8420
                    2024-01-01T00:00:00.000000Z\tS_8430\t8430
                    2024-01-01T00:00:00.000000Z\tS_8440\t8440
                    2024-01-01T00:00:00.000000Z\tS_8450\t8456
                    2024-01-01T00:00:00.000000Z\tS_8460\t8460
                    2024-01-01T00:00:00.000000Z\tS_8470\t8470
                    2024-01-01T00:00:00.000000Z\tS_8480\t8480
                    2024-01-01T00:00:00.000000Z\tS_8490\t8490
                    2024-01-01T00:00:00.000000Z\tS_8500\t8500
                    """);
        });
    }

    @Test
    public void testGlobalBudgetSharedAcrossViewsAndRecoveryOnDrop() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 100);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 4_096);

            final NativeMemoryBudget globalBudget = engine.getMatViewSymbolTranslationCacheBudget();
            final long savedBudgetLimit = globalBudget.getLimit();
            globalBudget.setLimit(4_096);
            try {
                execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO base
                        SELECT
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 100_000),
                            'G_' || x,
                            x
                        FROM long_sequence(400)
                        """);
                drainWalQueue();

                execute("""
                        CREATE MATERIALIZED VIEW mv1 AS (
                            SELECT ts, sym, sum(v) AS total
                            FROM base
                            SAMPLE BY 1h
                        ) PARTITION BY DAY
                        """);
                drainWalAndMatViewQueues();
                engine.releaseInactive();

                // Warm mv1 first so it deterministically consumes the full 4,096-byte global budget.
                execute("INSERT INTO base VALUES ('2024-01-01T00:59:00.000000Z', 'G_1', 1)");
                drainWalAndMatViewQueues();

                final MatViewSymbolTranslationCache cache1 = getCache("mv1");
                Assert.assertEquals(0, cache1.getAllocatedBytes(-1));
                Assert.assertEquals(4_096, cache1.getAllocatedBytes());
                Assert.assertEquals(4_096, globalBudget.getUsedBytes());

                // Now create and warm mv2 while global budget is 100% exhausted:
                // mv2 must allocate 0 bytes and still write exact rows from the symbol text.
                execute("""
                        CREATE MATERIALIZED VIEW mv2 AS (
                            SELECT ts, sym, count() AS cnt
                            FROM base
                            SAMPLE BY 1h
                        ) PARTITION BY DAY
                        """);
                drainWalAndMatViewQueues();
                engine.releaseInactive();
                execute("INSERT INTO base VALUES ('2024-01-01T00:59:00.500000Z', 'G_1', 1)");
                drainWalAndMatViewQueues();

                final MatViewSymbolTranslationCache cache2 = getCache("mv2");
                Assert.assertEquals(0, cache2.getAllocatedBytes());
                Assert.assertEquals(4_096, globalBudget.getUsedBytes());
                // Verify actual sym values (not just counts) persisted when starved.
                assertSqlCursors(
                        "SELECT * FROM (SELECT ('G_' || x)::VARCHAR AS sym, CASE WHEN x = 1 THEN 3L ELSE 1L END AS cnt FROM long_sequence(400)) ORDER BY sym",
                        "SELECT * FROM (SELECT sym::VARCHAR AS sym, cnt FROM mv2) ORDER BY sym"
                );

                // Exercise tryGrow() hitting global budget exhaustion and later recovering:
                // 4,096-byte budget with 2,048 bytes held by another view so tightCache stalls at 2,048 bytes,
                // fills its buckets, then doubles to 4,096 bytes once the external reservation is released.
                final NativeMemoryBudget tightBudget = new NativeMemoryBudget(4_096);
                Assert.assertTrue(tightBudget.tryReserve(2_048));
                boolean isTightReserved = true;
                final MatViewSymbolTranslationCache tightCache = new MatViewSymbolTranslationCache(tightBudget, 8_192);
                try (
                        WalWriter w = engine.getWalWriter(engine.verifyTableName("mv1"));
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base ORDER BY v", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, tightCache);
                    Assert.assertEquals(2_048, tightCache.getAllocatedBytes(1));
                    Assert.assertEquals(4_096, tightBudget.getUsedBytes());
                    Assert.assertTrue("expected evictions when tryGrow hits global budget", tightCache.getEvictionCount() > 0);

                    // Release the external 2,048 bytes and keep feeding misses, so that tryGrow() doubles the table.
                    // testGrowthRetriesOnceBudgetIsFreed() covers when it retries.
                    tightBudget.release(2_048);
                    isTightReserved = false;
                    for (int pass = 0; pass < 40 && tightCache.getAllocatedBytes(1) == 2_048; pass++) {
                        c.toTop();
                        copyAllWithTranslation(c, w, copier, tightCache);
                    }
                    Assert.assertEquals(4_096, tightCache.getAllocatedBytes(1));
                    Assert.assertEquals(4_096, tightBudget.getUsedBytes());
                    Assert.assertTrue("cache must store > 256 entries after recovering to 4,096 bytes", tightCache.getCachedSymbolCount(1) > 256);
                    w.rollback();
                } finally {
                    tightCache.close();
                    if (isTightReserved) {
                        tightBudget.release(2_048);
                    }
                }
                Assert.assertEquals(0, tightBudget.getUsedBytes());

                // Verify effectiveMaxBuckets clamps columnMaxBytes (64 MiB) down to globalBudget limit (1,024 B)
                // so initial allocation succeeds at 1,024 B instead of failing on 2,048 B.
                final NativeMemoryBudget smallGlobalBudget = new NativeMemoryBudget(1_024);
                final MatViewSymbolTranslationCache clampedCache = new MatViewSymbolTranslationCache(smallGlobalBudget, 64L * Numbers.SIZE_1MB);
                try (
                        WalWriter w = engine.getWalWriter(engine.verifyTableName("mv1"));
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE v <= 20 ORDER BY v", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, clampedCache);
                    Assert.assertEquals(1_024, clampedCache.getAllocatedBytes(1));
                    Assert.assertEquals(1_024, smallGlobalBudget.getUsedBytes());
                    w.rollback();
                } finally {
                    clampedCache.close();
                }
                Assert.assertEquals(0, smallGlobalBudget.getUsedBytes());

                // Verify growthRetryCountdown backoff and post-starvation recovery after 4,096 blocked attempts:
                // start starved on an exhausted 2,048-byte budget, release budget mid-way, and confirm recovery.
                final NativeMemoryBudget recoveryBudget = new NativeMemoryBudget(2_048);
                Assert.assertTrue(recoveryBudget.tryReserve(2_048));
                boolean isReserved = true;
                final MatViewSymbolTranslationCache recoveryCache = new MatViewSymbolTranslationCache(recoveryBudget, 2_048);
                try (
                        WalWriter w = engine.getWalWriter(engine.verifyTableName("mv1"));
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE v <= 20 ORDER BY v", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    Assert.assertTrue(c.hasNext());
                    final TableWriter.Row row0 = w.newRow(c.getRecord().getTimestamp(0));
                    MatViewColumnMapping.prepareSymbolTranslation(copier, c, w, recoveryCache);
                    try {
                        // Trigger 1st failure (sets countdown = 4,096) + 4,096 skipped attempts + 2nd failure
                        // (re-entering onGrowthStopped with hasLoggedGrowthStopped == true).
                        for (int attempt = 0; attempt < 4_098; attempt++) {
                            final TableWriter.Row r = attempt == 0 ? row0 : w.newRow(c.getRecord().getTimestamp(0));
                            copier.copy(sqlExecutionContext, c.getRecord(), r);
                            r.cancel();
                        }
                        Assert.assertEquals(0, recoveryCache.getAllocatedBytes(1));

                        // Release the external reservation; next 4,096 attempts remain in backoff, then attempt 4,097 recovers!
                        recoveryBudget.release(2_048);
                        isReserved = false;
                        for (int attempt = 0; attempt < 4_096; attempt++) {
                            final TableWriter.Row r = w.newRow(c.getRecord().getTimestamp(0));
                            copier.copy(sqlExecutionContext, c.getRecord(), r);
                            r.cancel();
                        }
                        Assert.assertEquals(0, recoveryCache.getAllocatedBytes(1));

                        final TableWriter.Row recoverRow = w.newRow(c.getRecord().getTimestamp(0));
                        copier.copy(sqlExecutionContext, c.getRecord(), recoverRow);
                        recoverRow.cancel();
                        Assert.assertEquals(2_048, recoveryCache.getAllocatedBytes(1));
                        Assert.assertEquals(2_048, recoveryBudget.getUsedBytes());
                    } finally {
                        MatViewColumnMapping.resetSymbolTranslation(copier);
                    }
                    w.rollback();
                } finally {
                    recoveryCache.close();
                    if (isReserved) {
                        recoveryBudget.release(2_048);
                    }
                }
                Assert.assertEquals(0, recoveryBudget.getUsedBytes());

                // Drop mv1: its 4,096-byte share must be released back to the global budget immediately.
                execute("DROP MATERIALIZED VIEW mv1");
                drainWalAndMatViewQueues();
                Assert.assertEquals(0, globalBudget.getUsedBytes());

                // mv2 (previously starved) recovers on its next refresh and claims the freed 4,096 bytes.
                execute("INSERT INTO base VALUES ('2024-01-01T00:59:00.700000Z', 'G_1', 0)");
                drainWalAndMatViewQueues();
                Assert.assertEquals(4_096, cache2.getAllocatedBytes());

                // Create mv3, which finds the budget used up.
                execute("""
                        CREATE MATERIALIZED VIEW mv3 AS (
                            SELECT ts, sym, sum(v) AS total
                            FROM base
                            SAMPLE BY 1h
                        ) PARTITION BY DAY
                        """);
                drainWalAndMatViewQueues();
                engine.releaseInactive();
                execute("INSERT INTO base VALUES ('2024-01-01T00:59:01.000000Z', 'G_2', 2)");
                drainWalAndMatViewQueues();

                final MatViewSymbolTranslationCache cache3 = getCache("mv3");
                Assert.assertEquals(4_096, cache2.getAllocatedBytes());
                Assert.assertEquals(0, cache3.getAllocatedBytes());
                Assert.assertEquals(4_096, globalBudget.getUsedBytes());

                // Disabling via globalBudget limit=0 closes existing caches on next refresh.
                globalBudget.setLimit(0);
                cache2.resetStats();
                cache3.resetStats();
                execute("INSERT INTO base VALUES ('2024-01-01T00:59:02.000000Z', 'G_3', 3)");
                drainWalAndMatViewQueues();

                Assert.assertEquals(0, cache2.getAllocatedBytes());
                Assert.assertEquals(0, cache3.getAllocatedBytes());
                Assert.assertEquals(0, globalBudget.getUsedBytes());
                Assert.assertEquals(0, cache2.getHitCount());
                Assert.assertEquals(0, cache3.getHitCount());

                assertQuery("""
                        SELECT count(), sum(total)
                        FROM mv3
                        WHERE sym = 'G_' || total
                           OR (sym = 'G_1' AND total = 3)
                           OR (sym = 'G_2' AND total = 4)
                           OR (sym = 'G_3' AND total = 6)
                        """).expectSize().noRandomAccess().noLeakCheck().returns("""
                        count\tsum
                        400\t80207
                        """);
            } finally {
                globalBudget.setLimit(savedBudgetLimit);
            }
        });
    }

    @Test
    public void testJoinedNonWalLookupTableDropRecreateAndRenameResetsCache() throws Exception {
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
            Assert.assertEquals(0, cache.getResetCount());

            // 1) Drop and recreate non-WAL dim with identical dir name, columnNameTxn=-1, truncateVersion=0,
            // and >= 2 symbols mapping keys 0, 1 to GAMMA, DELTA! Only tableId distinguishes them.
            execute("DROP TABLE dim");
            execute("CREATE TABLE dim (id INT, label SYMBOL)");
            execute("INSERT INTO dim VALUES (1, 'GAMMA'), (2, 'DELTA'), (3, 'UNUSED')");

            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T01:10:00.000000Z', 1, 100),
                        ('2024-01-01T01:20:00.000000Z', 2, 200)
                    """);
            drainWalAndMatViewQueues();

            Assert.assertEquals("drop+recreate of joined non-WAL table must reset cache", 1, cache.getResetCount());

            // 2) Swap non-WAL dim via DROP + RENAME TABLE dim_new TO dim.
            execute("CREATE TABLE dim_new (id INT, label SYMBOL)");
            execute("INSERT INTO dim_new VALUES (1, 'EPSILON'), (2, 'ZETA'), (3, 'EXTRA')");
            execute("DROP TABLE dim");
            execute("RENAME TABLE dim_new TO dim");

            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T02:10:00.000000Z', 1, 1000),
                        ('2024-01-01T02:20:00.000000Z', 2, 2000)
                    """);
            drainWalAndMatViewQueues();

            Assert.assertEquals("rename-swap of joined non-WAL table must reset cache", 2, cache.getResetCount());
            assertQuery("SELECT ts, label, total FROM mv ORDER BY ts, label").timestamp("ts").expectSize().returns("""
                    ts\tlabel\ttotal
                    2024-01-01T00:00:00.000000Z\tALPHA\t15
                    2024-01-01T00:00:00.000000Z\tBETA\t20
                    2024-01-01T01:00:00.000000Z\tDELTA\t200
                    2024-01-01T01:00:00.000000Z\tGAMMA\t100
                    2024-01-01T02:00:00.000000Z\tEPSILON\t1000
                    2024-01-01T02:00:00.000000Z\tZETA\t2000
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
    public void testMultiBatchRefreshCommitAndRollbackRetry() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 5);
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // 4 symbols across 4 hourly buckets = 16 groups (> batchSize 5), forcing step reduction rollback-and-retry
            // plus multi-batch commits and WAL segment rolls within a single refresh.
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 2),
                        ('2024-01-01T00:30:00.000000Z', 'C', 3),
                        ('2024-01-01T00:40:00.000000Z', 'D', 4),
                        ('2024-01-01T01:10:00.000000Z', 'A', 10),
                        ('2024-01-01T01:20:00.000000Z', 'B', 20),
                        ('2024-01-01T01:30:00.000000Z', 'C', 30),
                        ('2024-01-01T01:40:00.000000Z', 'D', 40),
                        ('2024-01-01T02:10:00.000000Z', 'A', 100),
                        ('2024-01-01T02:20:00.000000Z', 'B', 200),
                        ('2024-01-01T02:30:00.000000Z', 'C', 300),
                        ('2024-01-01T02:40:00.000000Z', 'D', 400),
                        ('2024-01-01T03:10:00.000000Z', 'A', 1000),
                        ('2024-01-01T03:20:00.000000Z', 'B', 2000),
                        ('2024-01-01T03:30:00.000000Z', 'C', 3000),
                        ('2024-01-01T03:40:00.000000Z', 'D', 4000)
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

            // Warm cache across one bucket.
            execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'A', 5)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache("mv");
            Assert.assertEquals(4, cache.getCachedSymbolCount(1));

            // FULL refresh re-scans all 4 buckets (16 rows > batchSize 5), triggering rollback-and-retry
            // and multiple REPLACE_RANGE batch commits; every symbol must hit the warm cache with 0 misses.
            cache.resetStats();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();

            Assert.assertTrue("expected rollback-and-retry cache hits (> 16) across multi-batch FULL refresh", cache.getHitCount() > 16);
            Assert.assertEquals(0, cache.getMissCount());
            Assert.assertEquals(0, cache.getResetCount());

            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t6
                    2024-01-01T00:00:00.000000Z\tB\t2
                    2024-01-01T00:00:00.000000Z\tC\t3
                    2024-01-01T00:00:00.000000Z\tD\t4
                    2024-01-01T01:00:00.000000Z\tA\t10
                    2024-01-01T01:00:00.000000Z\tB\t20
                    2024-01-01T01:00:00.000000Z\tC\t30
                    2024-01-01T01:00:00.000000Z\tD\t40
                    2024-01-01T02:00:00.000000Z\tA\t100
                    2024-01-01T02:00:00.000000Z\tB\t200
                    2024-01-01T02:00:00.000000Z\tC\t300
                    2024-01-01T02:00:00.000000Z\tD\t400
                    2024-01-01T03:00:00.000000Z\tA\t1000
                    2024-01-01T03:00:00.000000Z\tB\t2000
                    2024-01-01T03:00:00.000000Z\tC\t3000
                    2024-01-01T03:00:00.000000Z\tD\t4000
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
            // Bucket 2: C, D miss the translation cache again and hit its transaction keys; A hits the cache!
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
    public void testOlderSnapshotOfBaseResetsCache() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndDstOfNumberedSymbols(3);
            execute("INSERT INTO dst VALUES ('2024-01-01T01:00:00.000000Z', 'n_4', 4), ('2024-01-01T01:00:00.000000Z', 'n_5', 5)");
            drainWalQueue();
            engine.releaseInactive();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache();
                    WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("dst"));
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT ts, sym, v FROM base", sqlExecutionContext).getRecordCursorFactory();
                    RecordCursor olderCursor = factory.getCursor(sqlExecutionContext)
            ) {
                execute("INSERT INTO base VALUES ('2024-01-01T01:00:00.000000Z', 'n_4', 4), ('2024-01-01T01:00:00.000000Z', 'n_5', 5)");
                drainWalQueue();
                copyWithTranslation("SELECT ts, sym, v FROM base", walWriter, cache);
                Assert.assertEquals(5, cache.getCachedSymbolCount(1));
                Assert.assertEquals(0, cache.getResetCount());

                // The dictionary of this reader ends before the greatest key of the cache.
                final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                        compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
                );
                copyAllWithTranslation(olderCursor, walWriter, copier, cache);
                Assert.assertEquals(1, cache.getResetCount());
                Assert.assertEquals(3, cache.getCachedSymbolCount(1));
                walWriter.commit();
            }
            drainWalQueue();
            assertSqlCursors(
                    "SELECT 'n_' || x AS sym, x AS v, CASE WHEN x <= 3 THEN 3L ELSE 2L END AS cnt FROM long_sequence(5)",
                    "SELECT sym::STRING AS sym, v, count() AS cnt FROM dst ORDER BY v"
            );
        });
    }

    @Test
    public void testParallelAndSerialExecutionModesWithO3() throws Exception {
        for (boolean isParallel : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, String.valueOf(isParallel));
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
    public void testPerColumnCapAndEviction() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);

            execute("CREATE TABLE base (ts TIMESTAMP, id INT, sym SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 100_000),
                        x::INT,
                        'K_' || x,
                        x
                    FROM long_sequence(36)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv_small AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // 1) Exact 1-bucket (256 bytes = 32-way) eviction and older-half promotion check:
            // Insert K_1..K_32 -> fills 32/32 slots (K_17..K_32 in younger half [0..15], K_1..K_16 in older half [16..31]).
            // Touch K_1 (in older half) -> promotes K_1 to slot 0 (younger half).
            // Insert K_33 -> evicts from older half [16..31], preserving K_1 and all recently inserted keys.
            final TableToken viewToken = engine.verifyTableName("mv_small");
            final NativeMemoryBudget budget = new NativeMemoryBudget(256);
            final MatViewSymbolTranslationCache oneBucketCache = new MatViewSymbolTranslationCache(budget, 256);
            try (
                    WalWriter w = engine.getWalWriter(viewToken);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                // Fill K_1..K_32.
                try (
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE id <= 32 ORDER BY id", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, oneBucketCache);
                }
                Assert.assertEquals(256, oneBucketCache.getAllocatedBytes(1));
                Assert.assertEquals(256, budget.getUsedBytes());
                Assert.assertEquals(32, oneBucketCache.getCachedSymbolCount(1));
                Assert.assertEquals(0, oneBucketCache.getEvictionCount());

                // Touch K_1 (currently at slot 31 in older half) -> promotes K_1 to slot 0.
                oneBucketCache.resetStats();
                try (
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE id = 1", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, oneBucketCache);
                }
                Assert.assertEquals(1, oneBucketCache.getHitCount());
                Assert.assertEquals(0, oneBucketCache.getMissCount());

                // Insert K_33 -> evicts one slot from older half [16..31] while preserving K_1.
                oneBucketCache.resetStats();
                try (
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE id = 33", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, oneBucketCache);
                }
                Assert.assertEquals(0, oneBucketCache.getHitCount());
                Assert.assertEquals(1, oneBucketCache.getMissCount());
                Assert.assertEquals(1, oneBucketCache.getEvictionCount());
                Assert.assertEquals(32, oneBucketCache.getCachedSymbolCount(1));
                Assert.assertEquals(256, oneBucketCache.getAllocatedBytes(1));

                // Verify K_1 is still a HIT (protected in younger half) and K_19..K_33 are all HITs too!
                oneBucketCache.resetStats();
                try (
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE id = 1 OR (id >= 19 AND id <= 33) ORDER BY id", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, oneBucketCache);
                }
                Assert.assertEquals(16, oneBucketCache.getHitCount());
                Assert.assertEquals(0, oneBucketCache.getMissCount());

                // Verify exactly 1 key from K_2..K_18 was evicted.
                oneBucketCache.resetStats();
                try (
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE id >= 2 AND id <= 18 ORDER BY id", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, oneBucketCache);
                }
                Assert.assertEquals(16, oneBucketCache.getHitCount());
                Assert.assertEquals(1, oneBucketCache.getMissCount());
                Assert.assertEquals(1, oneBucketCache.getEvictionCount());
                w.rollback();
            } finally {
                oneBucketCache.close();
            }
            Assert.assertEquals(0, budget.getUsedBytes());

            // 2) End-to-end MV with per-column cap = 2,048 bytes (256 slots) over 600 distinct symbols:
            // cache must stay strictly <= 2,048 bytes, evict in place, and produce exact rows.
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:05:00.000000Z', 100_000),
                        (x + 36)::INT,
                        'K_' || (x + 36),
                        x + 36
                    FROM long_sequence(564)
                    """);
            drainWalQueue();

            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 2_048);
            execute("""
                    CREATE MATERIALIZED VIEW mv_capped AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            execute("INSERT INTO base VALUES ('2024-01-01T00:59:00.000000Z', 1, 'K_1', 100)");
            drainWalAndMatViewQueues();

            final MatViewSymbolTranslationCache cappedCache = getCache("mv_capped");
            Assert.assertEquals(2_048, cappedCache.getAllocatedBytes(1));
            Assert.assertTrue("expected evictions under 2,048-byte cap", cappedCache.getEvictionCount() > 0);
            Assert.assertTrue(cappedCache.getCachedSymbolCount(1) <= 256);

            assertQuery("""
                    SELECT count(), sum(total)
                    FROM mv_capped
                    WHERE sym = 'K_' || total OR (sym = 'K_1' AND total = 101)
                    """).expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum
                    600\t180400
                    """);

            // 3) Non-power-of-two cap (768 bytes) rounds down to 512 bytes (2 buckets = 64 slots);
            // huge cap (> 8 GiB) clamps cleanly without int overflow; sub-bucket cap (128 bytes) and 0 disable caching.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 768);
            execute("""
                    CREATE MATERIALIZED VIEW mv_non_pow2 AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            execute("INSERT INTO base VALUES ('2024-01-01T00:59:00.500000Z', 1, 'K_1', 1)");
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache nonPow2Cache = getCache("mv_non_pow2");
            Assert.assertEquals(512, nonPow2Cache.getAllocatedBytes(1));
            Assert.assertTrue(nonPow2Cache.getCachedSymbolCount(1) <= 64);

            // Huge caps (> MAX_BUCKETS * 256 = 8 GiB) must clamp cleanly. The bucket counts of 1 TiB (2^32) and 512 GiB
            // (2^31) do not fit an int.
            for (long hugeCap : new long[]{16L * Numbers.SIZE_1GB, 512L * Numbers.SIZE_1GB, 1_024L * Numbers.SIZE_1GB}) {
                final MatViewSymbolTranslationCache hugeCapCache = new MatViewSymbolTranslationCache(null, hugeCap);
                try (
                        WalWriter w = engine.getWalWriter(engine.verifyTableName("mv_capped"));
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory f = compiler.compile("SELECT ts, sym, v AS total FROM base WHERE id <= 300 ORDER BY id", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor c = f.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f.getMetadata(), w.getMetadata(), false, configuration
                    );
                    copyAllWithTranslation(c, w, copier, hugeCapCache);
                    Assert.assertEquals(8_192, hugeCapCache.getAllocatedBytes(1));
                    Assert.assertEquals(300L, hugeCapCache.getCachedSymbolCount(1) + hugeCapCache.getEvictionCount());
                    Assert.assertEquals(300, hugeCapCache.getCachedSymbolCount(1));
                    w.rollback();
                } finally {
                    hugeCapCache.close();
                }
            }

            // Sub-bucket cap (128 bytes < 256) and cap = 0 both disable caching completely without errors.
            for (long disabledCap : new long[]{128, 0}) {
                setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, disabledCap);
                final String viewName = "mv_disabled_" + disabledCap;
                execute("CREATE MATERIALIZED VIEW " + viewName + " AS (SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h) PARTITION BY DAY");
                drainWalAndMatViewQueues();
                engine.releaseInactive();
                execute("INSERT INTO base VALUES ('2024-01-01T00:59:01.000000Z', 2, 'K_2', 100)");
                drainWalAndMatViewQueues();

                final MatViewSymbolTranslationCache disabledCache = getCache(viewName);
                Assert.assertEquals(0, disabledCache.getAllocatedBytes());
                Assert.assertEquals(0, disabledCache.getHitCount());
                Assert.assertEquals(0, disabledCache.getMissCount());
            }
            assertQuery("""
                    SELECT count(), sum(total)
                    FROM mv_disabled_0
                    WHERE sym = 'K_' || total
                       OR (sym = 'K_1' AND total = 102)
                       OR (sym = 'K_2' AND total = 202)
                    """).expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum
                    600\t180601
                    """);
        });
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
    public void testResetSymbolTranslationClearsFastPathOnCopierReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO src VALUES
                        ('2024-01-01T00:10:00.000000Z', 'K1', 1),
                        ('2024-01-01T00:20:00.000000Z', 'K2', 2)
                    """);
            execute("""
                    INSERT INTO dst VALUES
                        ('2024-01-01T00:00:00.000000Z', 'K1', 0),
                        ('2024-01-01T00:00:00.000000Z', 'K2', 0)
                    """);
            drainWalQueue();
            engine.releaseInactive();

            final MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache();
            try (
                    WalWriter w = engine.getWalWriter(engine.verifyTableName("dst"));
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory f = compiler.compile("SELECT ts, sym, v FROM src", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                        compiler.getAsm(), f.getMetadata(), w.getMetadata(), true, configuration
                );
                // Pass 1: prepare -> copy (populates cache) -> resetSymbolTranslation().
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    copyAllWithTranslation(c, w, copier, cache);
                }
                Assert.assertEquals(2, cache.getCachedSymbolCount(1));
                cache.resetStats();

                // Pass 2: reuse the SAME copier WITHOUT calling prepareSymbolTranslation()
                // (mirrors viewState.isClosed() == true in MatViewRefreshJob). Must fall back cleanly.
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    while (c.hasNext()) {
                        final TableWriter.Row row = w.newRow(c.getRecord().getTimestamp(0) + 3_600_000_000L);
                        copier.copy(sqlExecutionContext, c.getRecord(), row);
                        row.append();
                    }
                }
                Assert.assertEquals(0, cache.getHitCount());
                Assert.assertEquals(0, cache.getMissCount());
                w.commit();
            } finally {
                cache.close();
            }
            drainWalQueue();

            assertQuery("SELECT ts, sym, v FROM dst ORDER BY ts, sym").timestamp("ts").expectSize().returns("""
                    ts\tsym\tv
                    2024-01-01T00:00:00.000000Z\tK1\t0
                    2024-01-01T00:00:00.000000Z\tK2\t0
                    2024-01-01T00:10:00.000000Z\tK1\t1
                    2024-01-01T00:20:00.000000Z\tK2\t2
                    2024-01-01T01:10:00.000000Z\tK1\t1
                    2024-01-01T01:20:00.000000Z\tK2\t2
                    """);
        });
    }

    @Test
    public void testSharedBudgetTakesItsLimitFromConfiguration() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine anotherEngine = new CairoEngine(new DefaultTestCairoConfiguration(root) {
                @Override
                public long getMatViewSymbolTranslationCacheMaxSize() {
                    return 12_345_678;
                }
            })) {
                Assert.assertEquals(12_345_678, anotherEngine.getMatViewSymbolTranslationCacheBudget().getLimit());
            }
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
                    boolean isPrepared = false;
                    try {
                        while (cursor.hasNext()) {
                            final TableWriter.Row row = staleWriter.newRow(cursor.getRecord().getTimestamp(0) + 3_600_000_000L);
                            if (!isPrepared) {
                                MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, staleWriter, cache);
                                isPrepared = true;
                            }
                            copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                            row.append();
                        }
                    } finally {
                        MatViewColumnMapping.resetSymbolTranslation(copier);
                    }
                    staleWriter.commitWithParams(
                            1_704_070_800_000_000L,
                            1_704_074_400_000_000L,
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

            // Switch mv_mixed's base table from base1 to base2: invalidating on base change closes the cache immediately.
            execute("""
                    ALTER MATERIALIZED VIEW mv_mixed WITH BASE base2 AS (
                        SELECT ts, sym, sym AS sym_as_str, NULL AS null_col, sum(v) AS total
                        FROM base2
                        SAMPLE BY 1h
                    )
                    """);
            Assert.assertTrue(getViewState("mv_mixed").isInvalid());
            Assert.assertEquals(0, mixedCache.getCachedSymbolCount(1));
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv_mixed FULL");
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Next refresh warms the cache with base2's committed symbols (B2_X, B2_Y).
            execute("INSERT INTO base2 VALUES ('2024-01-01T00:30:00.000000Z', 'B2_X', 5)");
            drainWalAndMatViewQueues();
            Assert.assertEquals(2, mixedCache.getCachedSymbolCount(1));
            assertQuery("SELECT ts, sym, sym_as_str, null_col, total FROM mv_mixed ORDER BY sym")
                    .expectSize().noLeakCheck().returns("""
                            ts\tsym\tsym_as_str\tnull_col\ttotal
                            2024-01-01T00:00:00.000000Z\tB2_X\tB2_X\tnull\t15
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

                // Unexpected exception during prepareSymbolTranslation on column 2 AFTER column 1 enabled fast path
                // must reset fast-path state (including column 1) before rethrowing.
                execute("CREATE TABLE dst2 (ts TIMESTAMP, s1 SYMBOL, s2 SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO dst2 VALUES ('2024-01-01T00:00:00.000000Z', 'B1_A', 'B1_A', 0), ('2024-01-01T00:00:00.000000Z', 'B1_B', 'B1_B', 0)");
                drainWalQueue();
                engine.releaseInactive();
                try (
                        WalWriter w2 = engine.getWalWriter(engine.verifyTableName("dst2"));
                        RecordCursorFactory f2 = compiler.compile("SELECT ts, sym AS s1, sym AS s2, v FROM base1", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor realCursor = f2.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier2 = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), f2.getMetadata(), w2.getMetadata(), true, configuration
                    );
                    Assert.assertTrue(realCursor.hasNext());
                    final TableWriter.Row row = w2.newRow(realCursor.getRecord().getTimestamp(0));
                    final RecordCursor throwingCursor = new RecordCursor() {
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
                            if (columnIndex == 1) {
                                // Succeeds on the first symbol column so its binding translates keys.
                                return realCursor.getSymbolTable(columnIndex);
                            }
                            throw new IllegalStateException("injected prepare failure on second column");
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
                    directCache.resetStats();
                    try {
                        MatViewColumnMapping.prepareSymbolTranslation(copier2, throwingCursor, w2, directCache);
                        Assert.fail("expected IllegalStateException");
                    } catch (IllegalStateException expected) {
                        TestUtils.assertContains(expected.getMessage(), "injected prepare failure on second column");
                    }
                    // Reset must have cleared the first binding too: copying now must use fallback text copy (0 hits/misses).
                    copier2.copy(sqlExecutionContext, realCursor.getRecord(), row);
                    row.cancel();
                    Assert.assertEquals(0, directCache.getHitCount());
                    Assert.assertEquals(0, directCache.getMissCount());
                    w2.rollback();
                }
                w.rollback();
            } finally {
                directCache.close();
            }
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
            // Do NOT release the pooled WalWriter so refreshSymbolWatermarks() handles the rebuild live.
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T01:00:00.000000Z', 1_000_000),
                        'auto_' || x,
                        1
                    FROM long_sequence(20)
                    """);
            drainWalAndMatViewQueues();

            // Refresh hour 0: live WalWriter rolls segment, detects symbolTableNameTxn change, and resets cache once.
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

            // Verify directly on a live WalWriter that refreshSymbolWatermarks() reopens SymbolMapReaderImpl
            // once when symbolTableNameTxn changes, and reuses the exact same reader instance on subsequent rolls.
            execute("CREATE TABLE cap_wal (ts TIMESTAMP, sym SYMBOL CAPACITY 16, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO cap_wal VALUES ('2024-01-01T00:00:00.000000Z', 'c0', 1), ('2024-01-01T00:01:00.000000Z', 'c1', 2)");
            drainWalQueue();
            engine.releaseInactive();

            final TableToken capToken = engine.verifyTableName("cap_wal");
            try (WalWriter w = engine.getWalWriter(capToken)) {
                final Object readerBeforeGrow = w.getSymbolMapReader(1);
                Assert.assertEquals(TableUtils.COLUMN_NAME_TXN_NONE, w.getSymbolTableNameTxn(1));

                // Grow symbol capacity through another writer so _cv assigns a new symbolTableNameTxn.
                execute("""
                        INSERT INTO cap_wal
                        SELECT timestamp_sequence('2024-01-01T01:00:00.000000Z', 1_000_000), 'g_' || x, x::INT
                        FROM long_sequence(20)
                        """);
                drainWalQueue();

                // Roll segment #1: writer must reopen reader once for the new symbolTableNameTxn.
                w.rollSegment();
                final TableWriter.Row r1 = w.newRow(1_704_074_400_000_000L);
                r1.putSym(1, "c0");
                r1.putInt(2, 100);
                r1.append();
                w.commit();
                final Object readerAfterGrow = w.getSymbolMapReader(1);
                final long newTxn = w.getSymbolTableNameTxn(1);
                Assert.assertNotSame("must reopen SymbolMapReaderImpl when symbolTableNameTxn changes", readerBeforeGrow, readerAfterGrow);
                Assert.assertTrue("expected non-default symbolTableNameTxn after capacity grow", newTxn >= 0);

                // Roll segment #2 with unchanged symbolTableNameTxn: must NOT reopen reader again!
                w.rollSegment();
                final TableWriter.Row r2 = w.newRow(1_704_074_401_000_000L);
                r2.putSym(1, "c1");
                r2.putInt(2, 101);
                r2.append();
                w.commit();
                Assert.assertSame("must reuse SymbolMapReaderImpl when symbolTableNameTxn is unchanged", readerAfterGrow, w.getSymbolMapReader(1));
                Assert.assertEquals(newTxn, w.getSymbolTableNameTxn(1));
            }
            drainWalQueue();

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
    public void testWalWriterPutSymResolvedAndMatViewStateClose() throws Exception {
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

                // 1) Existing symbol with empty utf16Map -> returns the committed key.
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
    public void testChangingWorkingSetRetainsEntriesAcrossRotation() throws Exception {
        assertMemoryLeak(() -> {
            // 3 hours * 500 distinct symbols = 1,500 keys rotating through an 8 KiB cache (1,024 slots).
            // The replacement policy must retain a meaningful fraction of hour A when rotating A A B B C C C A A
            // instead of wiping out hour A in cyclic lockstep.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 8_192);

            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 NOCACHE,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            // Seed 3 hours with disjoint symbols (plus shared symbol k_1).
            execute("""
                    INSERT INTO base
                    SELECT ('2024-01-01T00:00:00.000000Z'::timestamp + x),
                           'k_' || x,
                           1L
                    FROM long_sequence(500)
                    """);
            execute("""
                    INSERT INTO base
                    SELECT ('2024-01-01T01:00:00.000000Z'::timestamp + x),
                           CASE WHEN x = 1 THEN 'k_1' ELSE 'k_' || (500 + x) END,
                           1L
                    FROM long_sequence(500)
                    """);
            execute("""
                    INSERT INTO base
                    SELECT ('2024-01-01T02:00:00.000000Z'::timestamp + x),
                           CASE WHEN x = 1 THEN 'k_1' ELSE 'k_' || (1000 + x) END,
                           1L
                    FROM long_sequence(500)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 NOCACHE,
                        cnt LONG
                    ) AS (
                        SELECT ts, sym, count() AS cnt
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseIdleWalWriters();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            final String[] hours = {
                    "2024-01-01T00:30:00.000000Z", // A
                    "2024-01-01T00:31:00.000000Z", // A
                    "2024-01-01T01:30:00.000000Z", // B
                    "2024-01-01T01:31:00.000000Z", // B
                    "2024-01-01T02:30:00.000000Z", // C
                    "2024-01-01T02:31:00.000000Z", // C
                    "2024-01-01T02:32:00.000000Z", // C
                    "2024-01-01T00:32:00.000000Z", // Return to A
                    "2024-01-01T00:33:00.000000Z"  // Repeat A
            };
            long returnToAHits = -1;
            long repeatAMisses = -1;
            for (int step = 0; step < hours.length; step++) {
                cache.resetStats();
                execute("INSERT INTO base VALUES ('" + hours[step] + "', 'k_1', 1)");
                drainWalAndMatViewQueues();
                if (step == 7) {
                    returnToAHits = cache.getHitCount();
                } else if (step == 8) {
                    repeatAMisses = cache.getMissCount();
                }
            }

            Assert.assertEquals(8_192L, cache.getAllocatedBytes(1));
            // Must retain a substantial fraction of hour A on return (not wiped out to ~0 hits).
            Assert.assertTrue("expected >= 120 hits on return to A, got " + returnToAHits, returnToAHits >= 120);
            Assert.assertTrue("expected low misses on repeat A, got " + repeatAMisses, repeatAMisses <= 25);

            assertQuery("SELECT count(), sum(cnt) FROM mv").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum
                    1500\t1509
                    """);
            assertSqlCursors(
                    "SELECT ts, sym, count() AS cnt FROM base SAMPLE BY 1h ORDER BY ts, sym",
                    "SELECT ts, sym, cnt FROM mv ORDER BY ts, sym"
            );
            assertQuery("SELECT ts, cnt FROM mv WHERE sym = 'k_1' ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    ts\tcnt
                    2024-01-01T00:00:00.000000Z\t5
                    2024-01-01T01:00:00.000000Z\t3
                    2024-01-01T02:00:00.000000Z\t4
                    """);
        });
    }

    @Test
    public void testGrowthRetriesOnceBudgetIsFreed() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndDstOfNumberedSymbols(400);
            // The refresh that hits the budget limit retries after 4,096 more misses, the next one at its first miss.
            for (boolean isNextRefresh : new boolean[]{false, true}) {
                final NativeMemoryBudget budget = new NativeMemoryBudget(4_096);
                Assert.assertTrue(budget.tryReserve(2_048));
                try (
                        MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(budget, 4_096);
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile("SELECT ts, sym, v FROM base", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                        WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("dst"))
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
                    );
                    MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache);
                    try {
                        // The table of 256 slots first asks for more at its 128th miss.
                        copyUntilMissCount(400, cursor, walWriter, copier, cache);
                        Assert.assertEquals(2_048, cache.getAllocatedBytes(1));
                        budget.release(2_048);
                        if (isNextRefresh) {
                            MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache);
                        } else {
                            copyUntilMissCount(128 + 4_095, cursor, walWriter, copier, cache);
                        }
                        Assert.assertEquals(2_048, cache.getAllocatedBytes(1));
                        copyUntilMissCount(cache.getMissCount() + 1, cursor, walWriter, copier, cache);
                        Assert.assertEquals(4_096, cache.getAllocatedBytes(1));
                        Assert.assertEquals(4_096, budget.getUsedBytes());
                    } finally {
                        MatViewColumnMapping.resetSymbolTranslation(copier);
                    }
                    walWriter.rollback();
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testGrowthUsesInPlaceReallocWithoutPeakSpike() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 NOCACHE,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    CREATE TABLE dst (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 NOCACHE,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO base
                    SELECT ('2024-01-01T00:00:00.000000Z'::timestamp + x), 'p_' || x, x
                    FROM long_sequence(2100)
                    """);
            execute("""
                    INSERT INTO dst
                    SELECT ('2024-01-01T00:00:00.000000Z'::timestamp + x), 'p_' || (2101 - x), x
                    FROM long_sequence(2100)
                    """);
            drainWalQueue();
            engine.releaseIdleWalWriters();

            final NativeMemoryBudget budget = new NativeMemoryBudget(128 * 1024);
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(budget, 128 * 1024);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT ts, sym, v FROM base", sqlExecutionContext).getRecordCursorFactory();
                    WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("dst"))
            ) {
                final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                        compiler.getAsm(),
                        factory.getMetadata(),
                        walWriter.getMetadata(),
                        false,
                        configuration
                );
                final long reallocsBefore = Unsafe.getReallocCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    copyAllWithTranslation(cursor, walWriter, copier, cache);
                }
                Assert.assertTrue("expected in-place Unsafe.realloc during growth", Unsafe.getReallocCount() > reallocsBefore);
                Assert.assertEquals(65_536L, cache.getAllocatedBytes(1));
                Assert.assertEquals(65_536L, budget.getUsedBytes());
                Assert.assertEquals(65_536L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE));

                // Verify every single translated key is intact after all in-place splits (2 KiB -> 64 KiB).
                cache.resetStats();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    copyAllWithTranslation(cursor, walWriter, copier, cache);
                }
                Assert.assertEquals(2_100L, cache.getHitCount());
                Assert.assertEquals(0L, cache.getMissCount());
                walWriter.commit();
            }
            Assert.assertEquals(0L, budget.getUsedBytes());
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE));

            // Both copies carry the symbol of each value, which no initial row of dst does.
            drainWalQueue();
            assertSqlCursors(
                    "SELECT 'p_' || x AS sym, x AS v, 2L AS cnt FROM long_sequence(2_100)",
                    "SELECT sym::STRING AS sym, v, count() AS cnt FROM dst WHERE sym = 'p_' || v ORDER BY v"
            );
        });
    }

    @Test
    public void testHitsInOlderHalfOfBucketProtectKeysFromEviction() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndDstOfNumberedSymbols(33);
            // One bucket of 32 slots. Admissions enter at slot 0 and evict from the slots 16 to 31.
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 256);
                    WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("dst"))
            ) {
                copyWithTranslation("SELECT ts, sym, v FROM base WHERE v <= 32 ORDER BY v", walWriter, cache);
                Assert.assertEquals(32, cache.getCachedSymbolCount(1));

                // Symbols 1 to 16 are in the slots 31 to 16. Reading them moves all of them to the other half, so that
                // whichever slot the next admission evicts holds one of the symbols 17 to 32.
                copyWithTranslation("SELECT ts, sym, v FROM base WHERE v <= 16 ORDER BY v", walWriter, cache);
                copyWithTranslation("SELECT ts, sym, v FROM base WHERE v = 33", walWriter, cache);
                Assert.assertEquals(1, cache.getEvictionCount());

                cache.resetStats();
                copyWithTranslation("SELECT ts, sym, v FROM base WHERE v <= 16 ORDER BY v", walWriter, cache);
                Assert.assertEquals(16, cache.getHitCount());
                Assert.assertEquals(0, cache.getMissCount());
                walWriter.rollback();
            }
        });
    }

    @Test
    public void testInitialRefreshDoesNotPopulateSourceTextCache() throws Exception {
        assertMemoryLeak(() -> {
            // Small shared symbol text cache budget to catch any unwanted admission.
            setProperty(PropertyKey.CAIRO_SYMBOL_CACHE_MAX_SIZE, 256 * 1024);

            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 2048 CACHE,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            final String prefix = "p".repeat(550) + "_";
            execute("INSERT INTO base SELECT ('2024-01-01T00:00:00.000000Z'::timestamp + x), '" + prefix + "' || x, x FROM long_sequence(400)");
            // Include NULL, empty string, multi-byte / 4-byte UTF-8, and repeated symbols.
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', NULL, 1),
                        ('2024-01-01T00:10:01.000000Z', '', 2),
                        ('2024-01-01T00:10:02.000000Z', 'café_日本語_🚀', 3),
                        ('2024-01-01T00:10:03.000000Z', 'café_日本語_🚀', 4),
                        ('2024-01-01T00:10:04.000000Z', '', 5),
                        ('2024-01-01T00:10:05.000000Z', NULL, 6)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 2048 CACHE,
                        total LONG
                    ) AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Initial refresh runs with view initialSymbolCount == 0: must NOT populate base's text cache.
            drainWalAndMatViewQueues();

            try (TableReader reader = getReader("base")) {
                final SymbolMapReaderImpl symReader = (SymbolMapReaderImpl) reader.getSymbolMapReader(1);
                Assert.assertEquals("initial refresh must not admit source symbols into text cache", 0, symReader.getCacheSize());
                Assert.assertEquals(0L, symReader.getCacheAllocatedBytes());
            }

            // Subsequent refresh with positive watermark and brand-new symbols (translation misses) must also avoid text cache.
            engine.releaseIdleWalWriters();
            execute("INSERT INTO base SELECT ('2024-01-01T00:20:00.000000Z'::timestamp + x), '" + prefix + "new_' || x, x FROM long_sequence(100)");
            drainWalAndMatViewQueues();

            try (TableReader reader = getReader("base")) {
                final SymbolMapReaderImpl symReader = (SymbolMapReaderImpl) reader.getSymbolMapReader(1);
                Assert.assertEquals("translation misses must not admit source symbols into text cache", 0, symReader.getCacheSize());
                Assert.assertEquals(0L, symReader.getCacheAllocatedBytes());
            }

            // Also verify disabled translation cache (column cap = 0) does not populate source text cache.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 0);
            execute("""
                    CREATE MATERIALIZED VIEW mv_disabled (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 2048 CACHE,
                        total LONG
                    ) AS (
                        SELECT ts, sym, sum(v) AS total
                        FROM base
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();

            try (TableReader reader = getReader("base")) {
                final SymbolMapReaderImpl symReader = (SymbolMapReaderImpl) reader.getSymbolMapReader(1);
                Assert.assertEquals("disabled translation cache must not admit source symbols into text cache", 0, symReader.getCacheSize());
                Assert.assertEquals(0L, symReader.getCacheAllocatedBytes());
            }

            // Verify exact output for NULL, empty string, Unicode, and repeated symbols on both views.
            final String expectedSpecial = """
                    sym\ttotal
                    \t7
                    \t7
                    café_日本語_🚀\t7
                    """;
            assertQuery("SELECT sym, total FROM mv WHERE sym IS NULL OR sym = '' OR sym = 'café_日本語_🚀' ORDER BY sym").noLeakCheck().returns(expectedSpecial);
            assertQuery("SELECT sym, total FROM mv_disabled WHERE sym IS NULL OR sym = '' OR sym = 'café_日本語_🚀' ORDER BY sym").noLeakCheck().returns(expectedSpecial);
            assertQuery("SELECT count() FROM mv").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count
                    503
                    """);
            assertQuery("SELECT count() FROM mv_disabled").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count
                    503
                    """);
        });
    }

    @Test
    public void testPathologicalMod10DistributionTriggersAdmissionGrowth() throws Exception {
        assertMemoryLeak(() -> {
            // Reproduces the pathological distribution: 327,670 sequential base symbols filtered to
            // x % 10 == 1 (32,767 output keys). Occupancy-only growth gets stuck at 512 KiB under
            // collision pressure; admission-driven growth must double to 1 MiB and reach 0 misses.
            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 524_288 NOCACHE,
                        bucket INT
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO base
                    SELECT ('2024-01-01T00:00:00.000000Z'::timestamp + x),
                           'sym_' || x,
                           (x % 10)::int
                    FROM long_sequence(327_670)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 65_536 NOCACHE,
                        cnt LONG
                    ) AS (
                        SELECT ts, sym, count() AS cnt
                        FROM base
                        WHERE bucket = 1
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseIdleWalWriters();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            for (int pass = 1; pass <= 5; pass++) {
                cache.resetStats();
                execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'sym_1', 1)");
                drainWalAndMatViewQueues();
                if (pass == 5) {
                    Assert.assertEquals("pass 5 must have 0 misses", 0L, cache.getMissCount());
                    Assert.assertEquals("pass 5 must have 0 evictions", 0L, cache.getEvictionCount());
                    Assert.assertEquals(32_767L, cache.getHitCount());
                    Assert.assertEquals(1_048_576L, cache.getAllocatedBytes(1));
                }
            }

            assertQuery("SELECT count(), sum(cnt) FROM mv").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum
                    32767\t32772
                    """);
            assertSqlCursors(
                    "SELECT sym, count() AS cnt FROM base WHERE bucket = 1 ORDER BY sym",
                    "SELECT sym, cnt FROM mv ORDER BY sym"
            );
        });
    }

    @Test
    public void testRegularlySpacedKeysFullBucketSplitIntegrity() throws Exception {
        assertMemoryLeak(() -> {
            // Regularly spaced keys (stride 89: 0, 89, 178, ...) across multiple table doublings,
            // exercising full-bucket splitting without losing or corrupting any translation.
            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 262_144 NOCACHE,
                        keep BOOLEAN
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO base
                    SELECT ('2024-01-01T00:00:00.000000Z'::timestamp + x),
                           'r_' || (x - 1),
                           ((x - 1) % 89) = 0
                    FROM long_sequence(178_000)
                    """);
            drainWalQueue();

            execute("""
                    CREATE MATERIALIZED VIEW mv (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 NOCACHE,
                        cnt LONG
                    ) AS (
                        SELECT ts, sym, count() AS cnt
                        FROM base
                        WHERE keep
                        SAMPLE BY 1h
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseIdleWalWriters();

            final MatViewSymbolTranslationCache cache = getCache("mv");
            // Warm cache across multiple doublings.
            for (int pass = 0; pass < 3; pass++) {
                cache.resetStats();
                execute("INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 'r_0', true)");
                drainWalAndMatViewQueues();
            }
            Assert.assertEquals(2_000L, cache.getHitCount());
            Assert.assertEquals(0L, cache.getMissCount());
            Assert.assertEquals(0L, cache.getEvictionCount());

            // Verify every symbol and its count against the base table.
            assertSqlCursors(
                    "SELECT sym, count() AS cnt FROM base WHERE keep ORDER BY sym",
                    "SELECT sym, cnt FROM mv ORDER BY sym"
            );
            assertQuery("""
                    SELECT count(), sum(cnt), min(sym::string), max(sym::string)
                    FROM mv
                    """).expectSize().noRandomAccess().noLeakCheck().returns("""
                    count\tsum\tmin\tmax
                    2000\t2003\tr_0\tr_99947
                    """);
            assertQuery("SELECT cnt FROM mv WHERE sym = 'r_0'").noLeakCheck().returns("""
                    cnt
                    4
                    """);
            assertQuery("SELECT count() FROM mv WHERE sym <> 'r_0' AND cnt <> 1").expectSize().noRandomAccess().noLeakCheck().returns("""
                    count
                    0
                    """);
        });
    }

    private static void assertBaseSymbolReaderDataVersion(TableReader reader, long expectedDataVersion) {
        Assert.assertEquals(expectedDataVersion, reader.getDataVersion());
        Assert.assertEquals(expectedDataVersion, ((SymbolMapReaderImpl) reader.getSymbolMapReader(1)).getDataVersion());
    }

    private static void copyAllWithTranslation(
            RecordCursor cursor,
            WalWriter walWriter,
            RecordToRowCopier copier,
            MatViewSymbolTranslationCache cache
    ) {
        boolean isPrepared = false;
        try {
            while (cursor.hasNext()) {
                final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                if (!isPrepared) {
                    MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache);
                    isPrepared = true;
                }
                copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                row.append();
            }
        } finally {
            if (isPrepared) {
                MatViewColumnMapping.resetSymbolTranslation(copier);
            }
        }
    }

    // Copies rows, from the first one again after the last one, and cancels them.
    private static void copyUntilMissCount(
            long missCount,
            RecordCursor cursor,
            WalWriter walWriter,
            RecordToRowCopier copier,
            MatViewSymbolTranslationCache cache
    ) {
        while (cache.getMissCount() < missCount) {
            if (!cursor.hasNext()) {
                cursor.toTop();
                Assert.assertTrue(cursor.hasNext());
            }
            final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
            copier.copy(sqlExecutionContext, cursor.getRecord(), row);
            row.cancel();
        }
    }

    private static void copyWithTranslation(String sql, WalWriter walWriter, MatViewSymbolTranslationCache cache) throws SqlException {
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                    compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
            );
            copyAllWithTranslation(cursor, walWriter, copier, cache);
        }
    }

    // Both tables commit the symbols n_1, n_2, ... with their numbers as values.
    private static void createBaseAndDstOfNumberedSymbols(int symbolCount) throws SqlException {
        for (String tableName : new String[]{"base", "dst"}) {
            execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, sym SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO " + tableName + " SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000), 'n_' || x, x FROM long_sequence(" + symbolCount + ")");
        }
        drainWalQueue();
        engine.releaseInactive();
    }

    private static long getBaseTruncateVersion(TableToken baseToken) {
        try (TableReader reader = engine.getReader(baseToken)) {
            return reader.getTxFile().getTruncateVersion();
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
