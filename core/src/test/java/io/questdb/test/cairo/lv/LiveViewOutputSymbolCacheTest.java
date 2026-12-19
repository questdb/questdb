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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewInMemoryBuffer;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewSymbolCache;
import io.questdb.cairo.wal.WalDataCursor;
import io.questdb.cairo.wal.WalReader;
import io.questdb.cairo.wal.WalWriter;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * A live view's output SYMBOL column inherits the cache flag of the base column
 * it projects, and deliberately does not inherit its capacity.
 * <p>
 * CACHE enables a native writer value-to-key map and lets each reader lazily
 * retain resolved values on the heap. Inheriting NOCACHE prevents the view from
 * re-enabling those costs for a high-cardinality output.
 * Inheriting the capacity looks like the companion change and is not: it makes
 * refresh several times slower, because the view probes its own committed
 * dictionary once per row and that probe is slower against a pre-sized index
 * than against one that grew.
 * {@link #testSymbolCapacityIsNotInherited} pins that decision.
 * <p>
 * The engine resolves the base column by tracing the output column back through the
 * compiled plan's nodes, not by matching its name. A live view admits an alias and a
 * scalar projection on either side of the window, so {@code g AS acct} leaves an output
 * SYMBOL column that no base column is named after; a name match answers "not found"
 * there and falls back to the server default, which is the direction that turns caching
 * back on for a base that asked for NOCACHE. {@link #testAliasedSymbolPropagatesCacheFlag}
 * and {@link #testSymbolThroughOutputProjectionPropagatesCacheFlag} pin the two shapes
 * the trace has to survive.
 */
public class LiveViewOutputSymbolCacheTest extends AbstractLiveViewTest {

    @Before
    public void pinClockBelowTestData() {
        setCurrentMicros(0L);
    }

    @Test
    public void testAliasedSymbolPropagatesCacheFlag() throws Exception {
        // The alias compiles to a mapping node between the base scan and the window, so
        // the view's column is named `acct` and no base column is. A name match finds
        // nothing and silently hands back the server default - CACHE - for a column the
        // base explicitly declared NOCACHE. The trace follows the mapping's cross index
        // instead and keeps the flag.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL CAPACITY 65_536 NOCACHE, x DOUBLE) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT ts, g AS acct, sum(x) OVER w AS s FROM base " +
                    "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')");

            assertQuery("SELECT \"column\", symbolCached, symbolCapacity FROM (SHOW COLUMNS FROM lv)")
                    .noRandomAccess()
                    .returns("""
                            column\tsymbolCached\tsymbolCapacity
                            ts\tfalse\t0
                            acct\tfalse\t128
                            s\tfalse\t0
                            """);
        });
    }

    @Test
    public void testCachedBaseSymbolPropagatesCacheFlag() throws Exception {
        // The flag is inherited in both directions - a CACHE base column keeps
        // caching on the view - so this is propagation, not a blanket NOCACHE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL CAPACITY 1024 CACHE, x DOUBLE) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT ts, g, sum(x) OVER w AS s FROM base " +
                    "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')");

            assertQuery("SELECT \"column\", symbolCached, symbolCapacity FROM (SHOW COLUMNS FROM lv)")
                    .noRandomAccess()
                    .returns("""
                            column\tsymbolCached\tsymbolCapacity
                            ts\tfalse\t0
                            g\ttrue\t128
                            s\tfalse\t0
                            """);
        });
    }

    @Test
    public void testFlushesOfNewSymbolsKeepTheSlotStampedAndTheCacheInStep() throws Exception {
        // The normal path of the flush-time in-step check: with no recovery in between, every
        // flush of a lead that brings new values - on two SYMBOL columns, with repeats and a
        // NULL - commits exactly the ids the drain interned them at. The flush must find the
        // tier's symbol cache in step with the view's table and re-stamp the slot as a subset
        // of disk, never take the out-of-step fallback that un-stamps it and marks it stale.
        // Both columns default to CACHE, and the check must read the committed values from the
        // mapped symbol files: a cached valueOf() would leave a String per checked id on the
        // heap of the reader it checks against, which on the flush is the view's pooled reader.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, r SYMBOL, x DOUBLE) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                    "SELECT ts, g, r, sum(x) OVER w AS s FROM base " +
                    "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')");
            final String[] commits = {
                    """
                    ('1970-01-01T00:00:01.000000Z', 'a', 'east', 1.0),
                    ('1970-01-01T00:00:02.000000Z', 'b', NULL, 2.0)""",
                    """
                    ('1970-01-01T00:00:03.000000Z', 'c', 'west', 3.0),
                    ('1970-01-01T00:00:04.000000Z', 'a', 'east', 4.0)""",
                    """
                    ('1970-01-01T00:00:05.000000Z', 'd', 'north', 5.0),
                    ('1970-01-01T00:00:06.000000Z', 'b', 'west', 6.0)"""
            };
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int c = 0; c < commits.length; c++) {
                    execute("INSERT INTO base VALUES " + commits[c]);
                    drainWalQueue();
                    driveRefreshToQuiescence(job);

                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertFalse("a normal flush must not mark the tier stale", instance.isTierStale());
                    final LiveViewInMemoryTier tier = instance.getInMemoryTier();
                    final LiveViewSymbolCache cache = tier.getSymbolCache();
                    final LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
                    try (TableReader reader = getReader("lv")) {
                        Assert.assertEquals("a normal flush must re-stamp the slot", reader.getSeqTxn(), slot.lvSeqTxn());
                        Assert.assertEquals(0, slot.leadRowCount());
                        Assert.assertEquals(2, cache.symbolColumnCount());
                        if (c == 0) {
                            // The pool hands this test the reader the first flush returned. That
                            // flush's lead holds only values new to the table, so its row copy
                            // resolves none of them through the reader, and its in-step check is
                            // the only thing left that could have filled the reader's cache.
                            for (int i = 0; i < 2; i++) {
                                final int col = cache.symbolColumnIndexAt(i);
                                Assert.assertEquals(
                                        "the flush's in-step check must not fill the pooled reader's value cache [col=" + col + ']',
                                        0,
                                        ((SymbolMapReaderImpl) reader.getSymbolMapReader(col)).getCacheSize()
                                );
                            }
                        }
                    }
                    // A reader off the pool starts with an empty value cache, so whatever it holds
                    // after the check, the check put there.
                    try (TableReader reader = newOffPoolReader(configuration, "lv")) {
                        for (int i = 0; i < 2; i++) {
                            final int col = cache.symbolColumnIndexAt(i);
                            final SymbolMapReaderImpl committed = (SymbolMapReaderImpl) reader.getSymbolMapReader(col);
                            Assert.assertTrue(committed.isCached());
                            Assert.assertTrue(
                                    "the cache must be in step with the committed symbols [col=" + col + ']',
                                    cache.isInStepWith(col, committed)
                            );
                            Assert.assertEquals(
                                    "the in-step check must not fill the reader's value cache [col=" + col + ']',
                                    0,
                                    committed.getCacheSize()
                            );
                        }
                    }
                }
            }

            assertQuery("SELECT ts, g, r, s FROM lv")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tg\tr\ts
                            1970-01-01T00:00:01.000000Z\ta\teast\t1.0
                            1970-01-01T00:00:02.000000Z\tb\t\t2.0
                            1970-01-01T00:00:03.000000Z\tc\twest\t3.0
                            1970-01-01T00:00:04.000000Z\ta\teast\t5.0
                            1970-01-01T00:00:05.000000Z\td\tnorth\t5.0
                            1970-01-01T00:00:06.000000Z\tb\twest\t8.0
                            """);
            assertQuery("SELECT r, count() FROM lv ORDER BY r")
                    .expectSize()
                    .returns("""
                            r\tcount
                            \t1
                            east\t2
                            north\t1
                            west\t2
                            """);
        });
    }

    @Test
    public void testHighCardinalityNoCacheBaseSymbolPropagates() throws Exception {
        // The customer's shape: a multi-million-cardinality NOCACHE account column.
        // Before the propagation the view's column came out CACHE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL CAPACITY 2_097_152 NOCACHE INDEX CAPACITY 4, x DOUBLE) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 5s START FROM NOW AS " +
                    "SELECT ts, g, sum(x) OVER w AS s, count(g) OVER w AS c FROM base " +
                    "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')");

            // indexed stays false whatever the base does: the view never builds a
            // bitmap index over its own output.
            assertQuery("SELECT \"column\", indexed, symbolCached, symbolCapacity FROM (SHOW COLUMNS FROM lv)")
                    .noRandomAccess()
                    .returns("""
                            column\tindexed\tsymbolCached\tsymbolCapacity
                            ts\tfalse\tfalse\t0
                            g\tfalse\tfalse\t128
                            s\tfalse\tfalse\t0
                            c\tfalse\tfalse\t0
                            """);
        });
    }

    @Test
    public void testPropagatedSymbolResolvesValuesAcrossFlush() throws Exception {
        // The propagated cache flag is what the view's dictionary is built with, so
        // a wrong value would surface as unresolvable symbols rather than as a
        // metadata mismatch. Drive real rows through the view and read them back,
        // NULL included.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL CAPACITY 4096 NOCACHE, x DOUBLE) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                    "SELECT ts, g, sum(x) OVER w AS s FROM base " +
                    "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')");

            execute("""
                    INSERT INTO base VALUES
                      ('1970-01-01T00:00:01.000000Z', 'a', 1.0),
                      ('1970-01-01T00:00:02.000000Z', 'b', 2.0),
                      ('1970-01-01T00:00:03.000000Z', 'a', 3.0),
                      ('1970-01-01T00:00:04.000000Z', NULL, 4.0)
                    """);
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            assertQuery("SELECT ts, g, s FROM lv")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tg\ts
                            1970-01-01T00:00:01.000000Z\ta\t1.0
                            1970-01-01T00:00:02.000000Z\tb\t2.0
                            1970-01-01T00:00:03.000000Z\ta\t4.0
                            1970-01-01T00:00:04.000000Z\t\t4.0
                            """);

            // A WHERE over the SYMBOL resolves through the view's own dictionary,
            // which is the path a wrong cache flag or capacity would break.
            assertQuery("SELECT count() FROM lv WHERE g = 'a'")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            2
                            """);
        });
    }

    @Test
    public void testSegmentLocalKeysAcrossWritersAndAppliedReplay() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, g symbol, x double) timestamp(ts) partition by day wal");
            final String query = "select ts, g, sum(x) over (partition by g order by ts " +
                    "rows 5 preceding) s from base where g = 'a' or g = 'late'";
            execute("create live view lv flush every 1s in memory 1h start from now as " + query);
            final TableToken token = engine.verifyTableName("base");
            final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
            try (WalWriter first = engine.getWalWriter(token);
                 WalWriter second = engine.getWalWriter(token);
                 LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Both writers allocate their local keys before either dictionary reaches the base table.
                appendSymbol(first, 1, "a", 1);
                appendSymbol(first, 2, "b", 2);
                appendSymbol(second, 3, "b", 4);
                appendSymbol(second, 5, "a", 8);
                appendSymbol(second, 6, "late", 16);
                first.commit();
                assertWalSymbols(token, first, new int[]{0, 1}, new String[]{"a", "b"});
                drainWalQueue();
                setCurrentMicros(1_100_000);
                drainJob(job);
                drainWalQueue();
                assertSqlCursors(query, "select * from lv");

                second.commit();
                assertWalSymbols(token, second, new int[]{0, 1, 2}, new String[]{"b", "a", "late"});
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(2, view.getLeadRowCount());
                assertSqlCursors(query, "select * from lv");

                final LiveViewInMemoryTier tier = view.getInMemoryTier();
                final LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
                final int aKey = slot.getInt(slot.rowCount() - 2, 1);
                final int lateKey = slot.getInt(slot.rowCount() - 1, 1);
                Assert.assertNotEquals(aKey, lateKey);
                setCurrentMicros(2_200_000);
                drainJob(job);
                drainWalQueue();
                Assert.assertEquals(0, view.getLeadRowCount());
                try (TableReader reader = getReader("lv")) {
                    Assert.assertEquals(3, reader.size());
                    Assert.assertEquals(aKey, reader.getSymbolMapReader(1).keyOf("a"));
                    Assert.assertEquals(lateKey, reader.getSymbolMapReader(1).keyOf("late"));
                }

                // Force the next refresh to repair already flushed output from the applied table.
                appendSymbol(first, 4, "a", 32);
                first.commit();
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertTrue(view.getO3ReplayScanRows() > 0);
                Assert.assertEquals(0, view.getRefreshFaultCount());
                assertSqlCursors(query, "select * from lv");
            }
        });
    }

    @Test
    public void testSymbolCapacityIsNotInherited() throws Exception {
        // Pins the deliberate half of the decision. A base capacity of 2M leaves
        // the view at the server default, because inheriting it measured 5-7x
        // slower on refresh for no heap saving - see LiveViewTableStructure
        // .getSymbolCapacity. Flip this expectation only with a measurement.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL CAPACITY 2_097_152 NOCACHE, x DOUBLE) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT ts, g, sum(x) OVER w AS s FROM base " +
                    "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')");

            assertQuery("SELECT symbolCapacity FROM (SHOW COLUMNS FROM lv) WHERE \"column\" = 'g'")
                    .noRandomAccess()
                    .returns("""
                            symbolCapacity
                            128
                            """);
        });
    }

    @Test
    public void testSymbolThroughOutputProjectionPropagatesCacheFlag() throws Exception {
        // The other side of the window: wrapping the window function in an expression
        // puts a projection above the window, so every output column - the pass-through
        // SYMBOL included - is reached through that projection's functions rather than
        // straight off the window factory. The trace has to cross it too.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL CAPACITY 65_536 NOCACHE, x DOUBLE) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT ts, g, x - sum(x) OVER w AS dev FROM base " +
                    "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')");

            assertQuery("SELECT \"column\", symbolCached, symbolCapacity FROM (SHOW COLUMNS FROM lv)")
                    .noRandomAccess()
                    .returns("""
                            column\tsymbolCached\tsymbolCapacity
                            ts\tfalse\t0
                            g\tfalse\t128
                            dev\tfalse\t0
                            """);
        });
    }

    @Test
    public void testTwoSymbolColumnsResolveIndependently() throws Exception {
        // Proves the mapping is per column rather than positional or first-match:
        // the two base SYMBOL columns differ in cache flag, and the view projects
        // them in the opposite order to their base order.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (" +
                    "ts TIMESTAMP, " +
                    "acct SYMBOL CAPACITY 1_048_576 NOCACHE, " +
                    "region SYMBOL CAPACITY 512 CACHE, " +
                    "x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT ts, region, acct, sum(x) OVER w AS s FROM base " +
                    "WINDOW w AS (PARTITION BY acct ORDER BY ts ANCHOR DAILY '00:00')");

            assertQuery("SELECT \"column\", symbolCached, symbolCapacity FROM (SHOW COLUMNS FROM lv)")
                    .noRandomAccess()
                    .returns("""
                            column\tsymbolCached\tsymbolCapacity
                            ts\tfalse\t0
                            region\ttrue\t128
                            acct\tfalse\t128
                            s\tfalse\t0
                            """);
        });
    }

    private static void appendSymbol(WalWriter writer, long ts, String symbol, double value) {
        TableWriter.Row row = writer.newRow(ts);
        row.putSym(1, symbol);
        row.putDouble(2, value);
        row.append();
    }

    private static void assertWalSymbols(TableToken token, WalWriter writer, int[] keys, String[] values) {
        try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), token,
                writer.getWalName(), 0, keys.length);
             WalDataCursor cursor = reader.getDataCursor()) {
            for (int i = 0; i < keys.length; i++) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(keys[i], cursor.getRecord().getInt(1));
                Assert.assertEquals(values[i], cursor.getRecord().getSymA(1).toString());
            }
            Assert.assertFalse(cursor.hasNext());
        }
    }
}
