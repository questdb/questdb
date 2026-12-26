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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.mv.MatViewColumnMapping;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewSymbolTranslationCache;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Covers the symbols that the committed-key caches of {@link MatViewSymbolTranslationCache} cannot translate: a refresh
 * transaction must resolve each of them from its text a few times at most, however many rows, buckets and refresh steps
 * repeat it.
 */
public class MatViewTransactionSymbolKeysTest extends AbstractCairoTest {
    private static final String LONG_NAME_PREFIX = "an_instrument_with_a_descriptive_name_of_more_than_sixty_chars_";

    @Test
    public void testBatchCommitDropsKeysOfPreviousTransaction() throws Exception {
        assertMemoryLeak(() -> {
            // Every hour makes a refresh step and a transaction, and all transactions share one WAL segment. Each
            // transaction numbers its new symbols from 0 in the order of arrival, so a key of an earlier transaction
            // names another symbol.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_STEP, 3_600_000_000L);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 2);
            createBase();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10:00.000000Z', 'A', 1),
                        ('2024-01-01T00:20:00.000000Z', 'B', 2),
                        ('2024-01-01T01:10:00.000000Z', 'C', 3),
                        ('2024-01-01T01:20:00.000000Z', 'A', 4),
                        ('2024-01-01T02:10:00.000000Z', 'B', 5),
                        ('2024-01-01T02:20:00.000000Z', 'D', 6),
                        ('2024-01-01T03:10:00.000000Z', 'D', 7),
                        ('2024-01-01T03:20:00.000000Z', 'C', 8)
                    """);
            createViewAndRefresh();

            Assert.assertEquals("2 symbols in each of 4 transactions", 8, getCache().getTextLookupCount());
            assertQuery("SELECT ts, sym, total FROM mv ORDER BY ts, sym").timestamp("ts").expectSize().noLeakCheck().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\tA\t1
                    2024-01-01T00:00:00.000000Z\tB\t2
                    2024-01-01T01:00:00.000000Z\tA\t4
                    2024-01-01T01:00:00.000000Z\tC\t3
                    2024-01-01T02:00:00.000000Z\tB\t5
                    2024-01-01T02:00:00.000000Z\tD\t6
                    2024-01-01T03:00:00.000000Z\tC\t8
                    2024-01-01T03:00:00.000000Z\tD\t7
                    """);
        });
    }

    @Test
    public void testBatchCommitFreesKeys() throws Exception {
        assertMemoryLeak(() -> {
            // Every hour makes a refresh step and a transaction. The query of the next step must not run next to keys
            // that no row can use any more.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_STEP, 3_600_000_000L);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 5);
            createBase();
            insertFourHoursOfFourSymbolsAndNull();
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h) PARTITION BY DAY");
            final IntList keyCounts = new IntList();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBatchCommittedForTesting(() -> keyCounts.add(getCache().getTransactionKeyCount(1)));
                drainMatViewQueue(job);
                drainWalQueue();
                Assert.assertEquals("3 batches, before the commit that ends the refresh", "[0,0,0]", keyCounts.toString());
                Assert.assertEquals("4 symbols in each of 4 transactions", 16, getCache().getTextLookupCount());

                // Two transactions of the base table with a day between them make two refresh intervals, and the refresh
                // commits at the gap.
                keyCounts.clear();
                setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1_000_000);
                execute("INSERT INTO base VALUES ('2024-01-01T00:55:00.000000Z', 'X', 1)");
                execute("INSERT INTO base VALUES ('2024-01-03T00:55:00.000000Z', 'X', 1)");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
                Assert.assertEquals("[0]", keyCounts.toString());
            }
            assertViewMatchesBase();
        });
    }

    @Test
    public void testConcurrentMemoryTrackerReclaimDuringTranslation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base1 (ts TIMESTAMP, sym1 SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE target1 (ts TIMESTAMP, sym1 SYMBOL CAPACITY 1_024, total LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base1
                    SELECT
                        timestamp_sequence('2024-01-02T00:00:00.000000Z', 1_000),
                        'a_' || (x % 300),
                        x
                    FROM long_sequence(1_200)
                    """);
            execute("""
                    INSERT INTO target1
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000),
                        'a_' || x,
                        x
                    FROM long_sequence(300)
                    """);

            execute("CREATE TABLE base2 (ts TIMESTAMP, sym1 SYMBOL CAPACITY 1_024, sym2 SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE target2 (ts TIMESTAMP, sym1 SYMBOL CAPACITY 1_024, sym2 SYMBOL CAPACITY 1_024, total LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base2
                    SELECT
                        timestamp_sequence('2024-01-02T00:00:00.000000Z', 1_000),
                        'a_' || (x % 300),
                        'b_' || ((x * 7) % 300),
                        x
                    FROM long_sequence(1_200)
                    """);
            execute("""
                    INSERT INTO target2
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000),
                        'a_' || x,
                        'b_' || x,
                        x
                    FROM long_sequence(300)
                    """);
            drainWalQueue();
            engine.releaseInactive();

            try (PerQueryMemoryTrackerProvider provider = new PerQueryMemoryTrackerProvider(configuration) {
                @Override
                protected long limitFor(SecurityContext securityContext, MemoryTrackerWorkload workload) {
                    return 6_144;
                }
            }) {
                // 1) Single-SYMBOL MODE_TRANSACTION_TRANSLATE -> MatViewSymbolTranslationCache.translateAndPut() lock path.
                assertConcurrentMemoryTrackerReclaim(
                        provider,
                        "SELECT ts, sym1, v AS total FROM base1",
                        "target1",
                        "SELECT ts, sym1, total FROM target1 WHERE ts >= '2024-01-02T00:00:00.000000Z'",
                        0L
                );
                // 2) Two-SYMBOL MODE_TRANSACTION_TRANSLATE -> MappedRecordToRowCopier.copy() batched lock path.
                assertConcurrentMemoryTrackerReclaim(
                        provider,
                        "SELECT ts, sym1, sym2, v AS total FROM base2",
                        "target2",
                        "SELECT ts, sym1, sym2, total FROM target2 WHERE ts >= '2024-01-02T00:00:00.000000Z'",
                        0L
                );
                // 3) Two-SYMBOL MODE_CACHED_TRANSLATE (evicting) -> translateAndPutSlow() lock path.
                execute("ALTER TABLE target2 DROP PARTITION LIST '2024-01-02'");
                drainWalQueue();
                assertConcurrentMemoryTrackerReclaim(
                        provider,
                        "SELECT ts, sym1, sym2, v AS total FROM base2",
                        "target2",
                        "SELECT ts, sym1, sym2, total FROM target2 WHERE ts >= '2024-01-02T00:00:00.000000Z'",
                        256 * 8L
                );
            }
        });
    }

    @Test
    public void testDisabledCacheResolvesEachSymbolOncePerRefresh() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 0);
            // The first refresh commits 20 rows and rolls the segment, so the later ones find committed symbols.
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);
            createBase();
            insertFourHoursOfFourSymbolsAndNull();
            createViewAndRefresh();
            final MatViewSymbolTranslationCache cache = getCache();
            Assert.assertEquals(4, cache.getTextLookupCount());

            for (int i = 0; i < 2; i++) {
                cache.resetStats();
                insertFourHoursOfFourSymbolsAndNull();
                drainWalAndMatViewQueues();
                Assert.assertEquals(4, cache.getTextLookupCount());
                Assert.assertEquals(0, cache.getHitCount());
                Assert.assertEquals(0, cache.getAllocatedBytes());
            }
            assertViewMatchesBase();
        });
    }

    @Test
    public void testEvictingCacheResolvesEachSymbolAtMostTwice() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 600);
            insertNumberedSymbols("target", 600);
            drainWalQueue();
            engine.releaseInactive();

            // The cache has 256 slots of 8 bytes for the 600 symbols, which the view holds already.
            final NativeMemoryBudget budget = new NativeMemoryBudget(Numbers.SIZE_1MB);
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(budget, 256 * 8L);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                Assert.assertEquals(600, walWriter.getSymbolCountWatermark(1));
                for (int i = 0; i < 10; i++) {
                    copyBaseToTarget(walWriter, cache);
                }
                Assert.assertEquals(6_000, cache.getHitCount() + cache.getMissCount());
                // A symbol costs a lookup when the transaction first reads it, and another one when the cache evicts
                // a key that entered it without evicting any.
                final long lookups = cache.getTextLookupCount();
                assertBetween(600, 1_200, lookups);
                // A key that the transaction holds does not evict another one.
                assertBetween(1, lookups, cache.getEvictionCount());
                walWriter.commit();
            }
            drainWalQueue();
            assertNumberedSymbolsInTarget(600, 11);
        });
    }

    @Test
    public void testFailedRefreshFreesKeys() throws Exception {
        assertMemoryLeak(() -> {
            // Every hour makes a refresh step with its own cursor.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_STEP, 3_600_000_000L);
            createBase();
            execute("CREATE MATERIALIZED VIEW mv REFRESH MANUAL AS (SELECT ts, sym, last(1.00m / v) AS total FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('2024-01-01T00:10:00.000000Z', 'A', 1), ('2024-01-01T01:10:00.000000Z', 'B', 0)");
            drainWalQueue();

            // The second step divides by zero. The view stays valid after a failed RANGE, so its cache stays open.
            execute("REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01' TO '2024-01-02'");
            drainWalAndMatViewQueues();
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv"));
            Assert.assertFalse(state.isInvalid());
            Assert.assertEquals("[-1]: '/' operation failed: Division by zero", state.getLastRefreshError());
            Assert.assertEquals("the first step resolves its symbol from the text", 1, getCache().getTextLookupCount());
            Assert.assertEquals("the failed refresh frees its keys", 0, getCache().getTransactionKeyCount(1));
        });
    }

    @Test
    public void testFirstRefreshResolvesEachSymbolOnceInManySteps() throws Exception {
        // Every hour makes a refresh step with its own cursor over the base table.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            assertFirstRefreshResolvesEachSymbolOnce();
        } finally {
            capture.stop();
        }
        capture.assertLoggedRE("refreshing materialized view \\[view=mv[^\\]]*iteratorStep=1\\]");
    }

    @Test
    public void testFirstRefreshResolvesEachSymbolOnceInOneStep() throws Exception {
        assertFirstRefreshResolvesEachSymbolOnce();
    }

    @Test
    public void testFullMapEnforcesExactMaxKeysOnSparseKeys() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            // Base keys > 8,191 exceed the initial 32-page table (32 * 256 = 8,192), so DirectIntIntPagedMap
            // stores them in its hash map with 0 pages allocated. That makes the exact maxKeys boundary observable.
            insertNumberedSymbols("base", 8_510);
            drainWalQueue();

            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0, 2);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v > 8_500", walWriter, cache);
                Assert.assertEquals(10, cache.getTextLookupCount());
                Assert.assertEquals(2, cache.getTransactionKeyCount(1));

                // Only the 2 cached keys skip text lookup; the remaining 8 resolve again.
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v > 8_500", walWriter, cache);
                Assert.assertEquals(10 + 8, cache.getTextLookupCount());
                Assert.assertEquals(2, cache.getTransactionKeyCount(1));
                walWriter.commit();
            }
            drainWalQueue();
            assertSqlCursors(
                    "SELECT ('sym_' || (8_500 + x))::VARCHAR AS sym, (8_500 + x) AS lo, (8_500 + x) AS hi, 2L AS c FROM long_sequence(10)",
                    "SELECT sym::VARCHAR AS sym, min(total) AS lo, max(total) AS hi, count() AS c FROM target ORDER BY lo"
            );
        });
    }

    @Test
    public void testFullMapStoresOnlyKeysThatCostNoMemory() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 300);
            drainWalQueue();

            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0, 2);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(300, cache.getTextLookupCount());
                // The map holds 2 keys when it stops taking memory. Their page has slots for the keys 0 to 255.
                Assert.assertEquals(256, cache.getTransactionKeyCount(1));
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals("keys 256 to 299 need another lookup", 300 + 44, cache.getTextLookupCount());
                walWriter.commit();

                // The limit applies to each transaction anew.
                cache.resetStats();
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(300, cache.getTextLookupCount());
                Assert.assertEquals(256, cache.getTransactionKeyCount(1));
                walWriter.commit();
            }
            drainWalQueue();
            assertNumberedSymbolsInTarget(300, 3);
        });
    }

    @Test
    public void testKeysFollowDictionaryOfNonWalTable() throws Exception {
        assertMemoryLeak(() -> {
            createTarget();
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 'A', 1), ('2024-01-01T00:00:01.000000Z', 'B', 2)");
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache();
                    WalWriter walWriter = getWalWriter("target")
            ) {
                copyBaseToTarget(walWriter, cache);
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(2, cache.getTextLookupCount());

                // More rows and symbols leave the known keys valid.
                execute("INSERT INTO base VALUES ('2024-01-01T00:00:02.000000Z', 'C', 3)");
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(3, cache.getTextLookupCount());

                // So does the removal of a partition.
                execute("INSERT INTO base VALUES ('2024-01-02T00:00:00.000000Z', 'A', 1)");
                execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(3, cache.getTextLookupCount());

                // The next three changes give the keys 0 and 1 to other symbols while the WAL transaction stays open.
                execute("TRUNCATE TABLE base");
                execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 'D', 4), ('2024-01-01T00:00:01.000000Z', 'A', 1)");
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(5, cache.getTextLookupCount());

                execute("DROP TABLE base");
                execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 'B', 2), ('2024-01-01T00:00:01.000000Z', 'E', 5)");
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(7, cache.getTextLookupCount());

                execute("ALTER TABLE base DROP COLUMN sym");
                execute("ALTER TABLE base ADD COLUMN sym SYMBOL");
                execute("INSERT INTO base (ts, sym, v) VALUES ('2024-01-01T00:00:02.000000Z', 'F', 6), ('2024-01-01T00:00:03.000000Z', 'B', 2)");
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE sym IS NOT NULL", walWriter, cache);
                Assert.assertEquals(9, cache.getTextLookupCount());

                // The table keeps its id but moves to another directory. The keys stay the same, and the cache
                // resolves them again, since it tells dictionaries apart by their location too.
                execute("RENAME TABLE base TO renamed");
                copyToTarget("SELECT ts, sym, v AS total FROM renamed WHERE sym IS NOT NULL", walWriter, cache);
                Assert.assertEquals(11, cache.getTextLookupCount());
                Assert.assertEquals(2, cache.getTransactionKeyCount(1));
                Assert.assertEquals("not a symbol column", 0, cache.getTransactionKeyCount(2));
                walWriter.commit();
            }
            drainWalQueue();
            assertQuery("SELECT sym, total, count() FROM target ORDER BY sym").expectSize().noLeakCheck().returns("""
                    sym\ttotal\tcount
                    A\t1\t5
                    B\t2\t7
                    C\t3\t2
                    D\t4\t1
                    E\t5\t1
                    F\t6\t2
                    """);
        });
    }

    @Test
    public void testKeysOfAnotherWriterDoNotApply() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 'A', 1), ('2024-01-01T00:00:01.000000Z', 'B', 2)");
            drainWalQueue();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache();
                    WalWriter writer1 = getWalWriter("target");
                    WalWriter writer2 = getWalWriter("target")
            ) {
                Assert.assertEquals(writer1.getLocalSymbolEpoch(), writer2.getLocalSymbolEpoch());
                // The local key of A is 0 in writer1 and 1 in writer2.
                final TableWriter.Row row = writer2.newRow(0);
                row.putSym(1, "Z");
                row.putLong(2, 26);
                row.append();
                copyBaseToTarget(writer1, cache);
                copyBaseToTarget(writer2, cache);
                Assert.assertEquals(4, cache.getTextLookupCount());
                writer1.commit();
                writer2.commit();
            }
            drainWalQueue();
            assertQuery("SELECT sym, total, count() FROM target ORDER BY sym").expectSize().noLeakCheck().returns("""
                    sym\ttotal\tcount
                    A\t1\t2
                    B\t2\t2
                    Z\t26\t1
                    """);
        });
    }

    @Test
    public void testKeysSurviveRollback() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 3);
            drainWalQueue();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache();
                    WalWriter walWriter = getWalWriter("target")
            ) {
                // A refresh rolls back when a step returns too many rows, and repeats it in smaller steps.
                copyBaseToTarget(walWriter, cache);
                walWriter.rollback();
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(3, cache.getTextLookupCount());
                walWriter.commit();
            }
            drainWalQueue();
            assertNumberedSymbolsInTarget(3, 1);
        });
    }

    @Test
    public void testMemoryDoesNotGrowWithTransactions() throws Exception {
        assertMemoryLeak(() -> {
            final int symbolsPerTransaction = 1_024;
            createBase();
            createTarget();
            insertNumberedSymbols("base", 10 * symbolsPerTransaction);
            drainWalQueue();
            final long[] keyBytes = new long[2];
            for (int i = 0; i < 2; i++) {
                final int transactionCount = i == 0 ? 1 : 10;
                try (
                        MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                        WalWriter walWriter = getWalWriter("target")
                ) {
                    // No transaction reads the symbols of another one.
                    for (int t = 0; t < transactionCount; t++) {
                        final int lo = t * symbolsPerTransaction;
                        copyToTarget(
                                "SELECT ts, sym, v AS total FROM base WHERE v > " + lo + " AND v <= " + (lo + symbolsPerTransaction),
                                walWriter,
                                cache
                        );
                        Assert.assertEquals(symbolsPerTransaction, cache.getTransactionKeyCount(1));
                        walWriter.commit();
                    }
                    final long usedBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE);
                    cache.close();
                    keyBytes[i] = usedBytes - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE);
                }
            }
            // The keys take 4 bytes each. Larger ones need a larger page table, and a few of them a hash map.
            assertBetween(4 * symbolsPerTransaction, 6 * symbolsPerTransaction, keyBytes[0]);
            assertBetween(4 * symbolsPerTransaction, 6 * symbolsPerTransaction, keyBytes[1]);
        });
    }

    @Test
    public void testMemoryTrackerCapsAndReclaimsTransactionKeys() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 600);
            insertNumberedSymbols("target", 600);
            drainWalQueue();
            engine.releaseInactive();

            // 1) Direct MemoryTracker cap + Reclaimer: TransactionKeys charges the tracker, stops growing
            // gracefully when the tracker's limit is reached, and frees all of its memory when a mandatory
            // allocation triggers MemoryTracker.reclaim().
            try (PerQueryMemoryTrackerProvider provider = new PerQueryMemoryTrackerProvider(configuration) {
                @Override
                protected long limitFor(SecurityContext securityContext, MemoryTrackerWorkload workload) {
                    return 4_096;
                }
            }) {
                final NativeMemoryBudget budget = new NativeMemoryBudget(Numbers.SIZE_1MB);
                try (
                        MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(budget, 256 * 8L);
                        WalWriter walWriter = getWalWriter("target");
                        MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.MAT_VIEW_REFRESH)
                ) {
                    final long symCacheBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE);
                    // Evicting cache with 256 slots for 600 symbols populates TransactionKeys under tracker.
                    copyToTarget("SELECT ts, sym, v AS total FROM base", walWriter, cache, Integer.MAX_VALUE, tracker);
                    Assert.assertEquals(1, tracker.getReclaimerCount());
                    Assert.assertTrue("expected TransactionKeys to charge MemoryTracker", tracker.getUsed() > 0);
                    Assert.assertTrue("expected TransactionKeys to respect tracker limit", tracker.getUsed() <= 4_096);
                    Assert.assertTrue(cache.getTransactionKeyCount(1) > 0);

                    // A mandatory allocation near the limit must reclaim TransactionKeys instead of failing OOM.
                    final long mandatoryPtr = Unsafe.malloc(3_584, MemoryTag.NATIVE_DEFAULT, tracker);
                    try {
                        Assert.assertEquals("reclaimer must free TransactionKeys", 0, cache.getTransactionKeyCount(1));
                        Assert.assertEquals(
                                "only ColumnCache should remain in NATIVE_SYMBOL_CACHE",
                                symCacheBefore + cache.getAllocatedBytes(),
                                Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE)
                        );
                        Assert.assertEquals(3_584, tracker.getUsed());
                        Assert.assertEquals("reclaimer unregisters itself after reclaiming", 0, tracker.getReclaimerCount());

                        // Subsequent copy in the same transaction must not re-allocate TransactionKeys.
                        copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v <= 10", walWriter, cache, Integer.MAX_VALUE, tracker);
                        Assert.assertEquals(0, cache.getTransactionKeyCount(1));
                        Assert.assertEquals(3_584, tracker.getUsed());
                    } finally {
                        Unsafe.free(mandatoryPtr, 3_584, MemoryTag.NATIVE_DEFAULT, tracker);
                    }

                    // Closing the cache unregisters the reclaimer and leaves tracker clean for recycling.
                    cache.close();
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, tracker.getReclaimerCount());
                    walWriter.rollback();
                }

                // Also exercise MODE_TRANSACTION_TRANSLATE (disabled column cache) under the MemoryTracker
                // and verify switching to a non-translated copier releases transaction keys.
                try (
                        MatViewSymbolTranslationCache disabledCache = new MatViewSymbolTranslationCache(null, 0);
                        WalWriter walWriter = getWalWriter("target");
                        MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 2, MemoryTrackerWorkload.MAT_VIEW_REFRESH)
                ) {
                    copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v <= 300", walWriter, disabledCache, Integer.MAX_VALUE, tracker);
                    Assert.assertEquals(1, tracker.getReclaimerCount());
                    Assert.assertTrue(tracker.getUsed() > 0);
                    Assert.assertTrue(tracker.getUsed() <= 4_096);
                    Assert.assertTrue(disabledCache.getTransactionKeyCount(1) > 0);

                    // A copier with no translated SYMBOL columns must release TransactionKeys and unregister reclaimer.
                    try (
                            SqlCompiler compiler = engine.getSqlCompiler();
                            RecordCursorFactory factory = compiler.compile("SELECT ts, v AS total FROM base WHERE v <= 1", sqlExecutionContext).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        Assert.assertTrue(cursor.hasNext());
                        final RecordToRowCopier noSymCopier = MatViewColumnMapping.newRecordToRowCopier(
                                compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
                        );
                        MatViewColumnMapping.prepareSymbolTranslation(noSymCopier, cursor, walWriter, disabledCache, tracker);
                    }
                    Assert.assertEquals(0, disabledCache.getTransactionKeyCount(1));
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, tracker.getReclaimerCount());
                    walWriter.rollback();
                }

                // Re-acquiring from the pool runs PerQueryMemoryTracker.init()'s assert getUsed() == 0.
                try (MemoryTracker recycled = provider.acquire(AllowAllSecurityContext.INSTANCE, 3, MemoryTrackerWorkload.MAT_VIEW_REFRESH)) {
                    Assert.assertEquals(0, recycled.getUsed());
                    Assert.assertEquals(0, recycled.getReclaimerCount());
                }
            }

            // 2) End-to-end MatViewRefreshJob wiring: 16,000 sparse symbols (stride 5 -> 51 keys/page < 64, so
            // DirectIntIntPagedMap stores them in DirectIntIntHashMap needing 384 KiB transiently while rehashing
            // past 8,192 keys) across 16 hours, repeated in the next 16 hours, while each 1-hour GROUP BY step has
            // only 1,000 groups. With limit=0, TransactionKeys holds all 16,000 keys (16,000 text lookups). With
            // limit=320 KiB, MatViewRefreshJob's MemoryTracker caps/reclaims TransactionKeys (lookups > 16,000)
            // while keeping the refresh succeeding with exact results.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 0);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_STEP, 3_600_000_000L);
            execute("""
                    CREATE TABLE base_mt (ts TIMESTAMP, sym SYMBOL CAPACITY 131_072, v LONG)
                    TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            // Seed 80,000 symbols on Day 1 so stride-5 keys on Day 2 stay sparse in DirectIntIntPagedMap.
            execute("""
                    INSERT INTO base_mt
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000),
                        's_' || x,
                        x
                    FROM long_sequence(80_000)
                    """);
            // Day 2: Hours 0..15 hold 1,000 distinct sparse symbols each (16,000 total); Hours 16..31 repeat them.
            execute("""
                    INSERT INTO base_mt
                    SELECT
                        ('2024-01-02T00:00:00.000000Z'::timestamp + ((x - 1) / 1_000) * 3_600_000_000L + ((x - 1) % 1_000) * 1_000L),
                        's_' || (((((x - 1) % 16_000) + 1) * 5)),
                        x
                    FROM long_sequence(32_000)
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv_mt REFRESH MANUAL AS (SELECT ts, sym, sum(v) AS total FROM base_mt SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final MatViewState mtState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv_mt"));
            Assert.assertNotNull(mtState);
            final MatViewSymbolTranslationCache mtCache = mtState.getSymbolTranslationCacheForTesting();

            // Warmup refresh sets hasRepeats=true so the next transactions start with isEveryKeyTaken=true.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 0);
            execute("REFRESH MATERIALIZED VIEW mv_mt RANGE FROM '2024-01-02' TO '2024-01-04'");
            drainWalAndMatViewQueues();

            // Unlimited refresh: TransactionKeys holds all 16,000 sparse keys, resolving each symbol exactly once.
            mtCache.resetStats();
            execute("REFRESH MATERIALIZED VIEW mv_mt RANGE FROM '2024-01-02' TO '2024-01-04'");
            drainWalAndMatViewQueues();
            Assert.assertFalse(mtState.isInvalid());
            Assert.assertNull(mtState.getLastRefreshError());
            Assert.assertEquals(0, mtCache.getTransactionKeyCount(1));
            Assert.assertEquals(16_000, mtCache.getTextLookupCount());

            // 320 KiB per-refresh limit: growing DirectIntIntHashMap past 8,192 sparse keys needs 384 KiB
            // transiently (128 KiB + 256 KiB), so MatViewRefreshJob's MemoryTracker caps/reclaims TransactionKeys
            // before it can hold all 16,000 sparse keys, raising text lookups above 16,000 while keeping every
            // 1,000-group 1-hour step succeeding.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 320L * 1_024);
            mtCache.resetStats();
            execute("REFRESH MATERIALIZED VIEW mv_mt RANGE FROM '2024-01-02' TO '2024-01-04'");
            drainWalAndMatViewQueues();
            Assert.assertFalse(mtState.isInvalid());
            Assert.assertNull(mtState.getLastRefreshError());
            Assert.assertEquals(0, mtCache.getTransactionKeyCount(1));
            Assert.assertTrue(
                    "expected 320 KiB MemoryTracker limit to cap/reclaim TransactionKeys, got " + mtCache.getTextLookupCount(),
                    mtCache.getTextLookupCount() > 16_000
            );
            assertSqlCursors(
                    "SELECT ts, sym, sum(v) AS total FROM base_mt SAMPLE BY 1h ORDER BY ts, sym",
                    "SELECT ts, sym, total FROM mv_mt ORDER BY ts, sym"
            );
        });
    }

    @Test
    public void testMemoryTrackerReclaimPreventsSubsequentUnreclaimableReArm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_rearm (ts TIMESTAMP, sym1 SYMBOL CAPACITY 1_024, sym2 SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE target_rearm (ts TIMESTAMP, sym1 SYMBOL CAPACITY 1_024, sym2 SYMBOL CAPACITY 1_024, total LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_rearm
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000),
                        'a_' || x,
                        'b_' || x,
                        x
                    FROM long_sequence(300)
                    """);
            drainWalQueue();
            engine.releaseInactive();

            try (PerQueryMemoryTrackerProvider provider = new PerQueryMemoryTrackerProvider(configuration) {
                @Override
                protected long limitFor(SecurityContext securityContext, MemoryTrackerWorkload workload) {
                    return 8_192;
                }
            }) {
                // 1) After reclaimTransactionKeys() runs on a bounded MemoryTracker, preparing another SYMBOL column
                // or re-preparing after a dictionary version change (e.g., TRUNCATE on a joined table between steps)
                // on the same MemoryTracker must keep TransactionKeys reclaimed rather than allocating unreclaimable
                // memory.
                try (
                        MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                        WalWriter walWriter = getWalWriter("target_rearm");
                        MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.MAT_VIEW_REFRESH)
                ) {
                    copyToTarget("SELECT ts, sym1, NULL::SYMBOL AS sym2, v AS total FROM base_rearm", walWriter, cache, Integer.MAX_VALUE, tracker);
                    Assert.assertEquals(300, cache.getTransactionKeyCount(1));
                    Assert.assertEquals(0, cache.getTransactionKeyCount(2));
                    Assert.assertEquals(1, tracker.getReclaimerCount());
                    Assert.assertTrue(tracker.getUsed() > 0);

                    // Force MemoryTracker.reclaim() via a mandatory allocation near the limit.
                    final long mandatoryBytes = 7_168;
                    final long ptr = Unsafe.malloc(mandatoryBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                    try {
                        Assert.assertEquals(0, cache.getTransactionKeyCount(1));
                        Assert.assertEquals(0, tracker.getReclaimerCount());
                        Assert.assertEquals(mandatoryBytes, tracker.getUsed());
                    } finally {
                        Unsafe.free(ptr, mandatoryBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                    }
                    Assert.assertEquals(0, tracker.getUsed());

                    // Preparing a previously unprepared second SYMBOL column on the same tracker must not re-arm it.
                    copyToTarget("SELECT ts, sym1, sym2, v AS total FROM base_rearm", walWriter, cache, Integer.MAX_VALUE, tracker);
                    Assert.assertEquals(0, cache.getTransactionKeyCount(1));
                    Assert.assertEquals(0, cache.getTransactionKeyCount(2));
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, tracker.getReclaimerCount());

                    // Advancing dataVersion (TRUNCATE + INSERT) so DictionaryIdentity changes between uncommitted steps
                    // on the same MemoryTracker must likewise keep TransactionKeys reclaimed.
                    execute("TRUNCATE TABLE base_rearm");
                    execute("""
                            INSERT INTO base_rearm
                            SELECT
                                timestamp_sequence('2024-01-02T00:00:00.000000Z', 1_000),
                                'c_' || x,
                                'd_' || x,
                                x
                            FROM long_sequence(300)
                            """);
                    drainWalQueue();
                    copyToTarget("SELECT ts, sym1, sym2, v AS total FROM base_rearm", walWriter, cache, Integer.MAX_VALUE, tracker);
                    Assert.assertEquals(0, cache.getTransactionKeyCount(1));
                    Assert.assertEquals(0, cache.getTransactionKeyCount(2));
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, tracker.getReclaimerCount());

                    // A subsequent mandatory allocation near the limit succeeds without OOM.
                    final long ptr2 = Unsafe.malloc(mandatoryBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                    Unsafe.free(ptr2, mandatoryBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                    walWriter.rollback();
                }

                // 2) Rapid prepare/close cycling under concurrent reclamation must never leak a reclaimer into a
                // pooled PerQueryMemoryTracker across close/acquire reuse.
                try (
                        MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                        WalWriter walWriter = getWalWriter("target_rearm");
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile("SELECT ts, sym1, sym2, v AS total FROM base_rearm WHERE v = 1", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
                    );
                    try (MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 2, MemoryTrackerWorkload.MAT_VIEW_REFRESH)) {
                        final CyclicBarrier startBarrier = new CyclicBarrier(2);
                        final CountDownLatch doneLatch = new CountDownLatch(1);
                        final AtomicBoolean isDone = new AtomicBoolean();
                        final AtomicInteger reclaimAttempts = new AtomicInteger();
                        final AtomicReference<Throwable> workerError = new AtomicReference<>();
                        // Exceeds the 8,192-byte tracker limit so every attempt triggers MemoryTracker.reclaim().
                        final long overLimitBytes = 9_216;

                        final Thread reclaimerThread = new Thread(() -> {
                            try {
                                startBarrier.await(10, TimeUnit.SECONDS);
                                while (!isDone.get()) {
                                    long ptr = 0;
                                    try {
                                        ptr = Unsafe.malloc(overLimitBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                                    } catch (CairoException e) {
                                        if (!CairoException.isCairoOomError(e)) {
                                            throw e;
                                        }
                                        reclaimAttempts.incrementAndGet();
                                    } finally {
                                        if (ptr != 0) {
                                            Unsafe.free(ptr, overLimitBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                                        }
                                    }
                                }
                            } catch (Throwable th) {
                                workerError.compareAndSet(null, th);
                            } finally {
                                doneLatch.countDown();
                            }
                        });
                        reclaimerThread.start();
                        try {
                            startBarrier.await(10, TimeUnit.SECONDS);
                            for (int iter = 0; iter < 10_000; iter++) {
                                MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache, tracker);
                                MatViewColumnMapping.resetSymbolTranslation(copier);
                                cache.close();
                                Assert.assertEquals(0, tracker.getReclaimerCount());
                            }
                        } finally {
                            isDone.set(true);
                            Assert.assertTrue("reclaimer thread did not finish", doneLatch.await(10, TimeUnit.SECONDS));
                        }
                        if (workerError.get() != null) {
                            throw new AssertionError("worker thread failed", workerError.get());
                        }
                        Assert.assertTrue("expected concurrent reclaim attempts", reclaimAttempts.get() > 0);
                        Assert.assertEquals(0, tracker.getUsed());
                        Assert.assertEquals(0, tracker.getReclaimerCount());
                    }
                    try (MemoryTracker recycled = provider.acquire(AllowAllSecurityContext.INSTANCE, 3, MemoryTrackerWorkload.QUERY)) {
                        Assert.assertEquals(0, recycled.getUsed());
                        Assert.assertEquals(0, recycled.getReclaimerCount());
                    }
                }
            }
        });
    }

    @Test
    public void testMultiSymbolBatchedTransactionTranslateUnderMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 4L * Numbers.SIZE_1MB);
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);
            execute("CREATE TABLE base_ms (ts TIMESTAMP, sym1 SYMBOL, sym2 SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_ms VALUES
                        ('2024-01-01T00:00:00.000000Z', 'a1', 'b1', 1),
                        ('2024-01-01T00:10:00.000000Z', 'a2', 'b2', 2),
                        ('2024-01-01T00:20:00.000000Z', NULL, 'b1', 3),
                        ('2024-01-01T00:30:00.000000Z', 'a1', NULL, 4),
                        ('2024-01-01T00:40:00.000000Z', NULL, NULL, 5),
                        ('2024-01-01T01:00:00.000000Z', 'a1', 'b1', 6),
                        ('2024-01-01T01:10:00.000000Z', 'a2', 'b2', 7),
                        ('2024-01-01T01:20:00.000000Z', NULL, 'b1', 8),
                        ('2024-01-01T01:30:00.000000Z', 'a1', NULL, 9),
                        ('2024-01-01T01:40:00.000000Z', NULL, NULL, 10)
                    """);
            drainWalQueue();

            // 1) Initial refresh with 2 static SYMBOL columns + NULLs exercises copySymbolTransactionTranslateUnlocked.
            execute("""
                    CREATE MATERIALIZED VIEW mv_ms REFRESH MANUAL AS (
                        SELECT ts, sym1, sym2, sum(v) AS total FROM base_ms SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            final MatViewState msState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv_ms"));
            Assert.assertNotNull(msState);
            Assert.assertFalse(msState.isInvalid());
            Assert.assertNull(msState.getLastRefreshError());
            final MatViewSymbolTranslationCache msCache = msState.getSymbolTranslationCacheForTesting();
            // Exactly 4 text lookups (a1, a2, b1, b2): NULLs must bypass translateAndPutUnlocked.
            Assert.assertEquals(4, msCache.getTextLookupCount());
            assertSqlCursors(
                    "SELECT ts, sym1, sym2, sum(v) AS total FROM base_ms SAMPLE BY 1h ORDER BY ts, sym1, sym2",
                    "SELECT ts, sym1, sym2, total FROM mv_ms ORDER BY ts, sym1, sym2"
            );

            // 2) Warm refresh with committed symbols uses MODE_CACHED_TRANSLATE (not batched MODE_TRANSACTION_TRANSLATE).
            execute("""
                    INSERT INTO base_ms VALUES
                        ('2024-01-01T02:00:00.000000Z', 'a1', 'b1', 11),
                        ('2024-01-01T02:10:00.000000Z', 'a2', 'b2', 12),
                        ('2024-01-01T02:20:00.000000Z', NULL, 'b1', 13),
                        ('2024-01-01T02:30:00.000000Z', 'a1', NULL, 14)
                    """);
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv_ms RANGE FROM '2024-01-01T02:00:00.000000Z' TO '2024-01-01T03:00:00.000000Z'");
            drainWalAndMatViewQueues();
            msCache.resetStats();
            execute("REFRESH MATERIALIZED VIEW mv_ms RANGE FROM '2024-01-01T02:00:00.000000Z' TO '2024-01-01T03:00:00.000000Z'");
            drainWalAndMatViewQueues();
            Assert.assertFalse(msState.isInvalid());
            Assert.assertEquals(6, msCache.getHitCount());
            Assert.assertEquals(0, msCache.getTextLookupCount());
            assertSqlCursors(
                    "SELECT ts, sym1, sym2, sum(v) AS total FROM base_ms SAMPLE BY 1h ORDER BY ts, sym1, sym2",
                    "SELECT ts, sym1, sym2, total FROM mv_ms ORDER BY ts, sym1, sym2"
            );

            // 3) Mixed static SYMBOL (sym1) + fallback-text SYMBOL (first(sym2)) must disable batched unlocked mode.
            execute("""
                    CREATE MATERIALIZED VIEW mv_mixed REFRESH MANUAL AS (
                        SELECT ts, sym1, first(sym2) AS sym2, sum(v) AS total FROM base_ms SAMPLE BY 1h
                    ) PARTITION BY DAY
                    """);
            drainWalAndMatViewQueues();
            final MatViewState mixedState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv_mixed"));
            Assert.assertNotNull(mixedState);
            Assert.assertFalse(mixedState.isInvalid());
            Assert.assertNull(mixedState.getLastRefreshError());
            assertSqlCursors(
                    "SELECT ts, sym1, first(sym2) AS sym2, sum(v) AS total FROM base_ms SAMPLE BY 1h ORDER BY ts, sym1",
                    "SELECT ts, sym1, sym2, total FROM mv_mixed ORDER BY ts, sym1"
            );
        });
    }

    @Test
    public void testNewSymbolInWarmCacheResolvesOnce() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 4);
            createBase();
            insertFourHoursOfFourSymbolsAndNull();
            createViewAndRefresh();
            insertFourHoursOfFourSymbolsAndNull();
            drainWalAndMatViewQueues();
            final MatViewSymbolTranslationCache cache = getCache();
            Assert.assertEquals(4, cache.getCachedSymbolCount(1));

            cache.resetStats();
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:50:00.000000Z', 'NEW', 1),
                        ('2024-01-01T01:50:00.000000Z', 'NEW', 2),
                        ('2024-01-01T02:50:00.000000Z', 'NEW', 3),
                        ('2024-01-01T03:50:00.000000Z', 'NEW', 4)
                    """);
            drainWalAndMatViewQueues();
            Assert.assertEquals("4 known symbols in 4 hours", 16, cache.getHitCount());
            Assert.assertEquals("the new symbol in 4 hours", 4, cache.getMissCount());
            Assert.assertEquals(1, cache.getTextLookupCount());
            assertViewMatchesBase();
        });
    }

    @Test
    public void testNewSymbolsSearchNoBucket() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 600);
            insertNumberedSymbols("target", 300);
            drainWalQueue();
            engine.releaseInactive();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache();
                    WalWriter walWriter = getWalWriter("target")
            ) {
                Assert.assertEquals(300, walWriter.getSymbolCountWatermark(1));
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v <= 300 AND v != 100", walWriter, cache);
                Assert.assertEquals(299, cache.getCachedSymbolCount(1));

                // The symbols that the view does not hold yet are newer than all cached ones.
                cache.resetStats();
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v > 300", walWriter, cache);
                Assert.assertEquals(300, cache.getMissCount());
                Assert.assertEquals(0, cache.getBucketMissCount(1));

                // An older symbol can be in the cache, so it takes a search.
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v <= 300", walWriter, cache);
                Assert.assertEquals(299, cache.getHitCount());
                Assert.assertEquals(301, cache.getMissCount());
                Assert.assertEquals(1, cache.getBucketMissCount(1));
                Assert.assertEquals(300, cache.getCachedSymbolCount(1));
                walWriter.commit();
            }
            drainWalQueue();
            assertQuery("SELECT count(), count_distinct(sym) AS symbols, sum(total) AS total FROM target WHERE sym = 'sym_' || total")
                    .expectSize().noRandomAccess().noLeakCheck().returns("""
                            count\tsymbols\ttotal
                            1199\t600\t270500
                            """);
        });
    }

    @Test
    public void testNonPositiveMaxTransactionKeysAllocatesNoMemory() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 8_600);
            drainWalQueue();

            for (int maxKeys : new int[]{0, -1}) {
                for (String sql : new String[]{
                        "SELECT ts, sym, v AS total FROM base WHERE v <= 300",
                        "SELECT ts, sym, v AS total FROM base WHERE v > 8_500"
                }) {
                    final int expectedRows = sql.contains("<= 300") ? 300 : 100;
                    try (
                            MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0, maxKeys);
                            WalWriter walWriter = getWalWriter("target")
                    ) {
                        final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE);
                        copyToTarget(sql, walWriter, cache);
                        Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE));
                        Assert.assertEquals(0, cache.getTransactionKeyCount(1));
                        Assert.assertEquals(expectedRows, cache.getTextLookupCount());

                        copyToTarget(sql, walWriter, cache);
                        Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE));
                        Assert.assertEquals(0, cache.getTransactionKeyCount(1));
                        Assert.assertEquals(2L * expectedRows, cache.getTextLookupCount());
                        walWriter.rollback();
                    }
                }
            }
        });
    }

    @Test
    public void testOomRetryReleasesTransactionKeys() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_STEP, 3L * 3_600_000_000L);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_SYMBOL_TRANSLATION_CACHE_COLUMN_MAX_SIZE, 2_048);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 10_000_000L);
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 32_768, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Day 1 commits 10,000 symbols to the view so Day 2 runs in MODE_CACHED_TRANSLATE with an evicting cache.
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000),
                        'sym_' || x,
                        x
                    FROM long_sequence(10_000)
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv REFRESH MANUAL AS (SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            // Day 2 spans 6 hours (2 steps at naturalStep = 3): step 1 (Hours 0-2, 500 repeating symbols) populates
            // TransactionKeys, and step 2 (Hours 3-5, 10,000 symbols per hour = 30,000 groups) hits the global RSS
            // limit, forcing step reduction and retry.
            execute("""
                    INSERT INTO base
                    SELECT ('2024-01-02T00:00:00.000000Z'::timestamp + x * 1_000), 'sym_' || ((x % 500) + 1), x FROM long_sequence(500)
                    UNION ALL
                    SELECT ('2024-01-02T01:00:00.000000Z'::timestamp + x * 1_000), 'sym_' || ((x % 500) + 1), x FROM long_sequence(500)
                    UNION ALL
                    SELECT ('2024-01-02T02:00:00.000000Z'::timestamp + x * 1_000), 'sym_' || ((x % 500) + 1), x FROM long_sequence(500)
                    UNION ALL
                    SELECT ('2024-01-02T03:00:00.000000Z'::timestamp + x * 1_000), 'sym_' || x, x FROM long_sequence(10_000)
                    UNION ALL
                    SELECT ('2024-01-02T04:00:00.000000Z'::timestamp + x * 1_000), 'sym_' || x, x FROM long_sequence(10_000)
                    UNION ALL
                    SELECT ('2024-01-02T05:00:00.000000Z'::timestamp + x * 1_000), 'sym_' || x, x FROM long_sequence(10_000)
                    """);
            drainWalQueue();
            getCache().resetStats();

            final IntList txKeyCountsBeforeCompile = new IntList();
            final long[] textLookupsAtRetry = new long[1];
            final long savedRssLimit = Unsafe.getRssMemLimit();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBeforeCompileForTesting(() -> {
                    // REFRESH FULL already cached the factory, so onBeforeCompile fires only on the OOM retry.
                    textLookupsAtRetry[0] = getCache().getTextLookupCount();
                    txKeyCountsBeforeCompile.add(getCache().getTransactionKeyCount(1));
                    Unsafe.setRssMemLimit(savedRssLimit);
                });
                execute("REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-02' TO '2024-01-03'");
                // Fits step 1 (1,500 groups) and populates TransactionKeys, then fails step 2 (30,000 groups).
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + Numbers.SIZE_1MB);
                drainMatViewQueue(job);
            } finally {
                Unsafe.setRssMemLimit(savedRssLimit);
            }
            drainWalQueue();

            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv"));
            Assert.assertNotNull(state);
            Assert.assertFalse(state.isInvalid());
            Assert.assertNull(state.getLastRefreshError());
            Assert.assertEquals("expected OOM retry recompile", 1, txKeyCountsBeforeCompile.size());
            Assert.assertTrue("step 1 must have populated TransactionKeys before step 2 OOM", textLookupsAtRetry[0] >= 500);
            Assert.assertEquals("OOM retry must release TransactionKeys before recompiling", 0, txKeyCountsBeforeCompile.getQuick(0));
            Assert.assertEquals(0, getCache().getTransactionKeyCount(1));
            assertSqlCursors(
                    "SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h ORDER BY ts, sym",
                    "SELECT ts, sym, total FROM mv ORDER BY ts, sym"
            );
        });
    }

    @Test
    public void testOutOfMemoryFallsBackToSymbolText() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 300);
            drainWalQueue();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                // Give the writer the memory that it needs for the symbols and the rows.
                copyBaseToTarget(walWriter, cache);
                walWriter.rollback();
                cache.close();

                // 1) No memory to open the map.
                cache.resetStats();
                copyBaseToTargetWithoutMemoryFrom(0, walWriter, cache);
                Assert.assertEquals(300, cache.getTextLookupCount());
                Assert.assertEquals(0, cache.getTransactionKeyCount(1));
                walWriter.rollback();
                cache.close();

                // 2) No memory for the second page of keys: the map keeps the keys 0 to 255.
                cache.resetStats();
                copyBaseToTargetWithoutMemoryFrom(1, walWriter, cache);
                Assert.assertEquals(256, cache.getTransactionKeyCount(1));
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(300 + 44, cache.getTextLookupCount());
                Assert.assertEquals("the map must not allocate again in this transaction", 256, cache.getTransactionKeyCount(1));
                walWriter.commit();

                // 3) The next transaction allocates again.
                cache.resetStats();
                copyBaseToTarget(walWriter, cache);
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(300, cache.getTextLookupCount());
                Assert.assertEquals(300, cache.getTransactionKeyCount(1));
                walWriter.commit();
            }
            drainWalQueue();
            assertNumberedSymbolsInTarget(300, 4);
        });
    }

    @Test
    public void testRepeatsAmongLaterSymbolsAreNoticed() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 5_000);
            drainWalQueue();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                // The map takes the first 1,024 keys, and a sample of the others until it sees one of them again.
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v <= 1_024", walWriter, cache);
                for (int i = 0; i < 5; i++) {
                    copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v > 1_024", walWriter, cache);
                }
                final long lookups = cache.getTextLookupCount();
                assertBetween(5_000, 1_024 + 2 * 3_976, lookups);
                for (int i = 0; i < 4; i++) {
                    copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v <= 1_024", walWriter, cache);
                }
                Assert.assertEquals(lookups, cache.getTextLookupCount());
                walWriter.commit();
            }
            drainWalQueue();
            assertNumberedSymbolsInTarget(5_000, 5);
        });
    }

    @Test
    public void testRepeatsOutsideOfSampleAreNoticed() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 5_000);
            drainWalQueue();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(5_000, cache.getTextLookupCount());
                // Five symbols repeat, and none of them is in the sample.
                for (int i = 0; i < 200; i++) {
                    copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v >= 2 AND v <= 6", walWriter, cache);
                }
                assertBetween(5_000, 5_000 + 32, cache.getTextLookupCount());
                walWriter.commit();
            }
            drainWalQueue();
            assertSqlCursors(
                    "SELECT ('sym_' || x)::VARCHAR AS sym, x AS lo, x AS hi, CASE WHEN x >= 2 AND x <= 6 THEN 201L ELSE 1L END AS c FROM long_sequence(5_000)",
                    "SELECT sym::VARCHAR AS sym, min(total) AS lo, max(total) AS hi, count() AS c FROM target ORDER BY lo"
            );
        });
    }

    @Test
    public void testResourceGroupMemoryTrackerPublishesOnPrepareResetAndRelease() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 4_096, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            createTarget();
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000),
                        's_' || x,
                        x
                    FROM long_sequence(1_500)
                    """);
            drainWalQueue();

            final long limit = 64L * Numbers.SIZE_1MB;
            final long groupBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final long processBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            final ResourceMemoryTestTracker tracker = new ResourceMemoryTestTracker();
            boolean isResourceMemoryConfigured = false;
            long baselinePtr = 0;
            long baselineSize = 0;
            try {
                tracker.setLimit(limit);
                tracker.bindResourceMemory(groupBlock, processBlock);
                isResourceMemoryConfigured = true;

                try (
                        MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                        WalWriter walWriter = getWalWriter("target");
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile("SELECT ts, sym, v AS total FROM base", sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                            compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
                    );

                    // 1) Populate TransactionKeys (< 64 KiB threshold) and verify TransactionKeys.prepare()
                    // publishes the owner carrier's Resource Group credit when base dictionary identity changes.
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache, tracker);
                        try {
                            while (cursor.hasNext()) {
                                final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                                copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                                row.append();
                            }
                        } finally {
                            MatViewColumnMapping.resetSymbolTranslation(copier);
                        }
                    }
                    MemoryTracker.publishResourceMemoryCurrentThread();
                    final long txKeysBytes = tracker.getUsed();
                    Assert.assertTrue("expected TransactionKeys to allocate below 64 KiB threshold", txKeysBytes > 0 && txKeysBytes < 65_536);

                    // Reserve baseline memory so a worker allocation of requestBytes (>= 64 KiB Resource Group threshold)
                    // forces enforced limit checking and requires txKeysBytes to be published.
                    final long headroomBeforeFree = 65_536;
                    final long requestBytes = headroomBeforeFree + txKeysBytes - 512;
                    baselineSize = limit - txKeysBytes - headroomBeforeFree;
                    baselinePtr = Unsafe.malloc(baselineSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    MemoryTracker.publishResourceMemoryCurrentThread();
                    Assert.assertEquals(limit - headroomBeforeFree, tracker.getUsed());

                    // Truncating non-WAL base changes dataVersion without changing metadataVersion.
                    execute("TRUNCATE TABLE base");
                    execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 'fresh_0', 1)");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache, tracker);
                        MatViewColumnMapping.resetSymbolTranslation(copier);
                    }
                    // Freed TransactionKeys bytes must already be published so another thread can allocate immediately.
                    Assert.assertEquals(baselineSize, tracker.getUsed());
                    assertWorkerAllocationSucceeds(tracker, requestBytes);

                    // 2) Re-populate TransactionKeys and verify releaseTransactionKeys() (via cache.close())
                    // also publishes the owner carrier's Resource Group credit immediately.
                    Unsafe.free(baselinePtr, baselineSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    baselinePtr = 0;
                    execute("""
                            INSERT INTO base
                            SELECT
                                timestamp_sequence('2024-01-01T00:01:00.000000Z', 1_000),
                                'r_' || x,
                                x
                            FROM long_sequence(1_500)
                            """);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache, tracker);
                        try {
                            while (cursor.hasNext()) {
                                final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                                copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                                row.append();
                            }
                        } finally {
                            MatViewColumnMapping.resetSymbolTranslation(copier);
                        }
                    }
                    MemoryTracker.publishResourceMemoryCurrentThread();
                    final long txKeysBytes2 = tracker.getUsed();
                    Assert.assertTrue("expected TransactionKeys to allocate below 64 KiB threshold", txKeysBytes2 > 0 && txKeysBytes2 < 65_536);

                    final long requestBytes2 = headroomBeforeFree + txKeysBytes2 - 512;
                    baselineSize = limit - txKeysBytes2 - headroomBeforeFree;
                    baselinePtr = Unsafe.malloc(baselineSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    MemoryTracker.publishResourceMemoryCurrentThread();

                    walWriter.rollback();
                    cache.close();
                    Assert.assertEquals(baselineSize, tracker.getUsed());
                    assertWorkerAllocationSucceeds(tracker, requestBytes2);

                    // 3) Re-populate TransactionKeys and verify reclaimTransactionKeys() on a worker thread
                    // publishes its Resource Group credit before returning from reclaim().
                    Unsafe.free(baselinePtr, baselineSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    baselinePtr = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache, tracker);
                        try {
                            while (cursor.hasNext()) {
                                final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                                copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                                row.append();
                            }
                        } finally {
                            MatViewColumnMapping.resetSymbolTranslation(copier);
                        }
                    }
                    MemoryTracker.publishResourceMemoryCurrentThread();
                    final long txKeysBytes3 = tracker.getUsed();
                    Assert.assertTrue("expected TransactionKeys to allocate below 64 KiB threshold", txKeysBytes3 > 0 && txKeysBytes3 < 65_536);
                    Assert.assertEquals(1, tracker.getReclaimerCount());

                    baselineSize = limit - txKeysBytes3 - headroomBeforeFree;
                    baselinePtr = Unsafe.malloc(baselineSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    MemoryTracker.publishResourceMemoryCurrentThread();

                    final long expectedUsedAfterReclaim = baselineSize;
                    final AtomicReference<Throwable> reclaimError = new AtomicReference<>();
                    final Thread worker = new Thread(() -> {
                        try {
                            try {
                                Unsafe.malloc(limit, MemoryTag.NATIVE_DEFAULT, tracker);
                                Assert.fail("expected Resource Group limit OOM");
                            } catch (CairoException e) {
                                Assert.assertTrue(CairoException.isCairoOomError(e));
                            }
                            // Before this worker detaches its TLS, reclaimTransactionKeys() must have published
                            // the freed TransactionKeys credit so tracker.getUsed() drops to baselineSize.
                            Assert.assertEquals(0, tracker.getReclaimerCount());
                            Assert.assertEquals(expectedUsedAfterReclaim, tracker.getUsed());
                        } catch (Throwable th) {
                            reclaimError.set(th);
                        } finally {
                            MemoryTracker.detachResourceMemoryCurrentThread();
                        }
                    });
                    worker.start();
                    worker.join(10_000);
                    Assert.assertFalse("worker thread timed out", worker.isAlive());
                    if (reclaimError.get() != null) {
                        throw new AssertionError("worker reclaim assertion failed", reclaimError.get());
                    }
                    walWriter.rollback();
                    cache.close();
                }
            } finally {
                try {
                    if (baselinePtr != 0) {
                        Unsafe.free(baselinePtr, baselineSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    }
                    if (isResourceMemoryConfigured) {
                        tracker.detachAndClearResourceMemory();
                    }
                } finally {
                    try {
                        tracker.destroy();
                    } finally {
                        Unsafe.free(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                        Unsafe.free(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                    }
                }
            }
        });
    }

    @Test
    public void testRollbackAndRetryInSmallerSteps() throws Exception {
        assertMemoryLeak(() -> {
            // The first step returns 20 rows, over the batch size, so the refresh rolls it back and shrinks its steps
            // until each reads one hour of 5 rows. Two of these steps then make a transaction.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 6);
            createBase();
            // Every hour has a NULL and 4 symbols: 1 to 4 in the first two hours, 3 to 6 in the last two.
            execute("""
                    INSERT INTO base
                    SELECT
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 720_000_000),
                        CASE WHEN x % 5 > 0 THEN 'sym_' || (x % 5 + CASE WHEN x > 10 THEN 2 ELSE 0 END) END,
                        x
                    FROM long_sequence(20)
                    """);
            createViewAndRefresh();
            // The rolled back steps resolve all 6 symbols, and the first transaction uses their keys. The second one
            // resolves its 4 symbols again. Without a rollback, the count is 8 in two transactions and 6 in one.
            Assert.assertEquals(6 + 4, getCache().getTextLookupCount());
            Assert.assertEquals(0, getCache().getTransactionKeyCount(1));
            assertViewMatchesBase();
        });
    }

    @Test
    public void testStarvedCacheResolvesEachSymbolOnce() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 3);
            insertNumberedSymbols("target", 3);
            drainWalQueue();
            engine.releaseInactive();
            // Other views hold the whole budget.
            final NativeMemoryBudget budget = new NativeMemoryBudget(Numbers.SIZE_1MB);
            Assert.assertTrue(budget.tryReserve(Numbers.SIZE_1MB));
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(budget, Numbers.SIZE_1MB);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                Assert.assertEquals(3, walWriter.getSymbolCountWatermark(1));
                copyBaseToTarget(walWriter, cache);
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(0, cache.getHitCount());
                Assert.assertEquals(6, cache.getMissCount());
                Assert.assertEquals(0, cache.getAllocatedBytes());
                Assert.assertEquals(3, cache.getTextLookupCount());
                walWriter.commit();
            }
            drainWalQueue();
            assertNumberedSymbolsInTarget(3, 3);
        });
    }

    @Test
    public void testTransactionWithoutRepeatsKeepsFewKeys() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createTarget();
            insertNumberedSymbols("base", 5_000);
            drainWalQueue();
            try (
                    MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, 0);
                    WalWriter walWriter = getWalWriter("target")
            ) {
                // The first 1,024 keys, and about 124 of the other 3,976.
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(5_000, cache.getTextLookupCount());
                assertBetween(1_030, 1_300, cache.getTransactionKeyCount(1));

                // The map holds these keys, but looks up only the sample, which has none of them.
                copyToTarget("SELECT ts, sym, v AS total FROM base WHERE v >= 2 AND v <= 6", walWriter, cache);
                Assert.assertEquals(5_005, cache.getTextLookupCount());

                // The transaction reads all symbols again, among them the sample, so the map takes every key.
                cache.resetStats();
                copyBaseToTarget(walWriter, cache);
                assertBetween(3_700, 3_976, cache.getTextLookupCount());
                Assert.assertEquals(5_000, cache.getTransactionKeyCount(1));
                cache.resetStats();
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(0, cache.getTextLookupCount());
                walWriter.commit();

                // So does the next transaction, from its start. It reads each symbol once.
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(5_000, cache.getTextLookupCount());
                Assert.assertEquals(5_000, cache.getTransactionKeyCount(1));
                walWriter.commit();

                // The one after that takes a sample again.
                copyBaseToTarget(walWriter, cache);
                Assert.assertEquals(10_000, cache.getTextLookupCount());
                assertBetween(1_030, 1_300, cache.getTransactionKeyCount(1));
                walWriter.commit();
            }
            drainWalQueue();
            assertSqlCursors(
                    "SELECT ('sym_' || x)::VARCHAR AS sym, x AS lo, x AS hi, CASE WHEN x >= 2 AND x <= 6 THEN 6L ELSE 5L END AS c FROM long_sequence(5_000)",
                    "SELECT sym::VARCHAR AS sym, min(total) AS lo, max(total) AS hi, count() AS c FROM target ORDER BY lo"
            );
        });
    }

    private static void assertBetween(long lo, long hi, long actual) {
        Assert.assertTrue("expected " + lo + " to " + hi + ", but got " + actual, actual >= lo && actual <= hi);
    }

    private static void assertNumberedSymbolsInTarget(int symbolCount, int rowsPerSymbol) throws Exception {
        assertSqlCursors(
                "SELECT ('sym_' || x)::VARCHAR AS sym, x AS lo, x AS hi, " + rowsPerSymbol + "L AS c FROM long_sequence(" + symbolCount + ")",
                "SELECT sym::VARCHAR AS sym, min(total) AS lo, max(total) AS hi, count() AS c FROM target ORDER BY lo"
        );
    }

    private static void assertViewMatchesBase() throws SqlException {
        assertSqlCursors(
                "SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h ORDER BY ts, sym",
                "SELECT ts, sym, total FROM mv ORDER BY ts, sym"
        );
    }

    private static void assertWorkerAllocationSucceeds(MemoryTracker tracker, long bytes) throws Exception {
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final Thread worker = new Thread(() -> {
            long ptr = 0;
            try {
                ptr = Unsafe.malloc(bytes, MemoryTag.NATIVE_DEFAULT, tracker);
            } catch (Throwable th) {
                error.set(th);
            } finally {
                if (ptr != 0) {
                    Unsafe.free(ptr, bytes, MemoryTag.NATIVE_DEFAULT, tracker);
                }
                MemoryTracker.detachResourceMemoryCurrentThread();
            }
        });
        worker.start();
        worker.join(10_000);
        Assert.assertFalse("worker thread timed out", worker.isAlive());
        if (error.get() != null) {
            throw new AssertionError("worker allocation failed", error.get());
        }
    }

    private static void copyBaseToTarget(WalWriter walWriter, MatViewSymbolTranslationCache cache) throws SqlException {
        copyToTarget("SELECT ts, sym, v AS total FROM base", walWriter, cache);
    }

    // Copies the rows as copyBaseToTarget() does, and fails every allocation from the given row on.
    private static void copyBaseToTargetWithoutMemoryFrom(
            int rowIndex,
            WalWriter walWriter,
            MatViewSymbolTranslationCache cache
    ) throws SqlException {
        copyToTarget("SELECT ts, sym, v AS total FROM base", walWriter, cache, rowIndex);
    }

    private static void copyToTarget(String sql, WalWriter walWriter, MatViewSymbolTranslationCache cache) throws SqlException {
        copyToTarget(sql, walWriter, cache, Integer.MAX_VALUE);
    }

    private static void copyToTarget(
            String sql,
            WalWriter walWriter,
            MatViewSymbolTranslationCache cache,
            int outOfMemoryRowIndex
    ) throws SqlException {
        copyToTarget(sql, walWriter, cache, outOfMemoryRowIndex, null);
    }

    private static void copyToTarget(
            String sql,
            WalWriter walWriter,
            MatViewSymbolTranslationCache cache,
            int outOfMemoryRowIndex,
            MemoryTracker memoryTracker
    ) throws SqlException {
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                    compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
            );
            final long rssMemLimit = Unsafe.getRssMemLimit();
            MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache, memoryTracker);
            try {
                for (int i = 0; cursor.hasNext(); i++) {
                    if (i == outOfMemoryRowIndex) {
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                    }
                    final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                    copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                    row.append();
                }
            } finally {
                Unsafe.setRssMemLimit(rssMemLimit);
                MatViewColumnMapping.resetSymbolTranslation(copier);
            }
        }
    }

    private static void createBase() throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 1_024, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private static void createTarget() throws SqlException {
        execute("CREATE TABLE target (ts TIMESTAMP, sym SYMBOL CAPACITY 1_024, total LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private static MatViewSymbolTranslationCache getCache() {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv"));
        Assert.assertNotNull(state);
        return state.getSymbolTranslationCacheForTesting();
    }

    private static void insertFourHoursOfFourSymbolsAndNull() throws SqlException {
        // Two long names, an empty one and one of 4-byte UTF-8 chars.
        execute("""
                INSERT INTO base
                SELECT
                    timestamp_sequence('2024-01-01T00:00:00.000000Z', 720_000_000),
                    CASE x % 5
                        WHEN 0 THEN '$PREFIXA'
                        WHEN 1 THEN '$PREFIXB'
                        WHEN 2 THEN ''
                        WHEN 3 THEN '\uD83D\uDE00\uD83D\uDE01'
                    END,
                    x
                FROM long_sequence(20)
                """.replace("$PREFIX", LONG_NAME_PREFIX));
    }

    private static void insertNumberedSymbols(String tableName, int symbolCount) throws SqlException {
        execute("INSERT INTO " + tableName + " SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000), 'sym_' || x, x FROM long_sequence(" + symbolCount + ")");
    }

    private void assertConcurrentMemoryTrackerReclaim(
            PerQueryMemoryTrackerProvider provider,
            String sourceSql,
            String targetTable,
            String verifyTargetSql,
            long colMaxBytes
    ) throws Exception {
        final int minIterations = 20;
        final int maxIterations = 200;
        try (
                MatViewSymbolTranslationCache cache = new MatViewSymbolTranslationCache(null, colMaxBytes);
                WalWriter walWriter = getWalWriter(targetTable);
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(sourceSql, sqlExecutionContext).getRecordCursorFactory();
                MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.MAT_VIEW_REFRESH)
        ) {
            final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                    compiler.getAsm(), factory.getMetadata(), walWriter.getMetadata(), false, configuration
            );
            final CyclicBarrier startBarrier = new CyclicBarrier(2);
            final CountDownLatch doneLatch = new CountDownLatch(1);
            final AtomicBoolean isDone = new AtomicBoolean();
            final AtomicReference<Throwable> workerError = new AtomicReference<>();

            final Thread reclaimerThread = new Thread(() -> {
                try {
                    startBarrier.await(10, TimeUnit.SECONDS);
                    while (!isDone.get()) {
                        // Allocating near the limit triggers MemoryTracker.reclaim() concurrently
                        // with the owner thread's prepare, copy, and close/release calls.
                        long ptr = 0;
                        try {
                            ptr = Unsafe.malloc(5_120, MemoryTag.NATIVE_DEFAULT, tracker);
                        } catch (CairoException e) {
                            if (!CairoException.isCairoOomError(e)) {
                                throw e;
                            }
                        } finally {
                            if (ptr != 0) {
                                Unsafe.free(ptr, 5_120, MemoryTag.NATIVE_DEFAULT, tracker);
                            }
                        }
                        Thread.yield();
                    }
                } catch (Throwable th) {
                    workerError.compareAndSet(null, th);
                } finally {
                    doneLatch.countDown();
                }
            });
            reclaimerThread.start();

            int crossThreadReclaims = 0;
            boolean isCommitted = false;
            try {
                startBarrier.await(10, TimeUnit.SECONDS);
                for (int iter = 0; iter < maxIterations; iter++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        MatViewColumnMapping.prepareSymbolTranslation(copier, cursor, walWriter, cache, tracker);
                        try {
                            while (cursor.hasNext()) {
                                final TableWriter.Row row = walWriter.newRow(cursor.getRecord().getTimestamp(0));
                                copier.copy(sqlExecutionContext, cursor.getRecord(), row);
                                row.append();
                            }
                        } finally {
                            MatViewColumnMapping.resetSymbolTranslation(copier);
                        }
                    }
                    // The owner thread holds isOwnerUsingTransactionKeys=true during every allocation it makes,
                    // so only reclaimerThread can unregister the reclaimer before cache.close().
                    final boolean isReclaimedThisIter = tracker.getReclaimerCount() == 0;
                    if (isReclaimedThisIter) {
                        crossThreadReclaims++;
                    }
                    if (colMaxBytes > 0) {
                        Assert.assertTrue("expected ColumnCache hits in MODE_CACHED_TRANSLATE", cache.getHitCount() > 0);
                    }
                    // Commit only an iteration that actually experienced concurrent cross-thread reclamation
                    // so assertSqlCursors below verifies the symbol rows of a reclaimed transaction.
                    final boolean isFinalCommit = isReclaimedThisIter && iter >= minIterations - 1;
                    if (isFinalCommit) {
                        walWriter.commit();
                        isCommitted = true;
                    } else {
                        walWriter.rollback();
                    }
                    cache.close();
                    Assert.assertEquals(0, tracker.getReclaimerCount());
                    if (isFinalCommit) {
                        break;
                    }
                }
            } finally {
                isDone.set(true);
                Assert.assertTrue("reclaimer thread did not finish", doneLatch.await(10, TimeUnit.SECONDS));
            }

            if (workerError.get() != null) {
                throw new AssertionError("worker thread failed", workerError.get());
            }
            Assert.assertTrue("expected concurrent cross-thread reclamation", crossThreadReclaims > 0);
            Assert.assertTrue("expected committed iteration with concurrent cross-thread reclamation", isCommitted);
            Assert.assertEquals(0, tracker.getUsed());
            Assert.assertEquals(0, tracker.getReclaimerCount());
        }
        drainWalQueue();
        assertSqlCursors(sourceSql, verifyTargetSql);
    }

    private void assertFirstRefreshResolvesEachSymbolOnce() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            insertFourHoursOfFourSymbolsAndNull();
            final long usedBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE);
            createViewAndRefresh();
            Assert.assertEquals(4, getCache().getTextLookupCount());
            Assert.assertEquals("the refresh frees its keys", usedBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE));
            assertViewMatchesBase();
            assertQuery("SELECT count() FROM mv").noRandomAccess().expectSize().noLeakCheck().returns("count\n20\n");
        });
    }

    private void createViewAndRefresh() throws SqlException {
        drainWalQueue();
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, sym, sum(v) AS total FROM base SAMPLE BY 1h) PARTITION BY DAY");
        drainWalAndMatViewQueues();
        engine.releaseInactive();
    }

    private static final class ResourceMemoryTestTracker extends MemoryTracker {
        @Override
        public void close() {
        }

        @Override
        public long getQueryId() {
            return 1L;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.MAT_VIEW_REFRESH;
        }

        void bindResourceMemory(long groupAddress, long processAddress) {
            configureResourceMemory(groupAddress, processAddress);
        }

        void destroy() {
            destroyNativeBlock();
        }

        void detachAndClearResourceMemory() {
            try {
                closeResourceMemory();
            } finally {
                clearResourceMemory();
            }
        }

        void setLimit(long limit) {
            Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limit);
        }
    }
}
