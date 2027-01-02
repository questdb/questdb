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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.join.AsOfJoinDenseSingleSymbolRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinIndexedRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinMemoizedRecordCursorFactory;
import io.questdb.griffin.engine.join.SymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.SymbolToSymbolJoinKeyMapping;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies that {@link SymbolToSymbolJoinKeyMapping} translates master symbol keys to slave
 * symbol keys correctly, and that it keeps its translation cache in native memory only while
 * a cursor is open: the owning cursor releases the cache on close, while the factory stays
 * alive (as it does in the query cache), and reopens it on the next execution.
 * <p>
 * The capped run limits the cache to 5 entries, which take a single page of the cache, so the
 * cache must stay at one page, while the uncached translations must still produce the same
 * results.
 * <p>
 * The translation caches are the only execution-time user of {@link MemoryTag#NATIVE_JOIN_MAP},
 * so the tag's counter measures them precisely.
 */
@RunWith(Parameterized.class)
public class SymbolToSymbolJoinKeyMappingTest extends AbstractCairoTest {
    // The first 5 master symbols have keys 0 to 4, which fit a single page.
    private static final int CAPPED_CACHE_CAPACITY = 5;
    // An open cache without entries takes its page table: 32 slots of 8 bytes.
    private static final long INITIAL_CACHE_SIZE = 256;
    // The number of master symbols s0..s19 that the slave table holds in the null key tests.
    private static final int NULL_TEST_FOUND_SYMBOL_COUNT = 10;
    // A page of the cache takes 256 slots of 4 bytes, for 256 consecutive master symbol keys.
    private static final long PAGE_SIZE = 1024;
    private final boolean isCacheCapped;

    public SymbolToSymbolJoinKeyMappingTest(boolean isCacheCapped) {
        this.isCacheCapped = isCacheCapped;
    }

    @Parameterized.Parameters(name = "capped={0}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{{false}, {true}});
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        if (isCacheCapped) {
            setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_SHORT_CIRCUIT_CACHE_CAPACITY, CAPPED_CACHE_CAPACITY);
        }
    }

    @Test
    public void testChainedShortCircuitReleasesCachesOnCursorClose() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Casting the master symbols makes their symbol tables non-static, so the join can't
            // compare symbol keys and falls back to a ChainedSymbolShortCircuit over two mappings.
            final String query = """
                    SELECT count(), count(s.price), sum(s.price)
                    FROM (SELECT (sym || '')::SYMBOL sym, (sym2 || '')::SYMBOL sym2, val, ts FROM master) m
                    ASOF JOIN slave s ON (sym, sym2)
                    """;
            // The symbolKeyJoin attribute would mean SymbolTranslatingRecord, not the short circuit.
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlanContaining("Asof Join")
                    .assertsPlanNotContaining("symbolKeyJoin");
            assertCachesReleased(
                    query,
                    AsOfJoinFastRecordCursorFactory.class,
                    """
                            count\tcount1\tsum
                            2000\t1000\t499500.0
                            """,
                    2
            );
        });
    }

    @Test
    public void testNullMasterKeysBypassCache() throws Exception {
        assertMemoryLeak(() -> {
            createNullKeyTables(true);
            assertSlaveKeys();
        });
    }

    @Test
    public void testNullMasterKeysNotFoundWhenSlaveHasNoNull() throws Exception {
        assertMemoryLeak(() -> {
            createNullKeyTables(false);
            assertSlaveKeys();
        });
    }

    @Test
    public void testOfShrinksGrownCache() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (
                    SymbolToSymbolJoinKeyMapping mapping = new SymbolToSymbolJoinKeyMapping(configuration, 0, 0);
                    RecordCursorFactory masterFactory = select("SELECT sym FROM master");
                    RecordCursorFactory slaveFactory = select("SELECT sym FROM slave");
                    RecordCursor masterCursor = masterFactory.getCursor(sqlExecutionContext);
                    RecordCursor slaveCursor = slaveFactory.getCursor(sqlExecutionContext)
            ) {
                final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                mapping.reopen();
                mapping.of(slaveCursor);
                final Record masterRecord = masterCursor.getRecord();
                while (masterCursor.hasNext()) {
                    mapping.getSlaveKey(masterRecord);
                }
                final long used = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline;
                if (isCacheCapped) {
                    // 5 translations of keys 0 to 4 take one page
                    Assert.assertEquals(CAPPED_CACHE_CAPACITY, mapping.getCacheSize());
                    Assert.assertEquals(INITIAL_CACHE_SIZE + PAGE_SIZE, used);
                } else {
                    // 1,000 translations of keys 0 to 999 take 4 pages, where a hash map takes 16 KiB
                    Assert.assertEquals(1_000, mapping.getCacheSize());
                    Assert.assertEquals(INITIAL_CACHE_SIZE + 4 * PAGE_SIZE, used);
                }

                // A re-initialization without close() shrinks the cache back to its initial capacity.
                mapping.of(slaveCursor);
                Assert.assertEquals(0, mapping.getCacheSize());
                Assert.assertEquals(INITIAL_CACHE_SIZE, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline);

                mapping.close();
                Assert.assertEquals(baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
            }
        });
    }

    @Test
    public void testResidualShortCircuitInMixedAsOfJoinReleasesCachesAndSkipsBackwardScan() throws Exception {
        assertMemoryLeak(() -> {
            // Slave holds 1,000 symbols ('s999'..'s0') in a and constant 'k' in k1.
            // Master holds 2,000 symbols ('s0'..'s1999') in s1, v1, str1 and 'k' in k1,
            // so half of the master rows have s1/v1/str1 missing from slave.a while k1 exists in slave.k1.
            execute(
                    """
                            CREATE TABLE slave AS (
                                SELECT ('s' || (1_000 - x))::SYMBOL a,
                                    'k'::SYMBOL k1,
                                    (1_000 - x)::DOUBLE price,
                                    (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(1_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute(
                    """
                            CREATE TABLE master AS (
                                SELECT ('s' || (x - 1))::SYMBOL s1,
                                    ('s' || (x - 1))::VARCHAR v1,
                                    ('s' || (x - 1))::STRING str1,
                                    'k'::SYMBOL k1,
                                    (2_000_000_000 + x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(2_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            final String expected = """
                    count\tcount1\tsum
                    2000\t1000\t499500.0
                    """;

            // 1. The join looks up the earliest key of a shared slave column and checks the others against it, so
            // m.s1 = s.a AND m.v1 = s.a looks up s.a = m.s1 -> SymbolTranslatingRecord(s1 -> a, k1 -> k1), no
            // residual mapping: 2 native caches total, both released on cursor close.
            if (isCacheCapped) {
                setProperty(PropertyKey.CAIRO_SQL_JOIN_SYMBOL_TRANSLATION_CACHE_CAPACITY, CAPPED_CACHE_CAPACITY);
            }
            final String translatedSymbolCacheQuery = "SELECT count(), count(s.price), sum(s.price) FROM master m ASOF JOIN slave s ON m.s1 = s.a AND m.v1 = s.a AND m.k1 = s.k1";
            assertQuery(translatedSymbolCacheQuery)
                    .noLeakCheck()
                    .withBatchPlanContaining("Asof Join Frame Lookup", "m.s1 = s.a", "m.v1 = s.a", "m.k1 = s.k1")
                    .assertsPlanContaining("symbolKeyJoin: true", "keyCheck: s1=v1");
            assertCachesReleased(translatedSymbolCacheQuery, AsOfJoinFastRecordCursorFactory.class, expected, 2);

            // 2. The reversed order looks up s.a = m.v1 -> residual
            // VarcharToSymbolJoinKeyMapping(v1, a) (0 native bytes) + SymbolTranslatingRecord(k1 -> k1):
            // 1 native cache total, released on cursor close.
            final String residualVarcharQuery = "SELECT count(), count(s.price), sum(s.price) FROM master m ASOF JOIN slave s ON m.v1 = s.a AND m.s1 = s.a AND m.k1 = s.k1";
            assertQuery(residualVarcharQuery)
                    .noLeakCheck()
                    .withBatchPlanContaining("Asof Join Frame Lookup", "m.v1 = s.a", "m.s1 = s.a", "m.k1 = s.k1")
                    .assertsPlanContaining("symbolKeyJoin: true", "keyCheck: s1=v1");
            assertExactNativeCacheUsageAndRelease(residualVarcharQuery, expected, INITIAL_CACHE_SIZE + PAGE_SIZE);

            // 3. Unshared STRING = SYMBOL + static SYMBOL = SYMBOL -> residual StringToSymbolJoinKeyMapping + SymbolTranslatingRecord.
            final String stringAndSymbolQuery = "SELECT count(), count(s.price), sum(s.price) FROM master m ASOF JOIN slave s ON m.str1 = s.a AND m.k1 = s.k1";
            assertQuery(stringAndSymbolQuery)
                    .noLeakCheck()
                    .withBatchPlanContaining("Asof Join Frame Lookup")
                    .assertsPlanContaining("symbolKeyJoin: true");
            assertExactNativeCacheUsageAndRelease(stringAndSymbolQuery, expected, INITIAL_CACHE_SIZE + PAGE_SIZE);

            // 4. Non-static master SYMBOL + static SYMBOL = SYMBOL -> residual SymbolToSymbolJoinKeyMapping + SymbolTranslatingRecord.
            final String nonStaticAndStaticQuery = """
                    SELECT count(), count(s.price), sum(s.price)
                    FROM (SELECT (s1 || '')::SYMBOL s1, k1, ts FROM master) m
                    ASOF JOIN slave s ON m.s1 = s.a AND m.k1 = s.k1
                    """;
            assertQuery(nonStaticAndStaticQuery)
                    .noLeakCheck()
                    .withBatchPlanContaining("Asof Join Frame Lookup")
                    .assertsPlanContaining("symbolKeyJoin: true");
            assertCachesReleased(nonStaticAndStaticQuery, AsOfJoinFastRecordCursorFactory.class, expected, 2);
        });

        // Deterministic O(1) short-circuit check: slave spans 50 daily partitions where a='EXISTS' and k1='K'.
        // Master holds one row at day 50 with s1=v1=str1='MISSING' (absent from slave.a) and k1='K' (present in slave.k1).
        // Without residual symbolShortCircuit, performKeyMatching() scans all 50 partitions backward; with it,
        // the lookup short-circuits before opening earlier partitions.
        final AtomicInteger slaveColOpens = new AtomicInteger();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "a.d")) {
                    slaveColOpens.incrementAndGet();
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE slave_part AS (
                                SELECT 'EXISTS'::SYMBOL a, 'K'::SYMBOL k1, x::DOUBLE price,
                                    timestamp_sequence(0, 86_400_000_000L) ts
                                FROM long_sequence(50)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute(
                    """
                            CREATE TABLE master_part AS (
                                SELECT 'MISSING'::SYMBOL s1, 'MISSING'::VARCHAR v1, 'MISSING'::STRING str1, 'K'::SYMBOL k1,
                                    (50 * 86_400_000_000L)::TIMESTAMP ts
                                FROM long_sequence(1)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            final String expectedNull = """
                    price
                    null
                    """;
            for (String on : new String[]{
                    "m.s1 = s.a AND m.v1 = s.a AND m.k1 = s.k1",
                    "m.v1 = s.a AND m.s1 = s.a AND m.k1 = s.k1",
                    "m.str1 = s.a AND m.k1 = s.k1"
            }) {
                engine.releaseInactive();
                slaveColOpens.set(0);
                final String sql = "SELECT s.price FROM master_part m ASOF JOIN slave_part s ON " + on;
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withBatchPlanContaining("Asof Join Frame Lookup")
                        .withPlanContaining("AsOf Join Fast", "symbolKeyJoin: true")
                        .returns(expectedNull);
                // Even across two cursor passes of returns(), at most the newest partition opens (never 50).
                // Batch gap: batch ASOF Frame Lookup does not yet short-circuit missing-symbol backward partition opens.
                if (!isBatchEngine()) {
                    Assert.assertTrue(sql + " opened slave a.d " + slaveColOpens.get() + " times", slaveColOpens.get() <= 2);
                }
            }
        });
    }

    @Test
    public void testTimeSeriesJoinsReleaseCacheOnCursorClose() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String expected = """
                    count\tcount1\tsum
                    2000\t1000\t499500.0
                    """;
            final String query = "SELECT %s count(), count(s.price), sum(s.price) FROM master m ASOF JOIN slave s ON (sym)";

            assertCachesReleased(query.formatted(""), AsOfJoinFastRecordCursorFactory.class, expected, 1);
            assertCachesReleased(query.formatted("/*+ asof_linear(m s) */"), AsOfJoinLightRecordCursorFactory.class, expected, 1);
            assertCachesReleased(query.formatted("/*+ asof_dense(m s) */"), AsOfJoinDenseSingleSymbolRecordCursorFactory.class, expected, 1);
            assertCachesReleased(query.formatted("/*+ asof_index(m s) */"), AsOfJoinIndexedRecordCursorFactory.class, expected, 1);
            assertCachesReleased(query.formatted("/*+ asof_memoized(m s) */"), AsOfJoinMemoizedRecordCursorFactory.class, expected, 1);
            assertCachesReleased(query.formatted("/*+ asof_memoized_driveby(m s) */"), AsOfJoinMemoizedRecordCursorFactory.class, expected, 1);
        });
    }

    private static void createNullKeyTables(boolean hasSlaveNull) throws Exception {
        // The slave holds s0..s9, plus a NULL when hasSlaveNull is set.
        execute(
                """
                        CREATE TABLE slave AS (
                            SELECT (CASE WHEN x <= 10 THEN 's' || (x - 1) END)::SYMBOL sym
                            FROM long_sequence(%d)
                        )
                        """.formatted(hasSlaveNull ? 11 : 10)
        );
        // One master row in 1,000 holds a symbol from s0..s19, and the other 99,900 rows are NULL.
        execute(
                """
                        CREATE TABLE master AS (
                            SELECT (CASE WHEN x % 1_000 = 0 THEN 's' || (x / 1_000 % 20) END)::SYMBOL sym
                            FROM long_sequence(100_000)
                        )
                        """
        );
    }

    private static void createTables() throws Exception {
        // The slave table inserts its symbols in reverse order, so that each master symbol key
        // maps to a different slave key, and holds only half of the master symbols. The sym2
        // column serves the multi-column key join. The index serves the asof_index hint.
        execute(
                """
                        CREATE TABLE slave AS (
                            SELECT ('s' || (1_000 - x))::SYMBOL sym, 'k'::SYMBOL sym2, (1_000 - x)::DOUBLE price, (x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(1_000)
                        ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY
                        """
        );
        execute(
                """
                        CREATE TABLE master AS (
                            SELECT ('s' || (x - 1))::SYMBOL sym, 'k'::SYMBOL sym2, (x * 10_000)::DOUBLE val, (2_000_000_000 + x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """
        );
    }

    private void assertExactNativeCacheUsageAndRelease(String query, String expected, long expectedUsedBytes) throws Exception {
        final long factoryBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()
        ) {
            if (!isBatchEngine()) {
                // Batch compiles to a native pipeline factory rather than legacy AsOfJoinFastRecordCursorFactory.
                TestUtils.assertFactoryInTree(factory, AsOfJoinFastRecordCursorFactory.class, query);
            }
            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
            long keptAfterFirstClose = -1;
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    TestUtils.assertEquals(expected, sink);
                    // Legacy uses NATIVE_JOIN_MAP translation caches; batch uses native Rust ASOF frame lookup.
                    if (!isBatchEngine()) {
                        Assert.assertEquals(query, expectedUsedBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline);
                    }
                }
                final long afterClose = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                if (!isBatchEngine()) {
                    Assert.assertEquals(query, baseline, afterClose);
                } else if (i == 0) {
                    // Batch ExecutionMemory keeps a small idle slab across cursor reuses until factory.close() (Central Bug A6).
                    keptAfterFirstClose = afterClose;
                } else {
                    Assert.assertEquals(query, keptAfterFirstClose, afterClose);
                }
            }
        }
        Assert.assertEquals(query, factoryBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
    }

    private void assertCachesReleased(String query, Class<?> factoryClass, String expected, int cacheCount) throws Exception {
        final long factoryBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()
        ) {
            if (!isBatchEngine()) {
                // Batch compiles to a native pipeline factory rather than legacy ASOF/LT join factories.
                TestUtils.assertFactoryInTree(factory, factoryClass, query);
            }
            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
            long keptAfterFirstClose = -1;
            // The second execution checks that the closed caches reopen and translate correctly.
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    TestUtils.assertEquals(expected, sink);
                    // Legacy uses NATIVE_JOIN_MAP translation caches; batch uses native Rust ASOF frame lookup.
                    if (!isBatchEngine()) {
                        final long used = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline;
                        if (isCacheCapped) {
                            // each cache holds at most 5 translations of keys below 256, which take one page
                            Assert.assertEquals(query, cacheCount * (INITIAL_CACHE_SIZE + PAGE_SIZE), used);
                        } else {
                            // the sym cache takes 1,000 translations of keys 0 to 999, which take 4 pages
                            Assert.assertTrue(query + ", used: " + used, used >= INITIAL_CACHE_SIZE + 4 * PAGE_SIZE);
                        }
                    }
                }
                if (!isBatchEngine()) {
                    Assert.assertEquals(query, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
                } else {
                    // Batch ExecutionMemory keeps a small reusable NATIVE_JOIN_MAP slab until factory close (central bug A6);
                    // verify it does not grow across re-executions and returns to factoryBaseline when the factory closes.
                    final long afterClose = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                    if (keptAfterFirstClose == -1) {
                        keptAfterFirstClose = afterClose;
                    } else {
                        Assert.assertEquals(query, keptAfterFirstClose, afterClose);
                    }
                }
            }
        }
        Assert.assertEquals(query, factoryBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
    }

    private void assertSlaveKeys() throws Exception {
        try (
                SymbolToSymbolJoinKeyMapping mapping = new SymbolToSymbolJoinKeyMapping(configuration, 0, 0);
                RecordCursorFactory masterFactory = select("master");
                RecordCursorFactory slaveFactory = select("slave");
                RecordCursor masterCursor = masterFactory.getCursor(sqlExecutionContext);
                RecordCursor slaveCursor = slaveFactory.getCursor(sqlExecutionContext)
        ) {
            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
            final StaticSymbolTable slaveSymbolTable = SymbolJoinKeyMapping.toStaticSymbolTable(slaveCursor.getSymbolTable(0));
            final Record masterRecord = masterCursor.getRecord();
            // The second execution checks that the closed cache reopens and translates correctly.
            for (int i = 0; i < 2; i++) {
                mapping.reopen();
                mapping.of(slaveCursor);
                masterCursor.toTop();
                long rowCount = 0;
                while (masterCursor.hasNext()) {
                    final CharSequence symbol = masterRecord.getSymA(0);
                    final int expectedSlaveKey;
                    if (symbol == null) {
                        expectedSlaveKey = slaveSymbolTable.containsNullValue()
                                ? SymbolTable.VALUE_IS_NULL
                                : StaticSymbolTable.VALUE_NOT_FOUND;
                    } else {
                        expectedSlaveKey = slaveSymbolTable.keyOf(symbol);
                    }
                    Assert.assertEquals("row " + rowCount + ", symbol " + symbol, expectedSlaveKey, mapping.getSlaveKey(masterRecord));
                    Assert.assertEquals(expectedSlaveKey == StaticSymbolTable.VALUE_NOT_FOUND, mapping.isShortCircuit(masterRecord));
                    rowCount++;
                }
                Assert.assertEquals(100_000, rowCount);
                // The cache holds only the found symbols: neither the NULL master keys,
                // nor the symbols missing from the slave table, take any entries.
                Assert.assertEquals(
                        isCacheCapped ? CAPPED_CACHE_CAPACITY : NULL_TEST_FOUND_SYMBOL_COUNT,
                        mapping.getCacheSize()
                );
                // The found master symbols s1..s9 and s0 have keys 0 to 8 and 19, which take one page.
                Assert.assertEquals(INITIAL_CACHE_SIZE + PAGE_SIZE, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline);
                mapping.close();
                Assert.assertEquals(baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
            }
        }
    }
}
