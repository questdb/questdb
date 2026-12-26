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

package io.questdb.test.griffin.engine.table;

import com.sun.management.ThreadMXBean;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.MultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.MultiHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.mp.WorkerPool;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

/**
 * Verifies that {@link SymbolTranslatingRecord} keeps its translation caches in native
 * memory only while a cursor is open: the owning cursor releases them on close, while the
 * factory stays alive (as it does in the query cache), and reopens them on the next execution.
 * <p>
 * The capped run stops each cache from allocating once it holds 10 entries, which take at most
 * one page and a small hash map, so the caches must stay small, while the uncached translations
 * must still produce the same results. The uncapped run caches dense keys, which the caches keep
 * in pages rather than in a hash map, so the caches must take much less memory than hash maps
 * with the same entries.
 * <p>
 * The caches are the only execution-time user of {@link MemoryTag#NATIVE_JOIN_MAP} in these
 * joins, so the tag's counter measures them precisely.
 * <p>
 * When enabled, {@link AsyncHashJoinGroupByRecordCursorFactory} takes the INNER, LEFT and RIGHT
 * hash join aggregates, so the hash join tests switch it off. It translates SYMBOL keys through
 * a cache of its own, one INT per probe symbol key whatever the capacity above, and keeps its
 * hash table under the same tag, so its test counts the hash table's bytes next to the cache's.
 */
@RunWith(Parameterized.class)
public class SymbolTranslatingRecordTest extends AbstractCairoTest {
    // 10 entries take at most one 1 KiB page and a 256-byte hash map, besides the 256-byte page table.
    private static final int CAPPED_CACHE_CAPACITY = 10;
    // An open cache without entries takes its page table: 32 slots of 8 bytes.
    private static final long INITIAL_CACHE_SIZE = 256;
    private static final int MASTER_SYMBOL_COUNT = 20_000;
    // A page of a cache takes 256 slots of 4 bytes, for 256 consecutive master symbol keys.
    private static final long PAGE_SIZE = 1024;
    private static final int PAGE_SLOTS = 256;
    private static final int SLAVE_SYMBOL_COUNT = 10_000;
    private final boolean isCacheCapped;

    public SymbolTranslatingRecordTest(boolean isCacheCapped) {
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
            setProperty(PropertyKey.CAIRO_SQL_JOIN_SYMBOL_TRANSLATION_CACHE_CAPACITY, CAPPED_CACHE_CAPACITY);
        }
    }

    @Test
    public void testAsyncHashJoinGroupByReleasesCacheOnCursorClose() throws Exception {
        assertMemoryLeak(() -> {
            createTables(engine, sqlExecutionContext);
            final boolean isHashJoinGroupByEnabled = sqlExecutionContext.isParallelHashJoinGroupByEnabled();
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // These INNER and LEFT joins probe the master table, whose sym column holds 20,000 symbols.
                assertFusedCacheReleased(
                        compiler,
                        "SELECT count(), count(s.price), sum(s.price) FROM master m JOIN slave s ON (sym)",
                        """
                                count\tcount1\tsum
                                10000\t10000\t4.9995E7
                                """,
                        MASTER_SYMBOL_COUNT
                );
                assertFusedCacheReleased(
                        compiler,
                        "SELECT count(), count(s.price), sum(s.price) FROM master m LEFT JOIN slave s ON (sym)",
                        """
                                count\tcount1\tsum
                                20000\t10000\t4.9995E7
                                """,
                        MASTER_SYMBOL_COUNT
                );
                // A RIGHT join builds the table before it, here slave, and probes the table after it, here
                // master. It takes the fused plan only when its build table holds no more rows than its probe table.
                // FULL joins stay on the hash join factories, which testHashJoinsReleaseCachesOnCursorClose() covers.
                assertFusedCacheReleased(
                        compiler,
                        "SELECT count(), count(s.price), sum(s.price) FROM slave s RIGHT JOIN master m ON (sym)",
                        """
                                count\tcount1\tsum
                                20000\t10000\t4.9995E7
                                """,
                        MASTER_SYMBOL_COUNT
                );
                // This LEFT join builds master and probes slave, whose sym column holds 10,000 symbols.
                assertFusedCacheReleased(
                        compiler,
                        "SELECT count(), count(m.val), sum(s.price) FROM slave s LEFT JOIN master m ON (sym)",
                        """
                                count\tcount1\tsum
                                10000\t10000\t4.9995E7
                                """,
                        SLAVE_SYMBOL_COUNT
                );
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isHashJoinGroupByEnabled);
            }
        });
    }

    @Test
    public void testAsyncHorizonJoinProjectionSharesLookupMapAndReleasesCaches() throws Exception {
        assertMemoryLeak(() -> {
            final int wideColumns = 2_000;
            final StringBuilder wideCols = new StringBuilder();
            for (int c = 1; c < wideColumns - 1; c++) {
                wideCols.append(", c").append(c).append(" INT");
            }
            final String createWideMaster = "CREATE TABLE m_wide (s0 SYMBOL"
                    + wideCols
                    + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
            final String insertWideMaster = "INSERT INTO m_wide (s0, ts) SELECT ('s' || (x % 4))::SYMBOL, (x * 1_000_000)::TIMESTAMP FROM long_sequence(20)";
            final String createNarrowMaster = "CREATE TABLE m_narrow (s0 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
            final String insertNarrowMaster = "INSERT INTO m_narrow (s0, ts) SELECT ('s' || (x % 4))::SYMBOL, (x * 1_000_000)::TIMESTAMP FROM long_sequence(20)";
            final String createSlave = """
                    CREATE TABLE %s AS (
                        SELECT
                            ('s' || (3 - (x %% 4)))::SYMBOL t0,
                            ('s' || (3 - (x %% 4)))::SYMBOL t1,
                            ('s' || (3 - (x %% 4)))::SYMBOL t2,
                            x::DOUBLE price,
                            (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(8)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """;
            final String correctnessQuery = """
                    SELECT m.ts, m.s0, s1.price p1, s2.price p2, s3.price p3
                    FROM m_wide m
                    HORIZON JOIN s1 s1 ON (m.s0 = s1.t0 AND m.S0 = s1.t1 AND m.s0 = s1.t1)
                    HORIZON JOIN s2 s2 ON (m.s0 = s2.t0 AND m.S0 = s2.t1)
                    HORIZON JOIN s3 s3
                    LIST (0s) AS h
                    ORDER BY m.ts
                    """;
            final String allocQueryTemplate = """
                    SELECT m.*, s1.price p1, s2.price p2, s3.price p3, s4.price p4
                    FROM %s m
                    HORIZON JOIN s1 s1 ON (m.s0 = s1.t0 AND m.S0 = s1.t1)
                    HORIZON JOIN s2 s2 ON (m.s0 = s2.t0 AND m.S0 = s2.t1)
                    HORIZON JOIN s3 s3 ON (m.s0 = s3.t0 AND m.S0 = s3.t1)
                    HORIZON JOIN s4 s4 ON (m.s0 = s4.t0 AND m.S0 = s4.t1)
                    LIST (0s) AS h
                    """;

            final WorkerPool pool = new TestWorkerPool(8, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (eng, compiler, ctx) -> {
                        eng.execute(createWideMaster, ctx);
                        eng.execute(insertWideMaster, ctx);
                        eng.execute(createNarrowMaster, ctx);
                        eng.execute(insertNarrowMaster, ctx);
                        for (int s = 1; s <= 4; s++) {
                            eng.execute(createSlave.formatted("s" + s), ctx);
                        }
                        final StringBuilder serialResult = new StringBuilder();
                        ctx.setParallelHorizonJoinEnabled(false);
                        try (
                                RecordCursorFactory serialFactory = compiler.compile(correctnessQuery, ctx).getRecordCursorFactory();
                                RecordCursor serialCursor = serialFactory.getCursor(ctx)
                        ) {
                            TestUtils.assertFactoryInTree(serialFactory, HorizonJoinProjectionRecordCursorFactory.class, correctnessQuery);
                            println(serialFactory, serialCursor);
                            serialResult.append(sink);
                        }
                        ctx.setParallelHorizonJoinEnabled(true);
                        try (RecordCursorFactory factory = compiler.compile(correctnessQuery, ctx).getRecordCursorFactory()) {
                            TestUtils.assertFactoryInTree(factory, AsyncHorizonJoinProjectionRecordCursorFactory.class, correctnessQuery);
                            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                            for (int pass = 0; pass < 2; pass++) {
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    println(factory, cursor);
                                    TestUtils.assertEquals(serialResult, sink);
                                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) > baseline);
                                }
                                Assert.assertEquals(baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
                            }
                        }

                        final SqlExecutionContext ctx1 = new SqlExecutionContextImpl(eng, 1).with(AllowAllSecurityContext.INSTANCE);
                        final SqlExecutionContext ctx8 = new SqlExecutionContextImpl(eng, 8).with(AllowAllSecurityContext.INSTANCE);
                        final String wideQuery = allocQueryTemplate.formatted("m_wide");
                        final String narrowQuery = allocQueryTemplate.formatted("m_narrow");
                        final long wide1 = measureCompileAllocation(compiler, ctx1, wideQuery);
                        final long wide8 = measureCompileAllocation(compiler, ctx8, wideQuery);
                        final long narrow1 = measureCompileAllocation(compiler, ctx1, narrowQuery);
                        final long narrow8 = measureCompileAllocation(compiler, ctx8, narrowQuery);

                        // Adding 7 workers across 4 keyed slaves must not allocate 7 * 4 * (4 * 2_000) = 224 KB of
                        // duplicate columnToKeyIndex arrays when workers share ownerMatcher's lookup maps.
                        final long perWorkerWidthOverhead = (wide8 - wide1) - (narrow8 - narrow1);
                        Assert.assertTrue(
                                "expected shared columnToKeyIndex across projection workers, extra width allocation="
                                        + perWorkerWidthOverhead + " (wide1=" + wide1 + ", wide8=" + wide8
                                        + ", narrow1=" + narrow1 + ", narrow8=" + narrow8 + ")",
                                perWorkerWidthOverhead < 32_768
                        );
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testAsyncHorizonJoinReleasesCachesOnCursorClose() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        createTables(engine, sqlExecutionContext);
                        assertHorizonJoins(
                                compiler,
                                sqlExecutionContext,
                                AsyncHorizonJoinRecordCursorFactory.class,
                                AsyncHorizonJoinNotKeyedRecordCursorFactory.class,
                                AsyncMultiHorizonJoinRecordCursorFactory.class,
                                AsyncMultiHorizonJoinNotKeyedRecordCursorFactory.class
                        );
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testCacheStoresKeysPastCapacityInAllocatedPages() throws Exception {
        assertMemoryLeak(() -> {
            // The master rows hold the symbol keys 0 to 19,999 in ascending order. The slave table holds the
            // first 10,000 master symbols rotated by 1,000, so the master symbol key m < 10,000 translates to
            // the slave key (m + 9,000) % 10,000. Unlike the reverse order of createTables(), the rotation is
            // not its own inverse, so a cache that stored a master key under its slave key would return a
            // wrong translation for that key on the second pass.
            execute(
                    """
                            CREATE TABLE master AS (
                                SELECT ('s' || (x - 1))::SYMBOL sym, (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(%d)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """.formatted(MASTER_SYMBOL_COUNT)
            );
            execute(
                    """
                            CREATE TABLE slave AS (
                                SELECT ('s' || ((x - 1 + 1_000) %% %d))::SYMBOL sym, (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(%d)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """.formatted(SLAVE_SYMBOL_COUNT, SLAVE_SYMBOL_COUNT)
            );
            try (
                    RecordCursorFactory masterFactory = select("master");
                    RecordCursorFactory slaveFactory = select("slave");
                    RecordCursor masterCursor = masterFactory.getCursor(sqlExecutionContext);
                    RecordCursor slaveCursor = slaveFactory.getCursor(sqlExecutionContext);
                    // translates sym, the first column of both tables
                    SymbolTranslatingRecord record = new SymbolTranslatingRecord(
                            configuration,
                            masterFactory.getMetadata().getColumnCount(),
                            new int[]{0},
                            new int[]{0}
                    )
            ) {
                final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                final CountingSymbolTableSource masterSource = new CountingSymbolTableSource(masterCursor);
                record.initSources(masterSource, slaveCursor);
                final Record masterRecord = masterCursor.getRecord();
                record.of(masterRecord);
                final StaticSymbolTable slaveSymbolTable = (StaticSymbolTable) slaveCursor.getSymbolTable(0);
                long firstPassUsed = -1;
                for (int pass = 0; pass < 2; pass++) {
                    masterSource.valueOfCount = 0;
                    masterCursor.toTop();
                    int masterKey = 0;
                    while (masterCursor.hasNext()) {
                        // the master rows hold the symbol keys 0 to 19,999 in ascending order
                        Assert.assertEquals(masterKey, masterRecord.getInt(0));
                        Assert.assertEquals(
                                "pass " + pass + ", key " + masterKey,
                                slaveSymbolTable.keyOf(masterRecord.getSymA(0)),
                                record.getInt(0)
                        );
                        masterKey++;
                        if (pass == 1 && masterKey == PAGE_SLOTS) {
                            // the second pass reads the translations of the keys 0 to 255 from the cache,
                            // including the keys that arrived past the capacity
                            Assert.assertEquals(0, masterSource.valueOfCount);
                        }
                    }
                    Assert.assertEquals(MASTER_SYMBOL_COUNT, masterKey);
                    final long used = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline;
                    // the lookups past the capacity allocate nothing
                    if (isCacheCapped) {
                        Assert.assertEquals(INITIAL_CACHE_SIZE + PAGE_SIZE, used);
                    }
                    if (pass == 0) {
                        // each key misses the empty cache once
                        Assert.assertEquals(MASTER_SYMBOL_COUNT, masterSource.valueOfCount);
                        firstPassUsed = used;
                    } else {
                        // the second pass allocates nothing
                        Assert.assertEquals(firstPassUsed, used);
                        if (isCacheCapped) {
                            // The first 10 keys reach the capacity and take the page of keys 0 to 255. Past the
                            // capacity, the cache still stores the other keys of that page, since they cost no
                            // memory, and refuses the keys without a page, so only those miss again.
                            Assert.assertEquals(MASTER_SYMBOL_COUNT - PAGE_SLOTS, masterSource.valueOfCount);
                        } else {
                            Assert.assertEquals(0, masterSource.valueOfCount);
                        }
                    }
                }
                record.close();
                Assert.assertEquals(baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
            }
        });
    }

    @Test
    public void testFullFatHashJoinsReleaseCachesOnCursorClose() throws Exception {
        assertMemoryLeak(() -> {
            createTables(engine, sqlExecutionContext);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the compiler pool resets the flag when the compiler returns to the pool
                compiler.setFullFatJoins(true);
                assertHashJoins(
                        compiler,
                        HashJoinRecordCursorFactory.class,
                        HashOuterJoinRecordCursorFactory.class,
                        HashOuterJoinFilteredRecordCursorFactory.class
                );
            }
        });
    }

    @Test
    public void testHashJoinsReleaseCachesOnCursorClose() throws Exception {
        // The test targets the serial join, which the parallel hash join would replace. setUp()
        // copies the configuration's flag into the context, and the next setUp() restores it.
        sqlExecutionContext.setParallelHashJoinEnabled(false);
        assertMemoryLeak(() -> {
            createTables(engine, sqlExecutionContext);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertHashJoins(
                        compiler,
                        HashJoinLightRecordCursorFactory.class,
                        HashOuterJoinLightRecordCursorFactory.class,
                        HashOuterJoinFilteredLightRecordCursorFactory.class
                );
            }
        });
    }

    @Test
    public void testSyncHorizonJoinReleasesCachesOnCursorClose() throws Exception {
        // setUp() has already copied the configuration flag into the context, and the code
        // generator reads the context, so the test switches the context itself. The next
        // setUp() restores the flag from the configuration.
        sqlExecutionContext.setParallelHorizonJoinEnabled(false);
        assertMemoryLeak(() -> {
            createTables(engine, sqlExecutionContext);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertHorizonJoins(
                        compiler,
                        sqlExecutionContext,
                        HorizonJoinRecordCursorFactory.class,
                        HorizonJoinNotKeyedRecordCursorFactory.class,
                        MultiHorizonJoinRecordCursorFactory.class,
                        MultiHorizonJoinNotKeyedRecordCursorFactory.class
                );
            }
        });
    }

    @Test
    public void testDuplicateSymbolKeyPairAllocatesSingleCache() throws Exception {
        // When the same master and slave SYMBOL columns appear twice in the ON clause (e.g. different
        // letter cases), convertSymbolJoinKeysToInt() and HORIZON JOIN deduplicate the pair so only
        // one native DirectIntIntPagedMap translation cache opens instead of two.
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE slave AS (
                                SELECT ('s' || (10 - x))::SYMBOL sym, x::DOUBLE price, (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(10)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute(
                    """
                            CREATE TABLE master AS (
                                SELECT ('s' || (x - 1))::SYMBOL sym, (20_000_000 + x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(10)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            final long singleCacheInitialSize = 256;
            final String[] queries = {
                    "SELECT count(s.price) FROM master m ASOF JOIN slave s ON m.sym = s.sym AND m.SYM = s.sym",
                    "SELECT count(s.price) FROM master m HORIZON JOIN slave s ON (m.sym = s.sym AND m.SYM = s.sym) LIST (0s) AS h"
            };
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String query : queries) {
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            // Before iteration, only the open empty translation cache(s) occupy NATIVE_JOIN_MAP.
                            Assert.assertEquals(query, singleCacheInitialSize, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline);
                            println(factory, cursor);
                            TestUtils.assertEquals("count\n10\n", sink);
                        }
                        Assert.assertEquals(query, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
                    }
                }
            }
        });
    }

    @Test
    public void testCompactSequentialSyntheticIndices() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_synth (
                        pad0 INT,
                        s_a SYMBOL,
                        pad2 INT,
                        s_b SYMBOL,
                        pad4 INT
                    )
                    """);
            execute("""
                    INSERT INTO m_synth VALUES
                        (10, 'alpha', 20, 'beta', 30),
                        (11, NULL, 21, 'missing', 31)
                    """);
            execute("""
                    CREATE TABLE s_synth (
                        t0 SYMBOL,
                        t1 SYMBOL,
                        t2 SYMBOL
                    )
                    """);
            // Assign distinct symbol IDs per slave column for 'alpha' and 'beta'.
            execute("""
                    INSERT INTO s_synth VALUES
                        ('z0', 'beta', 'y0'),
                        ('beta', 'y1', 'y2'),
                        ('alpha', 'alpha', 'beta')
                    """);
            final int masterColumnCount = 5;
            // Interleaved real master indices -> lookup indices:
            //   i=0: s_b (3) -> t0 (0) at col 3
            //   i=1: s_b (3) -> t1 (1) at synthetic col 5
            //   i=2: s_a (1) -> t0 (0) at col 1
            //   i=3: s_b (3) -> t2 (2) at synthetic col 6
            //   i=4: s_a (1) -> t1 (1) at synthetic col 7
            final int[] masterCols = {3, 3, 1, 3, 1};
            final int[] slaveCols = {0, 1, 0, 2, 1};
            try (
                    RecordCursorFactory masterFactory = select("m_synth");
                    RecordCursorFactory slaveFactory = select("s_synth");
                    RecordCursor masterCursor = masterFactory.getCursor(sqlExecutionContext);
                    RecordCursor slaveCursor = slaveFactory.getCursor(sqlExecutionContext);
                    SymbolTranslatingRecord record = new SymbolTranslatingRecord(
                            configuration,
                            masterColumnCount,
                            masterCols,
                            slaveCols
                    )
            ) {
                record.initSources(masterCursor, slaveCursor);
                final Record base = masterCursor.getRecord();
                record.of(base);

                final StaticSymbolTable t0 = (StaticSymbolTable) slaveCursor.getSymbolTable(0);
                final StaticSymbolTable t1 = (StaticSymbolTable) slaveCursor.getSymbolTable(1);
                final StaticSymbolTable t2 = (StaticSymbolTable) slaveCursor.getSymbolTable(2);

                Assert.assertTrue(masterCursor.hasNext());
                record.resetNonExistentKeyFlag();
                // Non-key columns pass straight through.
                Assert.assertEquals(10, record.getInt(0));
                Assert.assertEquals(20, record.getInt(2));
                Assert.assertEquals(30, record.getInt(4));
                // Translated key columns use compact sequential indices 5, 6, 7.
                Assert.assertEquals(t0.keyOf("beta"), record.getInt(3));
                Assert.assertEquals(t1.keyOf("beta"), record.getInt(5));
                Assert.assertEquals(t0.keyOf("alpha"), record.getInt(1));
                Assert.assertEquals(t2.keyOf("beta"), record.getInt(6));
                Assert.assertEquals(t1.keyOf("alpha"), record.getInt(7));
                Assert.assertFalse(record.hadNonExistentKey());
                Assert.assertFalse(record.hasNonExistentKey());

                // Lookup table ends at masterColumnCount + extraCount (5 + 3 = 8), not sparse 3 + 2 * 5 + 1 = 14.
                try {
                    record.getInt(8);
                    Assert.fail("expected ArrayIndexOutOfBoundsException at compact bound 8");
                } catch (ArrayIndexOutOfBoundsException ignored) {
                }

                // Row 2: NULL passes through without setting hadNonExistentKey; 'missing' returns VALUE_NOT_FOUND.
                Assert.assertTrue(masterCursor.hasNext());
                record.resetNonExistentKeyFlag();
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, record.getInt(1));
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, record.getInt(7));
                Assert.assertFalse(record.hadNonExistentKey());
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, record.getInt(3));
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, record.getInt(5));
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, record.getInt(6));
                Assert.assertTrue(record.hadNonExistentKey());
                Assert.assertTrue(record.hasNonExistentKey());
                Assert.assertFalse(masterCursor.hasNext());
            }
        });
    }

    @Test
    public void testDuplicateSyntheticAndHashSymbolKeyPairs() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE s_dup (
                        t0 SYMBOL,
                        t1 SYMBOL,
                        t2 SYMBOL,
                        price DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_dup VALUES
                        ('z0', 'b', 'y0', 1.0, '2025-01-01T00:00:01Z'),
                        ('a', 'a', 'a', 10.0, '2025-01-01T00:00:02Z'),
                        ('b', 'b', 'b', 20.0, '2025-01-01T00:00:03Z'),
                        ('a', 'b', 'a', 99.0, '2025-01-01T00:00:04Z')
                    """);
            execute("""
                    CREATE TABLE m_dup (
                        sym SYMBOL,
                        sym2 SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_dup VALUES
                        ('a', 'a', '2025-01-01T00:00:05Z'),
                        ('b', 'b', '2025-01-01T00:00:06Z'),
                        ('c', 'c', '2025-01-01T00:00:07Z')
                    """);
            final boolean isHashJoinGroupByEnabled = sqlExecutionContext.isParallelHashJoinGroupByEnabled();
            final boolean isHashJoinEnabled = sqlExecutionContext.isParallelHashJoinEnabled();
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            // The HASH JOIN below targets the serial join's symbol key translation.
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // m.sym keys against three slave columns in four letter cases. The ASOF and HORIZON joins filter the
                // slave on t0 = t1 = t2 and key m.sym on one of them, so they translate it once and open 1 cache.
                final String[] syntheticQueries = {
                        "SELECT count(s.price), sum(s.price) FROM m_dup m ASOF JOIN s_dup s ON m.sym = s.t0 AND m.Sym = s.t1 AND m.SYM = s.t1 AND m.sYm = s.t2",
                        "SELECT count(s.price), sum(s.price) FROM m_dup m HORIZON JOIN s_dup s ON (m.sym = s.t0 AND m.Sym = s.t1 AND m.SYM = s.t1 AND m.sYm = s.t2) LIST (0s) AS h"
                };
                for (String query : syntheticQueries) {
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertEquals(query, INITIAL_CACHE_SIZE, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline);
                            println(factory, cursor);
                            TestUtils.assertEquals("count\tsum\n2\t30.0\n", sink);
                        }
                        Assert.assertEquals(query, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
                    }
                }
                // HASH JOIN deduplicates (m.sym, s.t0) alongside a distinct second key via addUniqueSymbolKeyPair(),
                // opening 2 caches instead of 3. Distinct casings on both sides keep all 3 keys past SqlOptimiser.
                final String hashQuery = "SELECT count(s.price), sum(s.price) FROM m_dup m JOIN s_dup s ON m.sym = s.t0 AND m.sym2 = s.t1 AND m.SYM = s.T0";
                try (RecordCursorFactory factory = compiler.compile(hashQuery, sqlExecutionContext).getRecordCursorFactory()) {
                    TestUtils.assertFactoryInTree(factory, HashJoinLightRecordCursorFactory.class, hashQuery);
                    final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(hashQuery, 2 * INITIAL_CACHE_SIZE, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline);
                        println(factory, cursor);
                        TestUtils.assertEquals("count\tsum\n2\t30.0\n", sink);
                    }
                    Assert.assertEquals(hashQuery, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
                }
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isHashJoinGroupByEnabled);
                sqlExecutionContext.setParallelHashJoinEnabled(isHashJoinEnabled);
            }
        });
    }

    @Test
    public void testSingleAllocationAndCompactMappingBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            final int wideColumnCount = 2_000;
            // Shapes that must allocate columnToKeyIndex exactly once (no Arrays.copyOf resize).
            final int[] n64WideWithDup = new int[64];
            for (int i = 0; i < 63; i++) {
                n64WideWithDup[i] = i * 20;
            }
            n64WideWithDup[63] = 20;

            final int[] n80InWindowWithDups = new int[80];
            for (int i = 0; i < 80; i++) {
                n80InWindowWithDups[i] = 128 + (i % 64);
            }

            final int[][] singleAllocCases = {
                    {0, 0},
                    {1_999, 1_999},
                    {0, 63, 0, 63},
                    {63, 62, 0, 63, 0},
                    {0, 64, 1_500, 0, 64, 1_500},
                    {64, 0, 64},
                    n64WideWithDup,
                    n80InWindowWithDups
            };

            try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final ThreadMXBean bean = scope.getBean();
                final long tid = Thread.currentThread().threadId();
                // Warm up constructor and DirectIntIntPagedMap classloading.
                for (int w = 0; w < 5; w++) {
                    try (SymbolTranslatingRecord ignored = new SymbolTranslatingRecord(configuration, wideColumnCount, new int[]{0, 0}, new int[]{0, 1})) {
                        Assert.assertNotNull(ignored);
                    }
                }
                for (int[] masterCols : singleAllocCases) {
                    final int k = masterCols.length;
                    final int[] slaveCols = new int[k];
                    final int[] distinctMasterCols = new int[k];
                    for (int i = 0; i < k; i++) {
                        slaveCols[i] = i;
                        distinctMasterCols[i] = i;
                    }
                    // Track min distinct and repeat allocations independently across a small sample
                    // so a one-time HotSpot C2 constant-pool string resolution on the test thread
                    // (for example, DirectIntIntPagedMap.<init> crossing Tier-4 mid-case) neither
                    // triggers a false positive nor hides a real double int[wideColumnCount] copy.
                    long minDistinctAlloc = Long.MAX_VALUE;
                    long minRepeatAlloc = Long.MAX_VALUE;
                    for (int sample = 0; sample < 8; sample++) {
                        final long distinctBefore = bean.getThreadAllocatedBytes(tid);
                        try (SymbolTranslatingRecord distinctRec = new SymbolTranslatingRecord(configuration, wideColumnCount, distinctMasterCols, slaveCols)) {
                            final long distinctAlloc = bean.getThreadAllocatedBytes(tid) - distinctBefore;
                            Assert.assertNotNull(distinctRec);
                            if (distinctAlloc < minDistinctAlloc) {
                                minDistinctAlloc = distinctAlloc;
                            }
                        }

                        final long repeatBefore = bean.getThreadAllocatedBytes(tid);
                        try (SymbolTranslatingRecord repeatRec = new SymbolTranslatingRecord(configuration, wideColumnCount, masterCols, slaveCols)) {
                            final long repeatAlloc = bean.getThreadAllocatedBytes(tid) - repeatBefore;
                            if (repeatAlloc < minRepeatAlloc) {
                                minRepeatAlloc = repeatAlloc;
                            }
                            if (sample == 0) {
                                assertExactMapping(wideColumnCount, masterCols, repeatRec);
                            }
                        }
                    }
                    // Extra slots add at most k * Integer.BYTES (+ alignment), never a full int[wideColumnCount] copy.
                    final long maxExpectedDelta = (long) k * Integer.BYTES + 64;
                    Assert.assertTrue(
                            "double allocation for k=" + k + ": repeat=" + minRepeatAlloc + ", distinct=" + minDistinctAlloc,
                            minRepeatAlloc - minDistinctAlloc <= maxExpectedDelta
                    );
                }
            }

            // Edge cases and linear fallback (n > 64 spanning > 64 columns, with and without repeats).
            final int[] n65WideDistinct = new int[65];
            final int[] n65WideWithDups = new int[65];
            for (int i = 0; i < 65; i++) {
                n65WideDistinct[i] = i * 20;
                n65WideWithDups[i] = i < 63 ? i * 20 : (i == 63 ? 0 : 62 * 20);
            }
            final int[][] boundaryCases = {
                    {},
                    {4},
                    {0, 64},
                    {63, 0},
                    n65WideDistinct,
                    n65WideWithDups
            };
            for (int[] masterCols : boundaryCases) {
                final int[] slaveCols = new int[masterCols.length];
                for (int i = 0; i < slaveCols.length; i++) {
                    slaveCols[i] = i;
                }
                final int colCount = masterCols.length <= 1 ? 5 : wideColumnCount;
                try (SymbolTranslatingRecord rec = new SymbolTranslatingRecord(configuration, colCount, masterCols, slaveCols)) {
                    assertExactMapping(colCount, masterCols, rec);
                }
            }
        });
    }

    @Test
    public void testTimeSeriesJoinsReleaseCachesOnCursorClose() throws Exception {
        assertMemoryLeak(() -> {
            createTables(engine, sqlExecutionContext);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertCachesReleased(
                        compiler,
                        sqlExecutionContext,
                        "SELECT count(), count(s.price), sum(s.price) FROM master m ASOF JOIN slave s ON (sym, sym2)",
                        """
                                count\tcount1\tsum
                                20000\t10000\t4.9995E7
                                """
                );
                assertCachesReleased(
                        compiler,
                        sqlExecutionContext,
                        "SELECT count(), count(s.price), sum(s.price) FROM master m LT JOIN slave s ON (sym, sym2)",
                        """
                                count\tcount1\tsum
                                20000\t10000\t4.9995E7
                                """
                );
                assertCachesReleased(
                        compiler,
                        sqlExecutionContext,
                        "SELECT /*+ asof_linear(m s) */ count(), count(s.price), sum(s.price) FROM master m ASOF JOIN slave s ON (sym, sym2)",
                        """
                                count\tcount1\tsum
                                20000\t10000\t4.9995E7
                                """
                );
                assertCachesReleased(
                        compiler,
                        sqlExecutionContext,
                        "SELECT /*+ asof_dense(m s) */ count(), count(s.price), sum(s.price) FROM master m ASOF JOIN slave s ON (sym, sym2)",
                        """
                                count\tcount1\tsum
                                20000\t10000\t4.9995E7
                                """
                );
                assertCachesReleased(
                        compiler,
                        sqlExecutionContext,
                        "SELECT count(), count(s.price), sum(s.price) FROM master m ASOF JOIN (slave WHERE price >= 0) s ON (sym, sym2)",
                        """
                                count\tcount1\tsum
                                20000\t10000\t4.9995E7
                                """
                );
            }
        });
    }

    private static void assertExactMapping(int masterColumnCount, int[] masterCols, SymbolTranslatingRecord record) {
        final int[] expected = new int[masterColumnCount + masterCols.length];
        Arrays.fill(expected, -1);
        int nextSynthetic = masterColumnCount;
        for (int i = 0; i < masterCols.length; i++) {
            final int col = masterCols[i];
            if (expected[col] < 0) {
                expected[col] = i;
            } else {
                expected[nextSynthetic++] = i;
            }
        }
        final int expectedLen = nextSynthetic;
        final SymbolTableSource masterSrc = new SymbolTableSource() {
            @Override
            public SymbolTable getSymbolTable(int col) {
                return newSymbolTable(col);
            }

            @Override
            public SymbolTable newSymbolTable(int col) {
                return new SymbolTable() {
                    @Override
                    public CharSequence valueBOf(int key) {
                        return Integer.toString(key);
                    }

                    @Override
                    public CharSequence valueOf(int key) {
                        return Integer.toString(key);
                    }
                };
            }
        };
        final SymbolTableSource slaveSrc = new SymbolTableSource() {
            @Override
            public SymbolTable getSymbolTable(int slaveCol) {
                return newSymbolTable(slaveCol);
            }

            @Override
            public SymbolTable newSymbolTable(int slaveCol) {
                return new StaticSymbolTable() {
                    @Override
                    public boolean containsNullValue() {
                        return false;
                    }

                    @Override
                    public int getSymbolCount() {
                        return 0;
                    }

                    @Override
                    public int keyOf(CharSequence value) {
                        // Encode slaveCol (= key index i) into the returned symbol key so each slot is distinct.
                        return 10_000 + slaveCol;
                    }

                    @Override
                    public CharSequence valueBOf(int key) {
                        return null;
                    }

                    @Override
                    public CharSequence valueOf(int key) {
                        return null;
                    }
                };
            }
        };
        record.initSources(masterSrc, slaveSrc);
        record.of(new Record() {
            @Override
            public int getInt(int col) {
                return col;
            }
        });
        for (int col = 0; col < expectedLen; col++) {
            final int expectedValue = expected[col] >= 0 ? 10_000 + expected[col] : col;
            Assert.assertEquals("col=" + col, expectedValue, record.getInt(col));
        }
        try {
            record.getInt(expectedLen);
            Assert.fail("expected ArrayIndexOutOfBoundsException at " + expectedLen);
        } catch (ArrayIndexOutOfBoundsException ignored) {
        }
    }

    private static long measureCompileAllocation(SqlCompiler compiler, SqlExecutionContext ctx, String query) throws Exception {
        for (int i = 0; i < 3; i++) {
            try (RecordCursorFactory warmup = compiler.compile(query, ctx).getRecordCursorFactory()) {
                Assert.assertNotNull(warmup);
            }
        }
        try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
            final ThreadMXBean bean = scope.getBean();
            final long tid = Thread.currentThread().threadId();
            final long before = bean.getThreadAllocatedBytes(tid);
            try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                final long allocated = bean.getThreadAllocatedBytes(tid) - before;
                TestUtils.assertFactoryInTree(factory, AsyncHorizonJoinProjectionRecordCursorFactory.class, query);
                return allocated;
            }
        }
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext sqlExecutionContext) throws Exception {
        // ASOF and LT joins take the SymbolTranslatingRecord path only for multi-column keys,
        // hence the constant sym2 column. The slave table inserts its symbols in reverse order, so that each master symbol key
        // maps to a different slave key, and holds only half of the master symbols. All slave rows precede the master rows.
        engine.execute(
                """
                        CREATE TABLE slave AS (
                            SELECT ('s' || (%d - x))::SYMBOL sym, 'k'::SYMBOL sym2, (%d - x)::DOUBLE price, (x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(%d)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """.formatted(SLAVE_SYMBOL_COUNT, SLAVE_SYMBOL_COUNT, SLAVE_SYMBOL_COUNT),
                sqlExecutionContext
        );
        engine.execute(
                """
                        CREATE TABLE master AS (
                            SELECT ('s' || (x - 1))::SYMBOL sym, 'k'::SYMBOL sym2, (x * 10_000)::DOUBLE val, (20_000_000_000 + x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(%d)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """.formatted(MASTER_SYMBOL_COUNT),
                sqlExecutionContext
        );
    }

    private void assertCachesReleased(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            String expected
    ) throws Exception {
        assertCachesReleased(compiler, sqlExecutionContext, query, expected, null);
    }

    private void assertCachesReleased(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            String expected,
            @Nullable Class<? extends RecordCursorFactory> expectedFactory
    ) throws Exception {
        assertCachesReleased(compiler, sqlExecutionContext, query, expected, expectedFactory, 1);
    }

    // slaveCount is the number of slave tables in the query; each translates the master keys with its own caches
    private void assertCachesReleased(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            String expected,
            @Nullable Class<? extends RecordCursorFactory> expectedFactory,
            int slaveCount
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
            if (expectedFactory != null) {
                // guards against a silent reroute to a factory that the test does not target
                TestUtils.assertFactoryInTree(factory, expectedFactory, query);
            }
            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
            // The second execution checks that the closed caches reopen and translate correctly.
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    TestUtils.assertEquals(expected, sink);
                    final long used = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline;
                    if (isCacheCapped) {
                        // Each cache takes at most 1,536 bytes, and a query opens at most 10 caches:
                        // one per slave for the owner and for each of the 4 workers of async HORIZON.
                        Assert.assertTrue(query + ", used: " + used, used > 0 && used <= 16 * 1024);
                    } else {
                        // the sym cache takes at least 10,000 translations of dense keys, which fill 40 pages of 1 KiB
                        Assert.assertTrue(query + ", used: " + used, used >= 40 * 1024);
                        // Each slave's caches hold at most the 20,000 dense master keys, which fill 79 pages.
                        // Async HORIZON splits the keys between the caches of the owner and the 4 workers by
                        // page frames of 5,000 rows (the 20,000 master rows over the pool's 4 workers), which
                        // touch 82 pages when counted per frame, and each cache adds a page table and a hash map
                        // of a few KiB for the keys that come before their page.
                        // That stays below 128 KiB per slave, while hash maps at load factor 0.5 take at least
                        // 16 bytes per key, over 156 KiB for those 10,000 translations.
                        Assert.assertTrue(query + ", used: " + used, used <= slaveCount * 128 * 1024);
                    }
                }
                Assert.assertEquals(query, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
            }
        }
    }

    // probeSymbolCount is the size of the probe input's symbol dictionary, which sizes the fused factory's cache
    private void assertFusedCacheReleased(
            SqlCompiler compiler,
            String query,
            String expected,
            int probeSymbolCount
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
            AsyncHashJoinGroupByAtom atom = null;
            for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
                if (f instanceof AsyncHashJoinGroupByRecordCursorFactory fused) {
                    atom = fused.getAtom();
                }
            }
            // guards against a silent reroute to a factory that the test does not target
            Assert.assertNotNull("expected AsyncHashJoinGroupByRecordCursorFactory in the factory tree: " + query, atom);
            final long cacheSize = (long) probeSymbolCount * Integer.BYTES;
            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP);
            // The second execution checks that the closed cache reopens.
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // getCursor() neither builds nor opens the cache: both wait for the first hasNext().
                    Assert.assertNull(query, atom.getFrozenBuild());
                    Assert.assertEquals(query, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
                    // a scalar aggregate returns one row
                    Assert.assertTrue(query, cursor.hasNext());
                    // The first hasNext() runs the build, opens the cache and then probes. The probe may copy
                    // the build's payload under the same tag: one DOUBLE column per build row in each of these
                    // queries. The counter holds exactly the build, the cache and that copy until the cursor closes.
                    final long copySize = atom.isPayloadCopied() ? atom.getFrozenBuild().getRowCount() * Double.BYTES : 0;
                    Assert.assertEquals(
                            query,
                            atom.getFrozenBuild().getSizeInBytes() + cacheSize + copySize,
                            Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP) - baseline
                    );
                    Assert.assertFalse(query, cursor.hasNext());
                }
                Assert.assertEquals(query, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
            }
            // the reopened cache translates the probe keys as the first one did
            assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(expected);
            Assert.assertEquals(query, baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP));
        }
    }

    private void assertHashJoins(
            SqlCompiler compiler,
            Class<? extends RecordCursorFactory> innerJoinFactory,
            Class<? extends RecordCursorFactory> outerJoinFactory,
            Class<? extends RecordCursorFactory> filteredOuterJoinFactory
    ) throws Exception {
        // The fused hash join GROUP BY factory takes the INNER, LEFT and RIGHT aggregates below when it is
        // enabled, so the test switches it off to keep the hash join factories whose caches it measures.
        // testAsyncHashJoinGroupByReleasesCacheOnCursorClose() covers the fused factory.
        final boolean isHashJoinGroupByEnabled = sqlExecutionContext.isParallelHashJoinGroupByEnabled();
        sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
        try {
            // INNER JOIN: only the master symbols present in the slave table match
            assertCachesReleased(
                    compiler,
                    sqlExecutionContext,
                    "SELECT count(), count(s.price), sum(s.price) FROM master m JOIN slave s ON (sym)",
                    """
                            count\tcount1\tsum
                            10000\t10000\t4.9995E7
                            """,
                    innerJoinFactory
            );
            assertCachesReleased(
                    compiler,
                    sqlExecutionContext,
                    "SELECT count(), count(s.price), sum(s.price) FROM master m LEFT JOIN slave s ON (sym)",
                    """
                            count\tcount1\tsum
                            20000\t10000\t4.9995E7
                            """,
                    outerJoinFactory
            );
            assertCachesReleased(
                    compiler,
                    sqlExecutionContext,
                    "SELECT count(), count(m.val), sum(s.price) FROM master m RIGHT JOIN slave s ON (sym)",
                    """
                            count\tcount1\tsum
                            10000\t10000\t4.9995E7
                            """,
                    outerJoinFactory
            );
            assertCachesReleased(
                    compiler,
                    sqlExecutionContext,
                    "SELECT count(), count(s.price), sum(s.price) FROM master m FULL JOIN slave s ON (sym)",
                    """
                            count\tcount1\tsum
                            20000\t10000\t4.9995E7
                            """,
                    outerJoinFactory
            );
            // extra join condition routes to the filtered hash outer join factories
            assertCachesReleased(
                    compiler,
                    sqlExecutionContext,
                    "SELECT count(), count(s.price), sum(s.price) FROM master m LEFT JOIN slave s ON m.sym = s.sym AND s.price < m.val",
                    """
                            count\tcount1\tsum
                            20000\t10000\t4.9995E7
                            """,
                    filteredOuterJoinFactory
            );
            assertCachesReleased(
                    compiler,
                    sqlExecutionContext,
                    "SELECT count(), count(s.price), sum(s.price) FROM master m FULL JOIN slave s ON m.sym = s.sym AND s.price < m.val",
                    """
                            count\tcount1\tsum
                            20000\t10000\t4.9995E7
                            """,
                    filteredOuterJoinFactory
            );
        } finally {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(isHashJoinGroupByEnabled);
        }
    }

    private void assertHorizonJoins(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            Class<? extends RecordCursorFactory> keyedFactory,
            Class<? extends RecordCursorFactory> notKeyedFactory,
            Class<? extends RecordCursorFactory> multiKeyedFactory,
            Class<? extends RecordCursorFactory> multiNotKeyedFactory
    ) throws Exception {
        assertCachesReleased(
                compiler,
                sqlExecutionContext,
                """
                        SELECT count(sym), sum(p) FROM (
                            SELECT m.sym, sum(s.price) p FROM master m HORIZON JOIN slave s ON (m.sym = s.sym) RANGE FROM 0s TO 0s STEP 1s AS h
                        )
                        """,
                """
                        count\tsum
                        20000\t4.9995E7
                        """,
                keyedFactory
        );
        assertCachesReleased(
                compiler,
                sqlExecutionContext,
                "SELECT count(s.price), sum(s.price) FROM master m HORIZON JOIN slave s ON (m.sym = s.sym) RANGE FROM 0s TO 0s STEP 1s AS h",
                """
                        count\tsum
                        10000\t4.9995E7
                        """,
                notKeyedFactory
        );
        assertCachesReleased(
                compiler,
                sqlExecutionContext,
                """
                        SELECT count(sym), sum(p) FROM (
                            SELECT m.sym, sum(s.price) p, count(s2.price) c FROM master m
                            HORIZON JOIN slave s ON (m.sym = s.sym) HORIZON JOIN slave s2 ON (m.sym = s2.sym)
                            RANGE FROM 0s TO 0s STEP 1s AS h
                        )
                        """,
                """
                        count\tsum
                        20000\t4.9995E7
                        """,
                multiKeyedFactory,
                2
        );
        assertCachesReleased(
                compiler,
                sqlExecutionContext,
                """
                        SELECT count(s.price), sum(s.price), count(s2.price) FROM master m
                        HORIZON JOIN slave s ON (m.sym = s.sym) HORIZON JOIN slave s2 ON (m.sym = s2.sym)
                        RANGE FROM 0s TO 0s STEP 1s AS h
                        """,
                """
                        count\tsum\tcount1
                        10000\t4.9995E7\t10000
                        """,
                multiNotKeyedFactory,
                2
        );
    }

    // Counts the master symbol table lookups: translate() makes one on each cache miss.
    private static class CountingSymbolTableSource implements SymbolTableSource {
        private final SymbolTableSource delegate;
        private int valueOfCount;

        private CountingSymbolTableSource(SymbolTableSource delegate) {
            this.delegate = delegate;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return delegate.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return new CountingSymbolTable(delegate.newSymbolTable(columnIndex));
        }

        private class CountingSymbolTable implements SymbolTable, QuietCloseable {
            private final SymbolTable delegate;

            private CountingSymbolTable(SymbolTable delegate) {
                this.delegate = delegate;
            }

            @Override
            public void close() {
                Misc.freeIfCloseable(delegate);
            }

            @Override
            public CharSequence valueBOf(int key) {
                return delegate.valueBOf(key);
            }

            @Override
            public CharSequence valueOf(int key) {
                valueOfCount++;
                return delegate.valueOf(key);
            }
        }
    }
}
