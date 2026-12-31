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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.SymbolMapSegments;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AbstractAsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.SymbolPatternIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Files;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class ParallelFilterTest extends AbstractCairoTest {
    private static final int PAGE_FRAME_COUNT = 4; // also used to set queue size, so must be a power of 2
    private static final int PAGE_FRAME_MAX_ROWS = 100;
    private static final int ROW_COUNT = PAGE_FRAME_COUNT * PAGE_FRAME_MAX_ROWS;
    private static final String expectedNegativeLimit = """
            v
            4039070554630775695
            3424747151763089683
            4290477379978201771
            3794031607724753525
            3745605868208843008
            3464609208866088600
            3513816850827798261
            3542505137180114151
            4169687421984608700
            3433721896286859656
            """;
    private static final String expectedPositiveLimit = """
            v
            3394168647660478011
            4086802474270249591
            3958193676455060057
            3619114107112892010
            3705833798044144433
            4238042693748641409
            3518554007419864093
            4014104627539596639
            3393210801760647293
            4099611147050818391
            """;
    private static final String expectedSymbolInCursorQueryLimit = """
            v\ts
            -9200716729349404576\tC
            -9199187235976552080\tC
            -9128506055317587235\tB
            -8960406850507339854\tC
            -8955092533521658248\tC
            -8930904012891908076\tC
            -8906871108655466881\tB
            -8889930662239044040\tC
            -8888027247206813045\tC
            -8845171937548005347\tC
            """;
    private static final String expectedSymbolNoLimit = """
            v
            3393210801760647293
            3394168647660478011
            3424747151763089683
            3433721896286859656
            3464609208866088600
            3513816850827798261
            3518554007419864093
            3542505137180114151
            3619114107112892010
            3669882909701240516
            3705833798044144433
            3745605868208843008
            3771494396743411509
            3794031607724753525
            3820631780839257855
            3944678179613436885
            3958193676455060057
            4014104627539596639
            4039070554630775695
            4086802474270249591
            4099611147050818391
            4160567228070722087
            4169687421984608700
            4238042693748641409
            4290477379978201771
            """;
    private static final String expectedVarcharNoLimit = """
            l\tv
            3342946432339528961\t^̈RɗT\uDBCE\uDF3F\u008E
            3349345766605440862\t
            3394168647660478011\t)|1u%2uL>gG8#3Ts
            3401443869949416748\t
            3433721896286859656\t?[麛P\uD9E8\uDEDE\uD931\uDF48ҽ\uDA01\uDE60
            3523446414305966840\t7yXx>K%H[ g0nHS\\
            3547449704743013886\tfT)D>XP?dYL
            3570175762165818271\t97hVO
            3571824131493518678\tA왋G&ُܵ9}\uD91F\uDCE8+\uDAAF\uDC59\uDAC8\uDE3B亲
            3585172908882940409\t
            3682423623919780100\tF~)xNm\\~Fwz;gR.G
            3739186870210598690\tB&LA.&g
            3780956794407111569\t
            3921912097533020222\tmH%/###`3g?
            3927079694554322589\tg\uECF9J9漫\uDBDB\uDDDB1fÄ}o輖NI
            4171842711013652287\t
            4290056275098552124\t=ܼDdjvsoߛ)*EB
            """;
    private static final String symbolInCursorQueryLimit = "select v, s from x where s::string::symbol in (select rnd_varchar('C', 'B') from long_sequence(100)) order by v limit 10";
    private static final String symbolQueryNegativeLimit = "select v from x where v > 3326086085493629941L and v < 4326086085493629941L limit -10";
    private static final String symbolQueryNoLimit = "select v from x where v > 3326086085493629941L and v < 4326086085493629941L order by v";
    private static final String symbolQueryPositiveLimit = "select v from x where v > 3326086085493629941L and v < 4326086085493629941L limit 10";
    private static final String symbolStaticInCursorQueryLimit = "select v, s from x where s in (select rnd_varchar('C', 'B') from long_sequence(100)) order by v limit 10";
    private static final String varcharQueryNoLimit = "select l, v from x where l > 3326086085493629941L and l < 4326086085493629941L order by l";
    private final boolean convertToParquet;
    private final Rnd rnd;

    public ParallelFilterTest() {
        this.rnd = TestUtils.generateRandom(LOG);
        this.convertToParquet = rnd.nextBoolean();
    }

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, PAGE_FRAME_MAX_ROWS);
        // We intentionally use small values for shard count and reduce
        // queue capacity to exhibit various edge cases.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1 + rnd.nextInt(4));
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, PAGE_FRAME_COUNT);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1 + rnd.nextInt(PAGE_FRAME_COUNT));
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1 + rnd.nextInt(16));
        super.setUp();
        inputRoot = root;
    }

    @Test
    public void testArrayFilter() throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE x (" +
                                    "  ts TIMESTAMP," +
                                    "  a double[][], " +
                                    "  b double[][] " +
                                    ") timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into x select x::timestamp, rnd_double_array(2), rnd_double_array(2) from long_sequence(50000)", sqlExecutionContext);
                    engine.execute("insert into x values (50001, ARRAY[[1,1],[2,2]], ARRAY[[1,1],[2,2]])", sqlExecutionContext);

                    assertQuery("select count() from x where a = b")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n1\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testNonDeterministicLimitMarksAsyncFilterNonDeterministic() throws Exception {
        WorkerPool pool = new TestWorkerPool(2, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE x (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    engine.execute("INSERT INTO x SELECT x, timestamp_sequence(0, 1_000_000) FROM long_sequence(100)", sqlExecutionContext);
                    final int[] jitModes = JitUtil.isJitSupported()
                            ? new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}
                            : new int[]{SqlJitMode.JIT_MODE_DISABLED};
                    // This test inspects LEGACY AbstractAsyncFilteredRecordCursorFactory limit metadata flags.
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try {
                        for (boolean isLegacy : new boolean[]{false, true}) {
                            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, Boolean.toString(isLegacy));
                            for (int jitMode : jitModes) {
                                sqlExecutionContext.setJitMode(jitMode);
                                try (RecordCursorFactory factory = engine.select("SELECT * FROM x WHERE v > 0 LIMIT 5", sqlExecutionContext)) {
                                    final RecordCursorFactory base = factory.getBaseFactory();
                                    Assert.assertTrue(base.implementsLimit());
                                    if (!isLegacy) {
                                        Assert.assertTrue(base instanceof AbstractAsyncFilteredRecordCursorFactory<?>);
                                    }
                                    Assert.assertFalse(base.isNonDeterministic());
                                    Assert.assertTrue(base.isLegacyStableWithinExecution());
                                }
                                try (RecordCursorFactory factory = engine.select("SELECT * FROM x WHERE v > 0 LIMIT now()::LONG % 5 + 1", sqlExecutionContext)) {
                                    final RecordCursorFactory base = factory.getBaseFactory();
                                    Assert.assertTrue(base.implementsLimit());
                                    if (!isLegacy) {
                                        Assert.assertTrue(base instanceof AbstractAsyncFilteredRecordCursorFactory<?>);
                                    }
                                    Assert.assertTrue(base.isNonDeterministic());
                                    if (isLegacy) {
                                        Assert.assertTrue(base.isLegacyStableWithinExecution());
                                    }
                                }
                                try (RecordCursorFactory factory = engine.select("SELECT * FROM x WHERE v > 0 LIMIT -(now()::LONG % 5 + 1)", sqlExecutionContext)) {
                                    final RecordCursorFactory base = factory.getBaseFactory();
                                    Assert.assertTrue(base.implementsLimit());
                                    if (!isLegacy) {
                                        Assert.assertTrue(base instanceof AbstractAsyncFilteredRecordCursorFactory<?>);
                                    }
                                    Assert.assertTrue(base.isNonDeterministic());
                                    if (isLegacy) {
                                        Assert.assertTrue(base.isLegacyStableWithinExecution());
                                    }
                                }
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
                    }
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testAsyncOffloadNegativeLimitTimeoutWithJitEnabled() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_ENABLED));
        testAsyncOffloadTimeout("select s from x where v > 3326086085493629941L and v < 4326086085493629941L and s = 'A' limit -100");
    }

    @Test
    public void testAsyncOffloadNegativeLimitTimeoutWithoutJit() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        testAsyncOffloadTimeout("select s from x where v > 3326086085493629941L and v < 4326086085493629941L and s = 'A' limit -100");
    }

    @Test
    public void testAsyncOffloadTimeoutWithJitEnabled() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_ENABLED));
        testAsyncOffloadTimeout("x where v > 3326086085493629941L and v < 4326086085493629941L and s = 'A' order by v");
    }

    @Test
    public void testAsyncOffloadTimeoutWithoutJit() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        testAsyncOffloadTimeout("x where v > 3326086085493629941L and v < 4326086085493629941L and s = 'A' order by v");
    }

    @Test
    public void testAsyncSubQueryWithFilterOnIndexedSymbol() throws Exception {
        testAsyncSubQueryWithFilter(
                "SELECT count(*) " +
                        "FROM price " +
                        "WHERE type IN (SELECT id FROM mapping WHERE ext in ('s1', 's2') and substring(ext,2,1) = '1')"
        );
    }

    @Test
    public void testAsyncSubQueryWithFilterOnLatestBy() throws Exception {
        testAsyncSubQueryWithFilter(
                "SELECT count(*) " +
                        "FROM price " +
                        "WHERE type IN (SELECT id FROM mapping WHERE ext in ('s1'))"
        );
    }

    @Test
    public void testAsyncSubQueryWithFilterOnSymbol() throws Exception {
        testAsyncSubQueryWithFilter(
                "SELECT count(*) " +
                        "FROM price " +
                        "WHERE type IN (SELECT id FROM mapping WHERE ext in ('s1'))"
        );
    }

    @Test
    public void testAsyncTimestampSubQueryWithEqFilter() throws Exception {
        String query = "select * from x where ts2 = (select min(ts) from x)";
        String expected = """
                ts\tts2\tid
                1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1
                """;

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE x (" +
                                    "  ts TIMESTAMP," +
                                    "  ts2 TIMESTAMP," +
                                    "  id long" +
                                    ") timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into x select x::timestamp, x::timestamp, x from long_sequence(100000)", sqlExecutionContext);

                    assertQuery(query)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns(expected);
                },
                configuration,
                LOG
        );

    }

    @Test
    public void testCastToSymbolInParallelFilter() throws Exception {
        // Cast-to-symbol functions maintain a mutable hash-map symbol cache, so they're thread-unsafe.
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute(
                            "CREATE TABLE x (ts TIMESTAMP, iv INT, lv LONG) timestamp(ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute(
                            "INSERT INTO x SELECT x::timestamp, x::int, x FROM long_sequence(" + (1000 * PAGE_FRAME_MAX_ROWS) + ")",
                            sqlExecutionContext
                    );
                    assertQuery("SELECT count(*) FROM x WHERE length((iv)::SYMBOL) < 4")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: length(iv::SYMBOL) < 4")
                            .returns("count\n999\n");
                    assertQuery("SELECT count(*) FROM x WHERE length((lv)::SYMBOL) < 4")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: length(lv::SYMBOL) < 4")
                            .returns("count\n999\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testCharAsStringInParallelFilter() throws Exception {
        // A CHAR column converts to text through its own buffers, so each worker reads it through its own clone.
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute("CREATE TABLE x (ts TIMESTAMP, c CHAR) timestamp(ts) PARTITION BY DAY;", sqlExecutionContext);
                    engine.execute(
                            "INSERT INTO x SELECT x::timestamp, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::char FROM long_sequence("
                                    + (1000 * PAGE_FRAME_MAX_ROWS) + ")",
                            sqlExecutionContext
                    );
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setStr(0, "a");
                    assertQuery("SELECT count(*) FROM x WHERE c::string = $1")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: c::STRING = $1")
                            .returns("count\n50000\n");
                    assertQuery("SELECT count(*) FROM x WHERE concat(c, 'z') = 'az'")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: concat(c, 'z') = 'az'")
                            .returns("count\n50000\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testParallelFilterOverLargeParquetRowGroups() throws Exception {
        // Each parquet row group (1000 rows) exceeds page.frame.max.rows (100) and stays one frame.
        // The async filter must return exactly the rows the native scan returns.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute("CREATE TABLE x (v LONG, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY", sqlExecutionContext);
                    // 5000 rows in 2024-01-01 => 5 parquet row groups of 1000
                    engine.execute(
                            "INSERT INTO x SELECT x, timestamp_sequence('2024-01-01', 1000000) FROM long_sequence(5000)",
                            sqlExecutionContext
                    );
                    // a sentinel in a second partition keeps 2024-01-01 non-active so it can be converted
                    engine.execute("INSERT INTO x VALUES (-1, '2024-01-02T00:00:00.000000Z')", sqlExecutionContext);

                    // Three drain paths over the same row groups: a full forward scan, an offset scan
                    // (skipRows across frames), and a reversed scan (negative-limit async filter over the
                    // backward page-frame cursor).
                    final String fwdQuery = "SELECT v FROM x WHERE ts in '2024-01-01' AND v % 7 = 0";
                    final String offsetQuery = "SELECT v FROM x WHERE ts in '2024-01-01' AND v % 7 = 0 LIMIT 25, 75";
                    final String bwdQuery = "SELECT v FROM x WHERE ts in '2024-01-01' AND v % 7 = 0 LIMIT -50";
                    assertQuery(fwdQuery)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Interval Scan", "filter: v % 7 = 0")
                            .assertsPlanContaining("Async");

                    final StringSink fwdOracle = new StringSink();
                    final StringSink offsetOracle = new StringSink();
                    final StringSink bwdOracle = new StringSink();
                    dumpLongColumn(compiler, sqlExecutionContext, fwdQuery, fwdOracle);
                    dumpLongColumn(compiler, sqlExecutionContext, offsetQuery, offsetOracle);
                    dumpLongColumn(compiler, sqlExecutionContext, bwdQuery, bwdOracle);

                    engine.execute("ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", sqlExecutionContext);

                    final StringSink fwdActual = new StringSink();
                    final StringSink offsetActual = new StringSink();
                    final StringSink bwdActual = new StringSink();
                    dumpLongColumn(compiler, sqlExecutionContext, fwdQuery, fwdActual);
                    dumpLongColumn(compiler, sqlExecutionContext, offsetQuery, offsetActual);
                    dumpLongColumn(compiler, sqlExecutionContext, bwdQuery, bwdActual);

                    Assert.assertTrue("expected at least one matching row", fwdOracle.length() > 0);
                    TestUtils.assertEquals(fwdOracle, fwdActual);
                    TestUtils.assertEquals(offsetOracle, offsetActual);
                    TestUtils.assertEquals(bwdOracle, bwdActual);
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testCountJitDisabled() throws Exception {
        testCount(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testCountJitEnabled() throws Exception {
        testCount(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testCountJitForceScalar() throws Exception {
        testCount(SqlJitMode.JIT_MODE_FORCE_SCALAR);
    }

    @Test
    public void testDateParsingInParallelFilter() throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute(
                            "CREATE TABLE x AS (" +
                                    "SELECT " +
                                    "'2026年07月22日'::varchar date_value, " +
                                    "'2026年07月22日 13:17:26'::varchar timestamp_value, " +
                                    "'2026-07-22'::varchar ascii_date_value, " +
                                    "'2026-07-22 13:17:26'::varchar ascii_timestamp_value " +
                                    "FROM long_sequence(" + ROW_COUNT + "))",
                            sqlExecutionContext
                    );
                    final String utf8Query = "SELECT count() FROM x " +
                            "WHERE to_date(date_value, 'yyyy年MM月dd日') = '2026-07-22'::date " +
                            "AND to_timestamp(timestamp_value, 'yyyy年MM月dd日 HH:mm:ss') " +
                            "= '2026-07-22T13:17:26'::timestamp";
                    final String asciiFilter =
                            "to_date(ascii_date_value, 'yyyy-MM-dd') = '2026-07-22'::date " +
                                    "AND to_timestamp(ascii_timestamp_value, 'yyyy-MM-dd HH:mm:ss') " +
                                    "= '2026-07-22T13:17:26'::timestamp";
                    final String asciiQuery = "SELECT count() FROM x WHERE " + asciiFilter;

                    assertQuery(utf8Query)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Group By", "Table Scan", "to_date(date_value,")
                            .assertsPlanContaining("Async Filter workers: 4");
                    assertQuery(utf8Query)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n" + ROW_COUNT + "\n");
                    assertQuery(asciiQuery)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Group By", "Table Scan", "to_date(ascii_date_value,")
                            .assertsPlanContaining("Async Filter workers: 4");
                    // AsyncFilteredRecordCursorFactory is a LEGACY parallel filter factory; BATCH executes the filter inside Table Scan.
                    if (sqlExecutionContext.getQueryEngine() == QueryEngine.LEGACY) {
                        try (RecordCursorFactory factory = engine.select("SELECT * FROM x WHERE " + asciiFilter, sqlExecutionContext)) {
                            Assert.assertTrue(factory.getBaseFactory() instanceof AsyncFilteredRecordCursorFactory);
                            final AsyncFilteredRecordCursorFactory base = (AsyncFilteredRecordCursorFactory) factory.getBaseFactory();
                            Assert.assertSame(base.getAtom().getFilter(-1), base.getAtom().getFilter(0));
                        }
                    }
                    assertQuery(asciiQuery)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n" + ROW_COUNT + "\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testDateVariableIntervalInParallelFilterFollowsClock() throws Exception {
        // The per-worker filters of an interval IN share the intervals and the compiled tick expression the binder
        // parsed once, and evaluate the expression against the "now" of each execution at the same time.
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE x (tm TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    // tm is 2024-01-01 plus x % 3 days: 33_334 rows on 2024-01-02, 33_333 on 2024-01-03.
                    engine.execute(
                            "INSERT INTO x SELECT dateadd('d', (x % 3)::INT, '2024-01-01'::TIMESTAMP), x::TIMESTAMP FROM long_sequence("
                                    + (1000 * PAGE_FRAME_MAX_ROWS) + ")",
                            sqlExecutionContext
                    );
                    try {
                        for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_DISABLED}) {
                            sqlExecutionContext.setJitMode(mode);
                            // A text cast to VARCHAR compiles as the literal does.
                            for (String filter : new String[]{"tm IN '$today'", "tm IN ('$today')", "tm IN '[$yesterday, $today]#tue,wed'", "tm IN '$today'::VARCHAR"}) {
                                final String query = "SELECT count() FROM x WHERE " + filter;
                                final boolean isJit = mode != SqlJitMode.JIT_MODE_DISABLED;
                                assertQuery(query)
                                        .withEngine(engine)
                                        .withContext(sqlExecutionContext)
                                        .noLeakCheck()
                                        .withBatchPlanContaining("Table Scan", "filter: tm IN (")
                                        .assertsPlanContaining(isJit ? "Async JIT Filter workers: 4" : "Async Filter workers: 4");
                                setCurrentMicros(Micros.toMicros(2024, 1, 2, 1, 0));
                                sqlExecutionContext.initNow();
                                try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
                                    assertFactory(factory).withEngine(engine).withContext(sqlExecutionContext).noLeakCheck()
                                            .noRandomAccess().expectSize().returns("count\n33334\n");
                                    setCurrentMicros(Micros.toMicros(2024, 1, 3, 1, 0));
                                    sqlExecutionContext.initNow();
                                    assertFactory(factory).withEngine(engine).withContext(sqlExecutionContext).noLeakCheck()
                                            .noRandomAccess().expectSize().returns(filter.contains("yesterday") ? "count\n66667\n" : "count\n33333\n");
                                }
                            }
                            assertQuery("SELECT count() FROM x WHERE tm IN '2024-01-02'")
                                    .withEngine(engine)
                                    .withContext(sqlExecutionContext)
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n33334\n");
                        }
                    } finally {
                        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    }
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testEarlyCursorClose() throws Exception {
        // This scenario used to lead to an NPE on `circuitBreaker.cancelledFlag` access in PageFrameReduceJob.
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE x (" +
                                    "  ts TIMESTAMP," +
                                    "  id long" +
                                    ") timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    // We want a lot of page frames, so that reduce jobs have enough tasks to do.
                    engine.execute("insert into x select x::timestamp, x from long_sequence(" + (1000 * PAGE_FRAME_MAX_ROWS) + ")", sqlExecutionContext);

                    // A special CB is needed to be able to track NPEs since otherwise the exception will come unnoticed.
                    final NpeCountingAtomicBooleanCircuitBreaker npeCountingCircuitBreaker = new NpeCountingAtomicBooleanCircuitBreaker(engine);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(npeCountingCircuitBreaker);

                    try (RecordCursorFactory factory = compiler.compile("x where id != -1;", sqlExecutionContext).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            // Trigger parallel filter and call it a day. The cursor will be closed early.
                            Assert.assertTrue(cursor.hasNext());
                        }
                    }

                    Assert.assertEquals(0, npeCountingCircuitBreaker.npeCounter.get());
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testKeyedCaseWithEqualityConstant() throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE tab AS (SELECT (x * 60_000_000)::timestamp ts, x % 3 k FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    assertQuery("SELECT count(*) FROM tab WHERE CASE k WHEN 1.5 THEN false WHEN 1 THEN true ELSE false END")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count
                                    3334
                                    """);
                    assertQuery("SELECT count(*) FROM tab WHERE switch(rnd_int(1, 2, 0), 1, true, 2, true, 1.5, false, false)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count
                                    10000
                                    """);
                    assertQuery("SELECT CASE k WHEN 1.5 THEN 'fraction' WHEN 1 THEN 'one' ELSE 'other' END g, count(*) FROM tab ORDER BY g")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    g\tcount
                                    one\t3334
                                    other\t6666
                                    """);
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testEqDecimal() throws Exception {
        // Decimal is not yet supported in Parquet
        Assume.assumeFalse(convertToParquet);
        testEqDecimal(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testEqStrFunctionFactory() throws Exception {
        final int threadCount = 4;
        final int workerCount = 4;

        WorkerPool pool = new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE 'test1' " +
                                    "(column1 SYMBOL capacity 256 CACHE index capacity 256, timestamp TIMESTAMP) " +
                                    "timestamp (timestamp) PARTITION BY HOUR",
                            sqlExecutionContext
                    );

                    final int numOfRows = 2000;
                    for (int i = 0; i < numOfRows; i++) {
                        final int seconds = i % 60;
                        CharSequence insertSql = "INSERT INTO test1 (column1, timestamp) " +
                                "VALUES ('0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c', '2022-08-28T06:25:"
                                + (seconds < 10 ? "0" + seconds : String.valueOf(seconds)) + "Z')";
                        engine.execute(insertSql, sqlExecutionContext);
                    }

                    if (convertToParquet) {
                        engine.execute(
                                "alter table test1 convert partition to parquet where timestamp >= 0",
                                sqlExecutionContext
                        );
                    }

                    final String query = "SELECT column1 FROM test1 WHERE to_lowercase(column1) = '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c'";

                    final RecordCursorFactory[] factories = new RecordCursorFactory[threadCount];
                    for (int i = 0; i < threadCount; i++) {
                        // Each factory should use a dedicated compiler instance, so that they don't
                        // share the same reduce task local pool in the SqlCodeGenerator.
                        factories[i] = engine.select(query, sqlExecutionContext);
                    }

                    final AtomicInteger errors = new AtomicInteger();
                    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    final SOCountDownLatch haltLatch = new SOCountDownLatch(threadCount);
                    for (int i = 0; i < threadCount; i++) {
                        final int finalI = i;
                        new Thread(() -> {
                            TestUtils.await(barrier);

                            final RecordCursorFactory factory = factories[finalI];
                            try (SqlExecutionContext threadCtx = TestUtils.createSqlExecutionCtx(engine, workerCount);
                                 RecordCursor cursor = factory.getCursor(threadCtx)) {
                                // BatchRecordCursorFactory streams batches sequentially and does not expose random access.
                                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                                    Assert.assertTrue(factory.recordCursorSupportsRandomAccess());
                                }
                                cursor.toTop();
                                final Record record = cursor.getRecord();
                                int rowCount = 0;
                                while (cursor.hasNext()) {
                                    rowCount++;
                                    TestUtils.assertEquals("0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c", record.getSymA(0));
                                }
                                Assert.assertEquals(numOfRows, rowCount);
                            } catch (Throwable e) {
                                e.printStackTrace(System.err);
                                errors.incrementAndGet();
                            } finally {
                                Path.clearThreadLocals();
                                haltLatch.countDown();
                            }
                        }).start();
                    }

                    haltLatch.await();

                    Misc.free(factories);
                    Assert.assertEquals(0, errors.get());
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testHammerWorkStealing() throws Exception {
        // Here we're stress-testing work stealing, so no shared workers and no reduce jobs.
        final int threadCount = 4;
        final int iterations = 1000;

        assertMemoryLeak(() -> {
            engine.execute(
                    "CREATE TABLE 'x' (ts timestamp, id long) TIMESTAMP(ts) PARTITION BY DAY;",
                    sqlExecutionContext
            );
            // We want tasks from different queries to interleave within the queue,
            // so generate only `PAGE_FRAME_COUNT / 2` page frames.
            engine.execute(
                    "insert into x select x::timestamp, x from long_sequence(" + ((PAGE_FRAME_COUNT / 2) * PAGE_FRAME_MAX_ROWS) + ")",
                    sqlExecutionContext
            );

            final String query = "SELECT count() FROM x WHERE id > 42;";

            final RecordCursorFactory[] factories = new RecordCursorFactory[threadCount];
            for (int i = 0; i < threadCount; i++) {
                // Each factory should use a dedicated compiler instance, so that they don't
                // share the same reduce task local pool in the SqlCodeGenerator.
                factories[i] = engine.select(query, sqlExecutionContext);
            }

            final AtomicInteger errors = new AtomicInteger();
            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final SOCountDownLatch haltLatch = new SOCountDownLatch(threadCount);
            for (int i = 0; i < threadCount; i++) {
                final int finalI = i;
                new Thread(() -> {
                    TestUtils.await(barrier);

                    final RecordCursorFactory factory = factories[finalI];
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine)) {
                        // Make sure to use atomic CB instead of the default test no-op.
                        ctx.setUseSimpleCircuitBreaker(true);
                        for (int j = 0; j < iterations; j++) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                final Record record = cursor.getRecord();
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(158, record.getLong(0));
                                Assert.assertFalse(cursor.hasNext());
                            } catch (Throwable e) {
                                e.printStackTrace(System.err);
                                errors.incrementAndGet();
                            }
                        }
                    } finally {
                        Path.clearThreadLocals();
                        haltLatch.countDown();
                    }
                }).start();
            }

            haltLatch.await();

            Misc.free(factories);
            Assert.assertEquals(0, errors.get());
        });
    }

    @Test
    public void testInAndInTimestampJitDisabled() throws Exception {
        testInAndInTimestamp(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testInAndInTimestampJitEnabled() throws Exception {
        testInAndInTimestamp(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testInJitDisabled() throws Exception {
        testIn(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testInJitEnabled() throws Exception {
        testIn(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testInTimestampJitDisabled() throws Exception {
        testInTimestamp(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testInTimestampJitEnabled() throws Exception {
        testInTimestamp(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testLong256FunctionsInParallelFilter() throws Exception {
        // AbstractCastToLong256Function and LongsToLong256Function each return
        // a shared Long256Impl, so they're thread-unsafe.
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute(
                            "CREATE TABLE x (ts TIMESTAMP, iv INT) timestamp(ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute(
                            "INSERT INTO x SELECT x::timestamp, x::int FROM long_sequence(" + (1000 * PAGE_FRAME_MAX_ROWS) + ")",
                            sqlExecutionContext
                    );
                    assertQuery("SELECT count(*) FROM x WHERE (abs(iv))::LONG256 != (iv)::LONG256")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");
                    assertQuery("SELECT count(*) FROM x WHERE (iv)::LONG256 != to_long256(iv::long, 0, 0, 0)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testParallelStressSymbolEnablePreTouch() throws Exception {
        testParallelStressSymbol(
                "select /*+ ENABLE_PRE_TOUCH(x) */ * from x where v > 3326086085493629941L and v < 4326086085493629941L and s ~ 'A' order by v",
                """
                        v\ts
                        3393210801760647293\tA
                        3433721896286859656\tA
                        3619114107112892010\tA
                        3669882909701240516\tA
                        3820631780839257855\tA
                        4039070554630775695\tA
                        4290477379978201771\tA
                        """,
                4,
                1,
                SqlJitMode.JIT_MODE_DISABLED
        );
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersJitDisabled() throws Exception {
        testParallelStressSymbol(symbolQueryNoLimit, expectedSymbolNoLimit, 4, 4, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testParallelStressSymbol(symbolQueryNoLimit, expectedSymbolNoLimit, 4, 4, SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersNegativeLimitJitDisabled() throws Exception {
        testParallelStressSymbol(symbolQueryNegativeLimit, expectedNegativeLimit, 4, 4, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersNegativeLimitJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testParallelStressSymbol(symbolQueryNegativeLimit, expectedNegativeLimit, 4, 4, SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersNonStaticSymbolInVarcharCursorJitDisabled() throws Exception {
        testParallelStressSymbol(symbolInCursorQueryLimit, expectedSymbolInCursorQueryLimit, 4, 4, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersPositiveLimitJitDisabled() throws Exception {
        testParallelStressSymbol(symbolQueryPositiveLimit, expectedPositiveLimit, 4, 4, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersPositiveLimitJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testParallelStressSymbol(symbolQueryPositiveLimit, expectedPositiveLimit, 4, 4, SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsMultipleWorkersSymbolInVarcharCursorJitDisabled() throws Exception {
        testParallelStressSymbol(symbolStaticInCursorQueryLimit, expectedSymbolInCursorQueryLimit, 4, 4, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsSingleWorkerJitDisabled() throws Exception {
        testParallelStressSymbol(symbolQueryNoLimit, expectedSymbolNoLimit, 1, 4, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressSymbolMultipleThreadsSingleWorkerJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testParallelStressSymbol(symbolQueryNoLimit, expectedSymbolNoLimit, 1, 4, SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testParallelStressSymbolSingleThreadMultipleWorkersJitDisabled() throws Exception {
        testParallelStressSymbol(symbolQueryNoLimit, expectedSymbolNoLimit, 4, 1, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressSymbolSingleThreadMultipleWorkersJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testParallelStressSymbol(symbolQueryNoLimit, expectedSymbolNoLimit, 4, 1, SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testParallelStressSymbolSingleThreadMultipleWorkersSymbolValueFilter() throws Exception {
        testParallelStressSymbol(
                "x where v > 3326086085493629941L and v < 4326086085493629941L and s ~ 'A' order by v",
                """
                        v\ts
                        3393210801760647293\tA
                        3433721896286859656\tA
                        3619114107112892010\tA
                        3669882909701240516\tA
                        3820631780839257855\tA
                        4039070554630775695\tA
                        4290477379978201771\tA
                        """,
                4,
                1,
                SqlJitMode.JIT_MODE_DISABLED
        );
    }

    @Test
    public void testParallelStressVarcharMultipleThreadsMultipleWorkersJitDisabled() throws Exception {
        testParallelStressVarchar(varcharQueryNoLimit, expectedVarcharNoLimit, 4, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressVarcharMultipleThreadsMultipleWorkersJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testParallelStressVarchar(varcharQueryNoLimit, expectedVarcharNoLimit, 4, SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testParallelStressVarcharSingleThreadMultipleWorkersJitDisabled() throws Exception {
        testParallelStressVarchar(varcharQueryNoLimit, expectedVarcharNoLimit, 1, SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testParallelStressVarcharSingleThreadMultipleWorkersJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testParallelStressVarchar(varcharQueryNoLimit, expectedVarcharNoLimit, 1, SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testParallelStressVarcharSingleThreadMultipleWorkersSymbolValueFilter() throws Exception {
        testParallelStressVarchar(
                "x where l > 3326086085493629941L and l < 4326086085493629941L and v = 'A왋G&ُܵ9}\uD91F\uDCE8+\uDAAF\uDC59\uDAC8\uDE3B亲' order by l",
                """
                        l\tv
                        3571824131493518678\tA왋G&ُܵ9}\uD91F\uDCE8+\uDAAF\uDC59\uDAC8\uDE3B亲
                        """,
                1,
                SqlJitMode.JIT_MODE_DISABLED
        );
    }

    @Test
    public void testReadParquet() throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE price (" +
                                    "  ts TIMESTAMP," +
                                    "  type SYMBOL," +
                                    "  value DOUBLE" +
                                    ") timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into price select x::timestamp, 't' || (x%5), rnd_double() from long_sequence(50000)", sqlExecutionContext);

                    try (
                            Path path = new Path();
                            PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                            TableReader reader = engine.getReader("price")
                    ) {
                        path.of(root).concat("price.parquet");
                        PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                        PartitionEncoder.encodeWithOptions(
                                partitionDescriptor,
                                path,
                                ParquetCompression.COMPRESSION_UNCOMPRESSED,
                                true,
                                true,
                                PAGE_FRAME_MAX_ROWS,
                                0,
                                ParquetVersion.PARQUET_VERSION_V1,
                                0.0
                        );
                        Assert.assertTrue(Files.exists(path.$()));

                        assertQuery("select count() from read_parquet('price.parquet') where value > 0.5")
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n25139\n");
                    }
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testRuntimeConstantArgumentsReachWorkerFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k INT, s STRING, sym SYMBOL, x DOUBLE, y DOUBLE, j VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00', 1, 'a', 'a', 1.0, 1.0, '{"a":1,"b":2}'),
                    ('2024-01-01T00:00:01', 2, 'b', 'b', 2.5, 2.5, '{"a":3,"b":4}'),
                    ('2024-01-01T00:00:03', 3, 'c', 'c', 5.0, 5.0, '{"a":5,"b":2}')
                    """);
            final String falseSubquery = "NOT (SELECT max(k) > 2 FROM t)";
            final String[][] cases = {
                    {"regexp_replace(s, CASE WHEN " + falseSubquery + " THEN 'a' ELSE 'b' END, 'z') = 'z'", "k\n2\n"},
                    {"regexp_replace(s, 'b', CASE WHEN " + falseSubquery + " THEN 'y' ELSE 'z' END) = 'z'", "k\n2\n"},
                    {"s ~ CASE WHEN " + falseSubquery + " THEN 'a' ELSE 'b' END", "k\n2\n"},
                    {"sym ~ CASE WHEN " + falseSubquery + " THEN 'a' ELSE 'b' END", "k\n2\n"},
                    {"within_box(x, y, CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 2.0 END, 0.0, 10.0, 10.0)", "k\n2\n3\n"},
                    {"within_box(CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 2.0 END, 3.0, 0.0, 0.0, 10.0, 10.0)", "k\n1\n2\n3\n"},
                    {"geo_distance_meters(x, y, CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 1.0 END, 1.0) < 200_000", "k\n1\n"},
                    {"geo_distance_meters(1.0, 1.0, x, CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 1.0 END) < 200_000", "k\n1\n2\n"},
                    {"geo_within_radius_latlon(x, y, CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 1.0 END, 1.0, 200_000)", "k\n1\n"},
                    {"geo_within_radius_latlon(x, CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 1.0 END, 1.0, 1.0, 200_000)", "k\n1\n2\n"},
                    {"within_radius(x, y, CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 1.0 END, 1.0, 1.0)", "k\n1\n"},
                    {"within_radius(x, CASE WHEN " + falseSubquery + " THEN 0.0 ELSE 1.0 END, 1.0, 1.0, 2.0)", "k\n1\n2\n"},
                    {"json_extract(j, CASE WHEN " + falseSubquery + " THEN '.a' ELSE '.b' END)::int = 2", "k\n1\n3\n"},
            };
            for (String[] filterAndExpected : cases) {
                assertQuery("SELECT k FROM t WHERE " + filterAndExpected[0])
                        .noLeakCheck()
                        .sizeMayVary()
                        .withPlanContaining("Async")
                        .withBatchPlanContaining("Table Scan", "Subquery #1", "filter:")
                        .returns(filterAndExpected[1]);
            }
        });
    }

    @Test
    public void testSampleBySubQueryFromToBounds() throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE t AS (
                                SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, x::DOUBLE v FROM long_sequence(200)
                            )""", sqlExecutionContext);
                    engine.execute("CREATE TABLE b AS (SELECT '2024-01-05'::TIMESTAMP hi FROM long_sequence(1))", sqlExecutionContext);
                    final String expected = """
                            ts\tc\ts
                            2024-01-02T00:00:00.000000Z\t24\t876.0
                            2024-01-03T00:00:00.000000Z\t24\t1452.0
                            2024-01-04T00:00:00.000000Z\t24\t2028.0
                            """;
                    assertQuery("SELECT ts, count() c, sum(v) s FROM (t TIMESTAMP(ts)) SAMPLE BY 1d FROM '2024-01-02' TO (SELECT hi FROM b)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .withPlan("""
                                    Encode sort light
                                      keys: [ts]
                                        Async JIT Group By workers: 4
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('1d',ts,'2024-01-02T00:00:00.000Z')]
                                          values: [count(*),sum(v)]
                                          filter: (ts>=2024-01-02T00:00:00.000000Z and ts<cursor\s
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b)
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                    """)
                            .withBatchPlanContaining(
                                    "Sort",
                                    "Group By",
                                    "Filter",
                                    "Subquery #1",
                                    "timestamp_floor_utc('1d', ts, '2024-01-02'::TIMESTAMP, '00:00', null) AS ts",
                                    "filter: ts < (subquery #1)",
                                    "filter: ts >= '2024-01-02'::TIMESTAMP",
                                    "output ordered by ts"
                            )
                            .returns(expected);
                    assertQuery("""
                            SELECT ts, count() c, sum(v) s FROM (t TIMESTAMP(ts))
                            SAMPLE BY 1d FROM (SELECT hi - 3 * 86_400_000_000 FROM b) TO (SELECT hi FROM b)
                            """)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .withPlan("""
                                    Sample By
                                      fill: none
                                      range: (cursor\s
                                        VirtualRecord
                                          functions: [hi-259200000000L]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b,cursor\s
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b)
                                      values: [count(*),sum(v)]
                                        Async Filter workers: 4
                                          filter: (ts>=cursor\s
                                            VirtualRecord
                                              functions: [hi-259200000000L]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: b and ts<cursor\s
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b)
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                    """)
                            .withBatchPlanContaining(
                                    "Sample By",
                                    "Sort",
                                    "Filter",
                                    "Subquery #1",
                                    "Subquery #2",
                                    "range: [(subquery #1), (subquery #2))",
                                    "filter: ts >= (subquery #1) AND ts < (subquery #2)",
                                    "output ordered by ts"
                            )
                            .returns(expected);
                    assertQuery("""
                            SELECT ts, count() c, sum(v) s FROM (t TIMESTAMP(ts))
                            SAMPLE BY 1d FROM '2024-01-02' TO (SELECT hi + 86_400_000_000 FROM b) FILL(NULL)
                            """)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .withPlan("""
                                    Sample By Fill
                                      range: ('2024-01-02',cursor\s
                                        VirtualRecord
                                          functions: [hi+86400000000L]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b)
                                      stride: '1d'
                                      fill: null
                                        Encode sort light
                                          keys: [ts]
                                            Async JIT Group By workers: 4
                                              keys: [ts]
                                              keyFunctions: [timestamp_floor_utc('1d',ts,'2024-01-02T00:00:00.000Z')]
                                              values: [count(*),sum(v)]
                                              filter: (ts>=2024-01-02T00:00:00.000000Z and ts<cursor\s
                                                VirtualRecord
                                                  functions: [hi+86400000000L]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: b)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                    """)
                            .withBatchPlanContaining(
                                    "Fill",
                                    "Group By",
                                    "Filter",
                                    "Subquery #1",
                                    "range: ['2024-01-02', (subquery #1))",
                                    "filter: ts < (subquery #1)",
                                    "filter: ts >= '2024-01-02'::TIMESTAMP",
                                    "output ordered by ts"
                            )
                            .returns(expected + "2024-01-05T00:00:00.000000Z\t24\t2604.0\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testSharedSymbolCacheParallelFilter() throws Exception {
        assertMemoryLeak(() -> {
            WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (localEngine, _, context) -> {
                        localEngine.execute("CREATE TABLE cache_parallel (s SYMBOL CACHE)", context);
                        localEngine.execute("""
                                INSERT INTO cache_parallel
                                SELECT x::STRING FROM long_sequence(10_000)
                                """, context);
                        localEngine.execute("CREATE TABLE nocache_parallel (s SYMBOL NOCACHE)", context);
                        localEngine.execute("INSERT INTO nocache_parallel SELECT s FROM cache_parallel", context);
                        localEngine.releaseAllReaders();
                        try (TableReader reader = localEngine.getReader("cache_parallel")) {
                            SymbolMapReaderImpl symbols = (SymbolMapReaderImpl) reader.getSymbolMapReader(0);
                            Assert.assertEquals(0, symbols.getCacheSize());
                            for (String table : new String[]{"cache_parallel", "nocache_parallel", "cache_parallel"}) {
                                assertQuery("SELECT count() FROM " + table + " WHERE length(s) > 3")
                                        .withEngine(localEngine)
                                        .withContext(context)
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .expectSize()
                                        .returns("count\n9001\n");
                            }
                            // BATCH reads symbol tables natively in Rust without populating Java SymbolMapCachePool.
                            if (context.getQueryEngine() != QueryEngine.BATCH) {
                                TestUtils.assertEquals("1", symbols.valueOf(0));
                                // this reader loads one segment, the query's workers load the others
                                Assert.assertTrue(symbols.getCacheSize() > SymbolMapSegments.SEGMENT_KEYS);
                                Assert.assertTrue(symbols.getCacheSize() <= 10_000);
                            }
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testStrBindVariable() throws Exception {
        testStrBindVariable("STRING", SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testSymbolBindVariableJitDisabled() throws Exception {
        testStrBindVariable("SYMBOL", SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testSymbolBindVariableJitEnabled() throws Exception {
        // Disable the test on ARM64.
        Assume.assumeTrue(JitUtil.isJitSupported());

        testStrBindVariable("SYMBOL", SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testTouchSubQueryInParallelFilter() throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            """
                                    CREATE TABLE c AS (
                                        SELECT
                                            x::int AS id,
                                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 86_400_000_000L / 2) AS ts
                                        FROM long_sequence(10)
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            sqlExecutionContext
                    );
                    engine.execute(
                            """
                                    CREATE TABLE t AS (
                                        SELECT
                                            x::int AS id,
                                            'a' || x AS s,
                                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                        FROM long_sequence(5_000)
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            sqlExecutionContext
                    );
                    if (convertToParquet) {
                        execute(
                                compiler,
                                "ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0",
                                sqlExecutionContext
                        );
                    }
                    engine.execute(
                            """
                                    CREATE TABLE tcov (
                                        id INT,
                                        sym SYMBOL INDEX INCLUDE(id),
                                        ts TIMESTAMP
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            sqlExecutionContext
                    );
                    engine.execute(
                            """
                                    INSERT INTO tcov
                                    SELECT
                                        x::int AS id,
                                        ('k' || (x % 2))::symbol AS sym,
                                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                    FROM long_sequence(5_000)
                                    """,
                            sqlExecutionContext
                    );
                    engine.execute(
                            """
                                    CREATE TABLE b AS (
                                        SELECT
                                            x::int AS id,
                                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                        FROM long_sequence(5_001)
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            sqlExecutionContext
                    );

                    final String singleDayTouch = querySingleStr(
                            compiler,
                            sqlExecutionContext,
                            "SELECT touch(SELECT * FROM c WHERE ts IN '2024-01-01')"
                    );
                    final String fullTableTouch = querySingleStr(
                            compiler,
                            sqlExecutionContext,
                            "SELECT touch(SELECT * FROM c)"
                    );
                    Assert.assertNotEquals(singleDayTouch, fullTableTouch);

                    final long expectedSum5k = 5_000L * 5_001L / 2L;
                    final long expectedOddSum2500 = 2_500L * 2_500L;

                    // 1. Plain Async Filter (generateFilter0) with regex + touch()
                    final String regexTouchSql = "SELECT id, s FROM t WHERE s ~ 'a' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + singleDayTouch + "'";
                    assertQuery(regexTouchSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Filter", "touch((subquery #1))", "Interval Scan", "filter: s ~ 'a'")
                            .assertsPlanContaining("Async Filter workers: 4");
                    assertRowCountAndIdSum(compiler, sqlExecutionContext, regexTouchSql, 5_000L, expectedSum5k);
                    assertRowCountAndIdSum(
                            compiler,
                            sqlExecutionContext,
                            "SELECT id, s FROM t WHERE s ~ 'a' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + fullTableTouch + "'",
                            0L,
                            0L
                    );

                    // 2. Async JIT Filter without regex: the JIT compiles id > 0, and touch(), which is non-thread-safe,
                    // runs in the per-worker Java filter clones that re-check the rows the JIT keeps
                    final String idTouchSql = "SELECT id FROM t WHERE id > 0 AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + singleDayTouch + "'";
                    assertQuery(idTouchSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Filter", "touch((subquery #1))", "Interval Scan", "filter: id > 0")
                            .assertsPlanContaining("Async JIT Filter workers: 4");
                    assertRowCountAndIdSum(compiler, sqlExecutionContext, idTouchSql, 5_000L, expectedSum5k);

                    // 3. Filter stealing into AsyncGroupByNotKeyed
                    final String countAggSql = "SELECT count(), sum(id) FROM t WHERE s ~ 'a' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + singleDayTouch + "'";
                    assertQuery(countAggSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tsum\n5000\t12502500\n");

                    // 4. Filter stealing into AsyncTopK
                    final String topKSql = "SELECT id FROM t WHERE s ~ 'a' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + singleDayTouch + "' ORDER BY id DESC LIMIT 5";
                    assertQuery(topKSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    id
                                    5000
                                    4999
                                    4998
                                    4997
                                    4996
                                    """);

                    // 5. Covering-index residual filter (compileFilter -> wrapCoveringWithFilter)
                    final String coveringEqSql = "SELECT id, sym FROM tcov WHERE sym = 'k1' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + singleDayTouch + "'";
                    assertQuery(coveringEqSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Filter", "touch((subquery #1))", "Index Scan", "covering index: sym")
                            .assertsPlanContaining("Async Filter workers: 4", "CoveringIndex on: sym");
                    assertRowCountAndIdSum(compiler, sqlExecutionContext, coveringEqSql, 2_500L, expectedOddSum2500);
                    assertRowCountAndIdSum(
                            compiler,
                            sqlExecutionContext,
                            "SELECT id, sym FROM tcov WHERE sym = 'k1' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + fullTableTouch + "'",
                            0L,
                            0L
                    );

                    // 6. Adaptive symbol pattern + covering index (tryGenerateAdaptiveSymbolPattern -> wrapAdaptiveSymbolPatternWithFilter)
                    final String adaptivePatternSql = "SELECT id, sym FROM tcov WHERE sym ~ 'k' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + singleDayTouch + "'";
                    assertQuery(adaptivePatternSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Filter", "touch((subquery #1))", "Frame Scan", "key filter: sym ~ 'k'", "covering index: sym")
                            .assertsPlanContaining("Async Filter workers: 4", "AdaptiveSymbolPattern");
                    assertRowCountAndIdSum(compiler, sqlExecutionContext, adaptivePatternSql, 5_000L, expectedSum5k);
                    assertRowCountAndIdSum(
                            compiler,
                            sqlExecutionContext,
                            "SELECT id, sym FROM tcov WHERE sym ~ 'k' AND touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + fullTableTouch + "'",
                            0L,
                            0L
                    );

                    // 7. 3+ argument functions (node.args in processNodeQueryModels): coalesce and CASE
                    final String coalesceSql = "SELECT id FROM t WHERE s ~ 'a' AND coalesce(null, null, touch(SELECT * FROM c WHERE ts IN '2024-01-01')) = '" + singleDayTouch + "'";
                    assertQuery(coalesceSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Filter", "coalesce(null, null, touch((subquery #1)))", "Interval Scan", "filter: s ~ 'a'")
                            .assertsPlanContaining("Async Filter workers: 4");
                    assertRowCountAndIdSum(compiler, sqlExecutionContext, coalesceSql, 5_000L, expectedSum5k);
                    assertRowCountAndIdSum(
                            compiler,
                            sqlExecutionContext,
                            "SELECT id FROM t WHERE s ~ 'a' AND coalesce(null, null, touch(SELECT * FROM c WHERE ts IN '2024-01-01')) = '" + fullTableTouch + "'",
                            0L,
                            0L
                    );

                    final String caseSql = "SELECT id FROM t WHERE s ~ 'a' AND CASE WHEN id > 0 THEN touch(SELECT * FROM c WHERE ts IN '2024-01-01') ELSE '' END = '" + singleDayTouch + "'";
                    assertQuery(caseSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Filter", "case(id > 0, touch((subquery #1)), '')", "Interval Scan", "filter: s ~ 'a'")
                            .assertsPlanContaining("Async Filter workers: 4");
                    assertRowCountAndIdSum(compiler, sqlExecutionContext, caseSql, 5_000L, expectedSum5k);

                    // 8. RIGHT JOIN that runs as an INNER JOIN, whose filter of t takes the WHERE alongside touch()
                    final String rightJoinPrunedSql = "SELECT count(), sum(a.id) FROM (SELECT * FROM t WHERE touch(SELECT * FROM c WHERE ts IN '2024-01-01') = '" + singleDayTouch + "') a RIGHT JOIN b ON a.id = b.id WHERE a.s ~ 'a'";
                    assertQuery(rightJoinPrunedSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4", "and s ~ a)")
                            .withBatchPlanContaining("Hash Join", "touch((subquery #1))", "AND s ~ 'a'")
                            .returns("count\tsum\n5000\t12502500\n");

                    // 9. RIGHT JOIN with conditional scan filter over a bind variable (generateConditionalFilterOverFactory)
                    final String condScanSql = "SELECT a.id, b.id bid FROM (SELECT * FROM t) a RIGHT JOIN b ON a.id = b.id WHERE a.id = $1";
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setInt(0, 42);
                    assertQuery(condScanSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .withPlanContaining("Conditional Filter")
                            .withBatchPlanContaining("Conditional Filter", "guard: null = $1")
                            .returns("id\tbid\n42\t42\n");
                    sqlExecutionContext.getBindVariableService().setInt(0, Numbers.INT_NULL);
                    assertQuery(condScanSql)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("id\tbid\nnull\t5001\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testSymbolPatternNonThreadSafeResidualBroad() throws Exception {
        testSymbolPatternNonThreadSafeResidual("c%", 51, false);
    }

    @Test
    public void testSymbolPatternNonThreadSafeResidualSelective() throws Exception {
        testSymbolPatternNonThreadSafeResidual("a%", 1, true);
    }

    @Test
    public void testTimestampSequenceConstantStartWithScalarSubquery() throws Exception {
        testTimestampSequenceScalarSubquery(
                "0",
                "CASE WHEN x > (SELECT v FROM b) THEN 0::LONG ELSE 1::LONG END",
                " = 0",
                "count\n1\n"
        );
    }

    @Test
    public void testTimestampSequenceScalarSubqueryStart() throws Exception {
        testTimestampSequenceScalarSubquery(
                "CASE WHEN x > (SELECT v FROM b) THEN ts ELSE NULL END",
                "0",
                " IS NOT NULL",
                "count\n0\n"
        );
    }

    @Test
    public void testTimestampSequenceVariableStartWithScalarSubquery() throws Exception {
        testTimestampSequenceScalarSubquery(
                "ts",
                "CASE WHEN x > (SELECT v FROM b) THEN 0::LONG ELSE 1::LONG END",
                " = ts",
                "count\n1\n"
        );
    }

    @Test
    public void testVarcharBindVariable() throws Exception {
        testStrBindVariable("VARCHAR", SqlJitMode.JIT_MODE_ENABLED);
    }

    private static void assertRowCountAndIdSum(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            long expectedCount,
            long expectedSum
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            for (int run = 0; run < 3; run++) {
                long count = 0;
                long sum = 0;
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        count++;
                        sum += record.getInt(0);
                    }
                }
                Assert.assertEquals("row count mismatch on run " + run + " for: " + sql, expectedCount, count);
                Assert.assertEquals("id sum mismatch on run " + run + " for: " + sql, expectedSum, sum);
            }
        }
    }

    private static void dumpLongColumn(SqlCompiler compiler, SqlExecutionContext ctx, String sql, StringSink sink) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                sink.put(record.getLong(0)).put('\n');
            }
        }
    }

    private static String querySingleStr(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(ctx)) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getStrA(0).toString();
        }
    }

    private void testAsyncOffloadTimeout(String query) throws Exception {
        final int rowCount = 10 * ROW_COUNT;
        // The test is very sensitive to page frame sizes.
        Assert.assertEquals(40, rowCount / configuration.getSqlPageFrameMaxRows());
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(AbstractCairoTest.LOG);
            // We want the timeout to happen in reduce.
            // Page frame count is 40.
            final long tripWhenTicks = Math.max(10, rnd.nextLong(39));

            circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                private final AtomicLong ticks = new AtomicLong();

                @Override
                @NotNull
                public MillisecondClock getClock() {
                    return () -> {
                        if (ticks.incrementAndGet() < tripWhenTicks) {
                            return 0;
                        }
                        return Long.MAX_VALUE;
                    };
                }

                @Override
                public long getQueryTimeout() {
                    return 1;
                }
            };

            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
                        final NetworkSqlExecutionCircuitBreaker circuitBreaker = new NetworkSqlExecutionCircuitBreaker(engine, circuitBreakerConfiguration);
                        try {
                            engine.execute(
                                    "create table x ( " +
                                            "v long, " +
                                            "s symbol capacity 4 cache " +
                                            ")",
                                    sqlExecutionContext
                            );
                            engine.execute(
                                    "insert into x select rnd_long() v, rnd_symbol('A','B','C') s from long_sequence(" + rowCount + ")",
                                    sqlExecutionContext
                            );

                            context.with(
                                    context.getSecurityContext(),
                                    context.getBindVariableService(),
                                    context.getRandom(),
                                    context.getRequestFd(),
                                    circuitBreaker
                            );

                            assertQuery(query)
                                    .withCompiler(compiler)
                                    .withContext(context)
                                    .noLeakCheck()
                                    .failsWith("timeout, query aborted");
                        } finally {
                            Misc.free(circuitBreaker);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    private void testAsyncSubQueryWithFilter(String query) throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE price (" +
                                    "  ts TIMESTAMP," +
                                    "  type SYMBOL," +
                                    "  value DOUBLE" +
                                    ") timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into price select x::timestamp, 't' || (x%5), rnd_double() from long_sequence(100000)", sqlExecutionContext);
                    engine.execute("CREATE TABLE mapping (id SYMBOL, ext SYMBOL, ext_in SYMBOL, ts timestamp) timestamp(ts)", sqlExecutionContext);
                    engine.execute("insert into mapping select 't' || x, 's' || x, 's' || x, x::timestamp  from long_sequence(5)", sqlExecutionContext);
                    if (convertToParquet) {
                        execute(
                                compiler,
                                "alter table price convert partition to parquet where ts >= 0",
                                sqlExecutionContext
                        );
                    }

                    assertQuery(query)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n20000\n");
                },
                configuration,
                LOG
        );
    }

    private void testCount(int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE x (\n" +
                                    "  ts timestamp," +
                                    "  i8 byte," +
                                    "  i16 short," +
                                    "  i32 int," +
                                    "  i64 long) TIMESTAMP(ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute(
                            "insert into x select x::timestamp, rnd_byte(), rnd_short(), rnd_int(), rnd_long() " +
                                    "from long_sequence(100000)",
                            sqlExecutionContext
                    );
                    // edge case: table with <4 rows
                    engine.execute(
                            "CREATE TABLE y AS (SELECT * FROM x LIMIT 3) TIMESTAMP(ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    if (convertToParquet) {
                        execute(
                                compiler,
                                "alter table x convert partition to parquet where ts >= 0",
                                sqlExecutionContext
                        );
                    }

                    // scalar
                    final String scalarExpected = """
                            count
                            12535
                            """;
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setLong(0, 0);
                    sqlExecutionContext.getBindVariableService().setInt(1, 1);
                    sqlExecutionContext.getBindVariableService().setInt(2, 2);
                    sqlExecutionContext.getBindVariableService().setInt(3, 3);
                    assertQuery("select count(*) from x where i64 > $1 and i32 > $2 and i16 > $3 and i8 > $4")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(scalarExpected);

                    // scalar, no bind vars
                    sqlExecutionContext.getBindVariableService().clear();
                    assertQuery("select count(*) from x where i64 > 0 and i32 > 1 and i16 > 2 and i8 > 3")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(scalarExpected);

                    // simd
                    final String simdExpected = """
                            count
                            1
                            """;
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setLong(0, 8080548038033927892L);
                    assertQuery("select count(*) from x where i64 = $1")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected);

                    // simd, no bind vars
                    sqlExecutionContext.getBindVariableService().clear();
                    assertQuery("select count(*) from x where i64 = 8080548038033927892L")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected);

                    // simd, neq
                    final String simdExpected2 = """
                            count
                            99999
                            """;
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setLong(0, 8080548038033927892L);
                    assertQuery("select count(*) from x where i64 != $1")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected2);

                    // simd, neq, no bind vars
                    sqlExecutionContext.getBindVariableService().clear();
                    assertQuery("select count(*) from x where i64 != 8080548038033927892L")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected2);

                    // simd, i32
                    final String simdExpected3 = """
                            count
                            1
                            """;
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setInt(0, 2137862371);
                    assertQuery("select count(*) from x where i32 = $1")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected3);

                    // simd, i32, no bind vars
                    sqlExecutionContext.getBindVariableService().clear();
                    assertQuery("select count(*) from x where i32 = 2137862371")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected3);

                    // simd, table with <4 rows
                    final String simdExpected4 = """
                            count
                            3
                            """;
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setInt(0, 0);
                    assertQuery("select count(*) from y where i64 != $1")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected4);

                    // simd, table with <4 rows, no bind vars
                    sqlExecutionContext.getBindVariableService().clear();
                    assertQuery("select count(*) from y where i64 != 0")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(simdExpected4);
                },
                configuration,
                LOG
        );
    }

    private void testEqDecimal(int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE tab (\n" +
                                    "  ts TIMESTAMP," +
                                    "  val DECIMAL(30, 2)" +
                                    ") TIMESTAMP (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into tab select (x * 1000 * 1000 * 60)::timestamp, cast(x * 1000 as decimal(30,2)) from long_sequence(10000)", sqlExecutionContext);

                    assertQuery("select * from tab where val = 13000 or val = 42000 limit 10")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("""
                                    ts\tval
                                    1970-01-01T00:13:00.000000Z\t13000.00
                                    1970-01-01T00:42:00.000000Z\t42000.00
                                    """);
                },
                configuration,
                LOG
        );
    }

    private void testIn(int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE tab (\n" +
                                    "  ts TIMESTAMP," +
                                    "  type INT," +
                                    "  value SYMBOL) timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into tab select x::timestamp, x%10, 't' || (x%10) from long_sequence(10)", sqlExecutionContext);
                    if (convertToParquet) {
                        execute(
                                compiler,
                                "alter table tab convert partition to parquet where ts >= 0",
                                sqlExecutionContext
                        );
                    }

                    assertQuery("select * from tab where type IN (2, 3, 4, 6) limit 10")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("""
                                    ts\ttype\tvalue
                                    1970-01-01T00:00:00.000002Z\t2\tt2
                                    1970-01-01T00:00:00.000003Z\t3\tt3
                                    1970-01-01T00:00:00.000004Z\t4\tt4
                                    1970-01-01T00:00:00.000006Z\t6\tt6
                                    """);
                },
                configuration,
                LOG
        );
    }

    private void testInAndInTimestamp(int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE tab (\n" +
                                    "  ts TIMESTAMP," +
                                    "  preciseTs TIMESTAMP," +
                                    "  type INT," +
                                    "  value SYMBOL) timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into tab select (x * 1000 * 1000 * 60)::timestamp, (x * 1000 * 1000 * 60)::timestamp, x%10, 't' || (x%10) from long_sequence(10000)", sqlExecutionContext);
                    if (convertToParquet) {
                        execute(
                                compiler,
                                "alter table tab convert partition to parquet where ts >= 0",
                                sqlExecutionContext
                        );
                    }

                    assertQuery("select * from tab where preciseTs in '1970-01-01T00:00:00;4m;1d;5' and value IN ('t1', 't3') limit 10")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("""
                                    ts\tpreciseTs\ttype\tvalue
                                    1970-01-01T00:01:00.000000Z\t1970-01-01T00:01:00.000000Z\t1\tt1
                                    1970-01-01T00:03:00.000000Z\t1970-01-01T00:03:00.000000Z\t3\tt3
                                    1970-01-02T00:01:00.000000Z\t1970-01-02T00:01:00.000000Z\t1\tt1
                                    1970-01-02T00:03:00.000000Z\t1970-01-02T00:03:00.000000Z\t3\tt3
                                    1970-01-03T00:01:00.000000Z\t1970-01-03T00:01:00.000000Z\t1\tt1
                                    1970-01-03T00:03:00.000000Z\t1970-01-03T00:03:00.000000Z\t3\tt3
                                    1970-01-04T00:01:00.000000Z\t1970-01-04T00:01:00.000000Z\t1\tt1
                                    1970-01-04T00:03:00.000000Z\t1970-01-04T00:03:00.000000Z\t3\tt3
                                    1970-01-05T00:01:00.000000Z\t1970-01-05T00:01:00.000000Z\t1\tt1
                                    1970-01-05T00:03:00.000000Z\t1970-01-05T00:03:00.000000Z\t3\tt3
                                    """);
                },
                configuration,
                LOG
        );
    }

    private void testInTimestamp(int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE tab (\n" +
                                    "  ts TIMESTAMP," +
                                    "  preciseTs TIMESTAMP," +
                                    "  type INT," +
                                    "  value SYMBOL) timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into tab select (x * 1000 * 1000 * 60)::timestamp, (x * 1000 * 1000 * 60)::timestamp, x%10, 't' || (x%10) from long_sequence(10000)", sqlExecutionContext);
                    if (convertToParquet) {
                        execute(
                                compiler,
                                "alter table tab convert partition to parquet where ts >= 0",
                                sqlExecutionContext
                        );
                    }

                    assertQuery("select * from tab where preciseTs in '1970-01-01T00:00:00;4m;1d;5' and value = 't3' limit 10")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("""
                                    ts\tpreciseTs\ttype\tvalue
                                    1970-01-01T00:03:00.000000Z\t1970-01-01T00:03:00.000000Z\t3\tt3
                                    1970-01-02T00:03:00.000000Z\t1970-01-02T00:03:00.000000Z\t3\tt3
                                    1970-01-03T00:03:00.000000Z\t1970-01-03T00:03:00.000000Z\t3\tt3
                                    1970-01-04T00:03:00.000000Z\t1970-01-04T00:03:00.000000Z\t3\tt3
                                    1970-01-05T00:03:00.000000Z\t1970-01-05T00:03:00.000000Z\t3\tt3
                                    """);
                },
                configuration,
                LOG
        );
    }

    private void testParallelStressSymbol(String query, String expected, int workerCount, int threadCount, int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "create table x ( " +
                                    " v long, " +
                                    " s symbol capacity 4 cache " +
                                    ")",
                            sqlExecutionContext
                    );
                    engine.execute("insert into x select rnd_long() v, rnd_symbol('A','B','C') s from long_sequence(" + ROW_COUNT + ")", sqlExecutionContext);

                    RecordCursorFactory[] factories = new RecordCursorFactory[threadCount];

                    for (int i = 0; i < threadCount; i++) {
                        // Each factory should use a dedicated compiler instance, so that they don't
                        // share the same reduce task local pool in the SqlCodeGenerator.
                        factories[i] = engine.select(query, sqlExecutionContext);
                        // usesCompiledFilter() tracks LEGACY JIT filter compilation; BATCH lowers filters natively in Rust.
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            Assert.assertEquals(jitMode != SqlJitMode.JIT_MODE_DISABLED, factories[i].usesCompiledFilter());
                        }
                    }

                    final AtomicInteger errors = new AtomicInteger();
                    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    final SOCountDownLatch haltLatch = new SOCountDownLatch(threadCount);

                    for (int i = 0; i < threadCount; i++) {
                        int finalI = i;
                        new Thread(() -> {
                            TestUtils.await(barrier);
                            try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, workerCount)) {
                                RecordCursorFactory factory = factories[finalI];
                                assertFactory(factory).withContext(ctx).sizeMayVary().returns(expected);
                            } catch (Throwable e) {
                                e.printStackTrace(System.err);
                                errors.incrementAndGet();
                            } finally {
                                haltLatch.countDown();
                            }
                        }).start();
                    }

                    haltLatch.await();

                    Misc.free(factories);
                    Assert.assertEquals(0, errors.get());
                },
                configuration,
                LOG
        );
    }

    private void testParallelStressVarchar(String query, String expected, int threadCount, int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "create table x ( " +
                                    " l long, " +
                                    " v varchar " +
                                    ")",
                            sqlExecutionContext
                    );
                    engine.execute("insert into x select rnd_long() v, rnd_varchar(4,16,5) s from long_sequence(" + ROW_COUNT + ")", sqlExecutionContext);

                    RecordCursorFactory[] factories = new RecordCursorFactory[threadCount];

                    for (int i = 0; i < threadCount; i++) {
                        // Each factory should use a dedicated compiler instance, so that they don't
                        // share the same reduce task local pool in the SqlCodeGenerator.
                        factories[i] = engine.select(query, sqlExecutionContext);
                        // usesCompiledFilter() tracks LEGACY JIT filter compilation; BATCH lowers filters natively in Rust.
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            Assert.assertEquals(jitMode != SqlJitMode.JIT_MODE_DISABLED, factories[i].usesCompiledFilter());
                        }
                    }

                    final AtomicInteger errors = new AtomicInteger();
                    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    final SOCountDownLatch haltLatch = new SOCountDownLatch(threadCount);

                    for (int i = 0; i < threadCount; i++) {
                        int finalI = i;
                        new Thread(() -> {
                            TestUtils.await(barrier);
                            try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4)) {
                                RecordCursorFactory factory = factories[finalI];
                                assertFactory(factory).withContext(ctx).sizeMayVary().returns(expected);
                            } catch (Throwable e) {
                                e.printStackTrace(System.err);
                                errors.incrementAndGet();
                            } finally {
                                haltLatch.countDown();
                            }
                        }).start();
                    }

                    haltLatch.await();

                    Misc.free(factories);
                    Assert.assertEquals(0, errors.get());
                },
                configuration,
                LOG
        );
    }

    private void testTimestampSequenceScalarSubquery(
            String startExpression,
            String incrementExpression,
            String comparison,
            String expectedAfter
    ) throws Exception {
        assertMemoryLeak(() -> {
            WorkerPool pool = new TestWorkerPool(2, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, _, context) -> {
                        engine.execute("CREATE TABLE b AS (SELECT 0::LONG v)", context);
                        for (boolean isNano : new boolean[]{false, true}) {
                            final String timestampType = isNano ? "TIMESTAMP_NS" : "TIMESTAMP";
                            final String function = isNano ? "timestamp_sequence_ns" : "timestamp_sequence";
                            // One frame keeps the sequence independent of which worker evaluates it.
                            engine.execute("CREATE TABLE t AS (SELECT x, x::" + timestampType
                                    + " ts FROM long_sequence(" + PAGE_FRAME_MAX_ROWS + "))", context);
                            for (boolean isParallel : new boolean[]{true, false}) {
                                ((SqlExecutionContextImpl) context).setParallelFilterEnabled(isParallel);
                                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR}) {
                                    context.setJitMode(jitMode);
                                    engine.execute("UPDATE b SET v = 0", context);
                                    assertQuery("SELECT count() FROM t WHERE " + function + "("
                                            + startExpression + ", " + incrementExpression + ")" + comparison)
                                            .withEngine(engine)
                                            .withContext(context)
                                            .noLeakCheck()
                                            .noRandomAccess()
                                            .expectSize()
                                            .withPlanContaining(isParallel ? "Async Filter workers: 2" : "Filter")
                                            .withBatchPlanContaining("Filter", "Subquery #1", "filter: " + function + "(")
                                            .mutateWith("UPDATE b SET v = NULL")
                                            .returns("count\n" + PAGE_FRAME_MAX_ROWS + "\n", expectedAfter);
                                }
                            }
                            engine.execute("DROP TABLE t", context);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    private void testStrBindVariable(String columnType, int jitMode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(jitMode));

        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE price (\n" +
                                    "  ts TIMESTAMP," +
                                    "  type " + columnType + "," +
                                    "  value DOUBLE) timestamp (ts) PARTITION BY DAY;",
                            sqlExecutionContext
                    );
                    engine.execute("insert into price select x::timestamp, 't' || (x%5), rnd_double()  from long_sequence(100000)", sqlExecutionContext);
                    if (convertToParquet) {
                        execute(
                                compiler,
                                "alter table price convert partition to parquet where ts >= 0",
                                sqlExecutionContext
                        );
                    }

                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setStr(0, "t3");
                    assertQuery("select * from price where type = $1 limit 10")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("""
                                    ts\ttype\tvalue
                                    1970-01-01T00:00:00.000003Z\tt3\t0.08486964232560668
                                    1970-01-01T00:00:00.000008Z\tt3\t0.9856290845874263
                                    1970-01-01T00:00:00.000013Z\tt3\t0.5243722859289777
                                    1970-01-01T00:00:00.000018Z\tt3\t0.6778564558839208
                                    1970-01-01T00:00:00.000023Z\tt3\t0.3288176907679504
                                    1970-01-01T00:00:00.000028Z\tt3\t0.6381607531178513
                                    1970-01-01T00:00:00.000033Z\tt3\t0.6761934857077543
                                    1970-01-01T00:00:00.000038Z\tt3\t0.7664256753596138
                                    1970-01-01T00:00:00.000043Z\tt3\t0.05048190020054388
                                    1970-01-01T00:00:00.000048Z\tt3\t0.8001121139739173
                                    """);
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testZeroWorkersUsesSerialExecutionEvenWhenParallelFlagsForced() throws Exception {
        Assume.assumeFalse(configuration.isSqlLegacyPlannerEnabled());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a VALUES ('x', 10, '2024-01-01T00:00:00.000000Z'), ('y', 20, '2024-01-01T00:01:00.000000Z'), ('x', 30, '2024-01-01T00:02:00.000000Z')");
            execute("CREATE TABLE b (k SYMBOL, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO b VALUES ('x', 1, '2024-01-01T00:00:30.000000Z'), ('y', 2, '2024-01-01T00:01:30.000000Z')");

            try (SqlExecutionContextImpl zeroWorkerCtx = (SqlExecutionContextImpl) TestUtils.createSqlExecutionCtx(engine, 0)) {
                // Constructor already disables parallel flags for 0-worker contexts.
                Assert.assertFalse(zeroWorkerCtx.isParallelFilterEnabled());
                Assert.assertFalse(zeroWorkerCtx.isParallelGroupByEnabled());
                Assert.assertFalse(zeroWorkerCtx.isParallelHashJoinGroupByEnabled());
                Assert.assertFalse(zeroWorkerCtx.isParallelTopKEnabled());
                Assert.assertFalse(zeroWorkerCtx.isParallelHorizonJoinEnabled());
                Assert.assertFalse(zeroWorkerCtx.isParallelWindowJoinEnabled());

                // Even if a caller forces parallel flags on a 0-worker context, the planner must
                // fall back to serial execution instead of constructing zero-slot PerWorkerLocks.
                zeroWorkerCtx.setParallelFilterEnabled(true);
                zeroWorkerCtx.setParallelGroupByEnabled(true);
                zeroWorkerCtx.setParallelHashJoinGroupByEnabled(true);
                zeroWorkerCtx.setParallelTopKEnabled(true);
                zeroWorkerCtx.setParallelHorizonJoinEnabled(true);
                zeroWorkerCtx.setParallelWindowJoinEnabled(true);

                // Non-thread-safe regex filter exercises the per-worker filter clone + PerWorkerLocks path.
                assertQuery("SELECT k, v FROM a WHERE k ~ 'x' ORDER BY v")
                        .withContext(zeroWorkerCtx)
                        .noLeakCheck()
                        .returns("""
                                k\tv
                                x\t10
                                x\t30
                                """);
                assertQuery("SELECT k, v FROM a WHERE v > 10 ORDER BY v DESC LIMIT 1")
                        .withContext(zeroWorkerCtx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tv
                                x\t30
                                """);
                assertQuery("SELECT k, sum(v) s FROM a WHERE v > 5 GROUP BY k ORDER BY k")
                        .withContext(zeroWorkerCtx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\ts
                                x\t40
                                y\t20
                                """);
                assertQuery("SELECT a.k, sum(b.w) s FROM a JOIN b ON a.k = b.k GROUP BY a.k ORDER BY a.k")
                        .withContext(zeroWorkerCtx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\ts
                                x\t2
                                y\t2
                                """);
                assertQuery("SELECT a.ts, sum(b.w) s FROM a WINDOW JOIN b ON a.k = b.k RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING ORDER BY a.ts")
                        .withContext(zeroWorkerCtx)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\ts
                                2024-01-01T00:00:00.000000Z\t1
                                2024-01-01T00:01:00.000000Z\t2
                                2024-01-01T00:02:00.000000Z\tnull
                                """);
                assertQuery("SELECT h.offset, sum(b.w) s FROM a HORIZON JOIN b ON a.k = b.k LIST (0s, 60s) AS h ORDER BY h.offset")
                        .withContext(zeroWorkerCtx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                offset\ts
                                0\t1
                                60000000\t4
                                """);
            }
        });
    }

    private static class NpeCountingAtomicBooleanCircuitBreaker extends AtomicBooleanCircuitBreaker {
        final AtomicInteger npeCounter = new AtomicInteger();

        public NpeCountingAtomicBooleanCircuitBreaker(CairoEngine engine) {
            super(engine);
        }

        @Override
        public int getState() {
            if (getCancelledFlag() == null) {
                npeCounter.incrementAndGet();
            }
            return super.getState();
        }
    }

    private void testSymbolPatternNonThreadSafeResidual(String pattern, int remainder, boolean isIndexRouteExpected) throws Exception {
        WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE x (s SYMBOL INDEX, txt STRING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.execute("""
                            INSERT INTO x SELECT
                                CASE WHEN x % 100 = 1 THEN 'aa' ELSE 'c' || (x % 7) END,
                                CASE WHEN x % 50 = 1 THEN 'x' ELSE 'y' END,
                                x,
                                timestamp_sequence(0, 60_000_000)
                            FROM long_sequence(10_000)
                            """, sqlExecutionContext);
                    final String filter = "FROM x WHERE s LIKE '" + pattern + "' AND txt = 'x'";
                    final StringSink expected = new StringSink();
                    expected.put("v\n");
                    for (int i = 0; i < 100; i++) {
                        expected.put(remainder + 100 * i).put('\n');
                    }
                    SymbolPatternIndexRecordCursorFactory.isRouteCounterEnabled = true;
                    try {
                        AdaptiveSymbolPatternRecordCursorFactory.resetTestCounters();
                        assertQuery("SELECT v " + filter)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .withPlanContaining("AdaptiveSymbolPattern", "Async Filter workers: 4")
                                .withBatchPlanContaining(isIndexRouteExpected ? "Index Scan" : "Frame Scan", "filter: s LIKE '" + pattern + "' AND txt = 'x'")
                                .returns(expected);
                        // AdaptiveSymbolPatternRecordCursorFactory is LEGACY-only; BATCH's route is pinned by withBatchPlanContaining above.
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.LEGACY) {
                            Assert.assertEquals(isIndexRouteExpected, AdaptiveSymbolPatternRecordCursorFactory.testScanInvocations.get() == 0);
                        }
                    } finally {
                        SymbolPatternIndexRecordCursorFactory.isRouteCounterEnabled = false;
                    }
                    expected.clear();
                    expected.put("v\n");
                    for (int i = 0; i < 5; i++) {
                        expected.put(remainder + 100 * i).put('\n');
                    }
                    assertQuery("SELECT v " + filter + " LIMIT 5")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withPlanContaining("AdaptiveSymbolPattern", "limit: 5")
                            .withBatchPlanContaining(isIndexRouteExpected ? "Index Scan" : "Frame Scan", "limit: 5")
                            .returns(expected);
                    assertQuery("SELECT count(), sum(v) " + filter)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tsum\n100\t" + (100 * remainder + 495_000) + "\n");
                },
                configuration,
                LOG
        );
    }
}
