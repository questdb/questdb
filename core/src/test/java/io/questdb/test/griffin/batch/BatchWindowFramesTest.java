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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;

/**
 * Exhaustive test suite for Batch Query Engine SQL:2011 window frames (Tier 1 + Tier 2):
 * extended ROWS bounds, GROUPS mode, EXCLUDE NO OTHERS / CURRENT ROW / GROUP / TIES,
 * peer-aware RANGE across all numeric, temporal, and decimal ORDER BY types, ORDER BY expressions,
 * SQL contexts, execution modes, error positions, and strict Legacy / Live View isolation.
 */
public class BatchWindowFramesTest extends AbstractBatchEngineTest {
    private static final double FLOAT_TOLERANCE = 1e-9;

    @Test
    public void testAllSqlContextsExplainAndFactoryReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ctx_t (
                        id INT,
                        p SYMBOL INDEX,
                        p_noidx SYMBOL,
                        k INT,
                        v DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    INSERT INTO ctx_t VALUES
                        (1, 'a', 'x', 10, 1.0, '2024-01-01T00:00:01.000000Z'),
                        (2, 'a', 'x', 10, 2.0, '2024-01-01T00:00:02.000000Z'),
                        (3, 'a', 'y', 20, 4.0, '2024-01-01T00:00:03.000000Z'),
                        (4, 'b', 'y', 10, 8.0, '2024-01-01T00:00:04.000000Z'),
                        (5, 'b', 'x', 15, 16.0, '2024-01-01T00:00:05.000000Z')""");
            execute("CREATE TABLE dim (p SYMBOL, label STRING)");
            execute("INSERT INTO dim VALUES ('a', 'alpha'), ('b', 'beta')");

            withBatchEngine(() -> {
                // CTE + subquery + ORDER BY + LIMIT + negative LIMIT
                final String cteSql = """
                        WITH w AS (
                            SELECT id, p,
                                   sum(v) OVER (PARTITION BY p ORDER BY k GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING EXCLUDE TIES) AS s
                            FROM ctx_t
                        )
                        SELECT id, s FROM w ORDER BY id""";
                assertBatchQuery(cteSql, """
                        id\ts
                        1\t5.0
                        2\t6.0
                        3\t4.0
                        4\t24.0
                        5\t16.0
                        """);
                assertBatchQuery(cteSql + " LIMIT 2", """
                        id\ts
                        1\t5.0
                        2\t6.0
                        """);
                assertBatchQuery(cteSql + " LIMIT -2", """
                        id\ts
                        4\t24.0
                        5\t16.0
                        """);

                // Window inside JOIN and over JOIN
                assertBatchQuery("""
                        SELECT c.id, d.label,
                               sum(c.v) OVER (PARTITION BY c.p ORDER BY c.k RANGE BETWEEN 5 PRECEDING AND 10 FOLLOWING EXCLUDE CURRENT ROW) AS s
                        FROM ctx_t c
                        JOIN dim d ON c.p = d.p
                        ORDER BY c.id""", """
                        id\tlabel\ts
                        1\talpha\t6.0
                        2\talpha\t5.0
                        3\talpha\tnull
                        4\tbeta\t16.0
                        5\tbeta\t8.0
                        """);

                // Window over GROUP BY
                assertBatchQuery("""
                        SELECT p, sum(v) AS total,
                               sum(sum(v)) OVER (ORDER BY p ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS suffix_sum
                        FROM ctx_t
                        GROUP BY p
                        ORDER BY p""", """
                        p\ttotal\tsuffix_sum
                        a\t7.0\t31.0
                        b\t24.0\t24.0
                        """);

                // WHERE on indexed and non-indexed SYMBOL
                assertBatchQuery("""
                        SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) AS s
                        FROM ctx_t
                        WHERE p = 'a'
                        ORDER BY id""", """
                        id\ts
                        1\t4.0
                        2\t4.0
                        3\t3.0
                        """);
                assertBatchQuery("""
                        SELECT id, sum(v) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE TIES) AS s
                        FROM ctx_t
                        WHERE p_noidx = 'x'
                        ORDER BY id""", """
                        id\ts
                        1\t17.0
                        2\t18.0
                        5\t19.0
                        """);

                // UNION ALL, EXCEPT, INTERSECT
                assertBatchQuery("""
                        SELECT id, sum(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS s FROM ctx_t WHERE p = 'a'
                        UNION ALL
                        SELECT id, sum(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS s FROM ctx_t WHERE p = 'b'
                        ORDER BY id""", """
                        id\ts
                        1\t6.0
                        2\t4.0
                        3\tnull
                        4\t16.0
                        5\tnull
                        """);
                assertBatchQuery("""
                        SELECT id FROM (
                            SELECT id, count(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) AS c FROM ctx_t
                        ) WHERE c = 0
                        INTERSECT
                        SELECT id FROM ctx_t WHERE id <= 3
                        ORDER BY id""", """
                        id
                        1
                        2
                        3
                        """);
                assertBatchQuery("""
                        SELECT id FROM ctx_t
                        EXCEPT
                        SELECT id FROM (
                            SELECT id, sum(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) AS s FROM ctx_t
                        ) WHERE s IS NULL
                        ORDER BY id""", """
                        id
                        1
                        2
                        4
                        """);

                // PIVOT with extended Batch window frame (exercises PivotBinder.bindPivotWindowCalls)
                assertBatchQuery("""
                        SELECT * FROM ctx_t PIVOT (
                            sum(sum(v) OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE TIES))
                            FOR p IN ('a', 'b')
                        )""", """
                        a\tb
                        7.0\t48.0
                        """);

                // Case-insensitive keywords and inline SQL comments
                assertBatchQuery(
                        "SELECT /* c */ id, sum(v) OVER (ORDER BY k /* c2 */ gRoUpS bEtWeEn 1 pReCeDiNg aNd 1 fOlLoWiNg eXcLuDe TiEs) s FROM ctx_t WHERE id <= 3 ORDER BY id",
                        """
                                id\ts
                                1\t5.0
                                2\t6.0
                                3\t7.0
                                """
                );

                // EXPLAIN renders GROUPS, typed RANGE offsets, FOLLOWING, and all EXCLUDE clauses (lowercase)
                assertExplainContains(
                        "SELECT sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 2 FOLLOWING EXCLUDE TIES) FROM ctx_t",
                        "groups between 1 preceding and 2 following exclude ties"
                );
                assertExplainContains(
                        "SELECT sum(v) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 10 FOLLOWING EXCLUDE GROUP) FROM ctx_t",
                        "range between 5 preceding and 10 following exclude group"
                );
                assertExplainContains(
                        "SELECT sum(v) OVER (ORDER BY v RANGE BETWEEN 1.5 PRECEDING AND 2.5 FOLLOWING EXCLUDE CURRENT ROW) FROM ctx_t",
                        "range between 1.5 preceding and 2.5 following exclude current row"
                );
                assertExplainContains(
                        "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) FROM ctx_t",
                        "rows between 1 following and unbounded following"
                );

                // Compiled RecordCursorFactory reuse across INSERT, TRUNCATE, INSERT
                final String reuseSql = """
                        SELECT id, sum(v) OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE CURRENT ROW) AS s
                        FROM ctx_t
                        ORDER BY id""";
                try (RecordCursorFactory factory = select(reuseSql)) {
                    TestUtils.assertEquals("""
                            id\ts
                            1\t2.0
                            2\t1.0
                            3\tnull
                            4\t16.0
                            5\t8.0
                            """, printFactoryRows(factory, sqlExecutionContext));

                    execute("INSERT INTO ctx_t VALUES (6, 'a', 'z', 15, 32.0, '2024-01-01T00:00:06.000000Z')");
                    TestUtils.assertEquals("""
                            id\ts
                            1\t34.0
                            2\t33.0
                            3\t32.0
                            4\t16.0
                            5\t8.0
                            6\t7.0
                            """, printFactoryRows(factory, sqlExecutionContext));

                    execute("TRUNCATE TABLE ctx_t");
                    TestUtils.assertEquals("id\ts\n", printFactoryRows(factory, sqlExecutionContext));

                    execute("""
                            INSERT INTO ctx_t VALUES
                                (10, 'c', 'x', 1, 5.0, '2024-01-02T00:00:01.000000Z'),
                                (11, 'c', 'x', 6, 7.0, '2024-01-02T00:00:02.000000Z')""");
                    TestUtils.assertEquals("""
                            id\ts
                            10\t7.0
                            11\t5.0
                            """, printFactoryRows(factory, sqlExecutionContext));
                }
            });
        });
    }

    @Test
    public void testExecutionModesWalParquetIoModesScaleAndParallel() throws Exception {
        assertMemoryLeak(() -> {
            // Empty table, 1-row table, all-NULL column, added column after data exists
            execute("CREATE TABLE empty_t (p SYMBOL, k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            withBatchEngine(() -> {
                assertBatchQuery(
                        "SELECT count(*) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) c, "
                                + "sum(v) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE GROUP) s FROM empty_t",
                        "c\ts\n"
                );
            });

            execute("CREATE TABLE single_t (p SYMBOL, k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO single_t VALUES ('a', 10, 42.0, '2024-01-01T00:00:00.000000Z')");
            execute("ALTER TABLE single_t ADD COLUMN added LONG");
            withBatchEngine(() -> {
                assertBatchQuery("""
                        SELECT
                            count(*) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) c1,
                            count(*) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) c2,
                            count(*) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) c3,
                            sum(v) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) s1,
                            sum(added) OVER (ORDER BY k ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) s2
                        FROM single_t""", """
                        c1\tc2\tc3\ts1\ts2
                        0\t0\t1\t42.0\tnull
                        """);
            });

            // All-NULL order column and all-NULL value column
            execute("CREATE TABLE all_null_t (id INT, k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO all_null_t VALUES
                        (1, NULL, NULL, '2024-01-01T00:00:01.000000Z'),
                        (2, NULL, NULL, '2024-01-01T00:00:02.000000Z'),
                        (3, NULL, NULL, '2024-01-01T00:00:03.000000Z')""");
            withBatchEngine(() -> {
                assertBatchQuery("""
                        SELECT id,
                            count(*) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) c_all,
                            count(*) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE CURRENT ROW) c_exc,
                            count(*) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE GROUP) c_grp,
                            count(*) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE TIES) c_tie,
                            sum(v) OVER (ORDER BY k GROUPS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) s_null
                        FROM all_null_t ORDER BY id""", """
                        id\tc_all\tc_exc\tc_grp\tc_tie\ts_null
                        1\t3\t2\t0\t1\tnull
                        2\t3\t2\t0\t1\tnull
                        3\t3\t2\t0\t1\tnull
                        """);
            });

            // WAL table with out-of-order writes, native + Parquet partitions, mmap / io / direct_io modes
            execute("CREATE TABLE wal_t (id INT, p SYMBOL, k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO wal_t VALUES
                        (3, 'a', 20, 30.0, '2024-01-02T00:00:03.000000Z'),
                        (1, 'a', 10, 10.0, '2024-01-01T00:00:01.000000Z'),
                        (4, 'b', 10, 40.0, '2024-01-02T00:00:04.000000Z'),
                        (2, 'a', 10, 20.0, '2024-01-01T00:00:02.000000Z'),
                        (5, 'b', 15, 50.0, '2024-01-01T00:00:05.000000Z')""");
            drainWalQueue();
            execute("ALTER TABLE wal_t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            final String walSql = """
                    SELECT id,
                           sum(v) OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 5 PRECEDING AND 10 FOLLOWING EXCLUDE TIES) AS sr,
                           sum(v) OVER (PARTITION BY p ORDER BY k GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING EXCLUDE CURRENT ROW) AS sg
                    FROM wal_t
                    ORDER BY id""";
            final String walExpected = """
                    id\tsr\tsg
                    1\t40.0\t50.0
                    2\t50.0\t40.0
                    3\t30.0\tnull
                    4\t90.0\t50.0
                    5\t90.0\tnull
                    """;

            final String prevMode = configuration.getBatchReadMode().getName();
            try {
                withBatchEngine(() -> {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    assertBatchQuery(walSql, walExpected);

                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                    assertBatchQuery(walSql, walExpected);

                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "direct_io");
                    assertBatchQuery(walSql, walExpected);
                });
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            }
        });

        // Multi-batch (>4096 rows), many partitions, parallel execution with 4 drivers
        runParallel(4, (db, compiler, context) -> {
            db.execute("""
                    CREATE TABLE big_t AS (
                        SELECT x::INT id,
                               ('p' || (x % 64))::SYMBOL p,
                               ((x / 64) % 17)::INT k,
                               (x % 13)::DOUBLE v,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(4_500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final QueryEngine prev = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final String parallelSql = """
                        SELECT id, p, k, v,
                               sum(v) OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING EXCLUDE TIES) AS sr,
                               count(*) OVER (PARTITION BY p ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) AS cg,
                               first_value(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING EXCLUDE CURRENT ROW) AS fv
                        FROM big_t
                        ORDER BY id""";
                try (RecordCursorFactory factory = db.select(parallelSql, context);
                     RecordCursor cursor = factory.getCursor(context)) {
                    final ObjList<OracleRow> rows = new ObjList<>(4_500);
                    final double[] actualSr = new double[4_500];
                    final long[] actualCg = new long[4_500];
                    final double[] actualFv = new double[4_500];
                    int rowIdx = 0;
                    while (cursor.hasNext()) {
                        final Record rec = cursor.getRecord();
                        final int id = rec.getInt(0);
                        final String p = rec.getSymA(1).toString();
                        final int k = rec.getInt(2);
                        final double v = rec.getDouble(3);
                        rows.add(new OracleRow(id, p, BigDecimal.valueOf(k), BigDecimal.valueOf(id), v, Double.NaN, null));
                        actualSr[rowIdx] = rec.getDouble(4);
                        actualCg[rowIdx] = rec.getLong(5);
                        actualFv[rowIdx] = rec.getDouble(6);
                        rowIdx++;
                    }
                    Assert.assertEquals(4_500, rowIdx);

                    final ObjList<OracleOutput> expSr = Sql2011WindowOracle.evaluate(
                            rows, true, false,
                            OracleFrame.range(OracleBound.preceding(BigDecimal.valueOf(2)), OracleBound.following(BigDecimal.valueOf(3)), OracleExclusion.TIES)
                    );
                    final ObjList<OracleOutput> expCg = Sql2011WindowOracle.evaluate(
                            rows, true, false,
                            OracleFrame.groups(OracleBound.preceding(1), OracleBound.following(1), OracleExclusion.GROUP)
                    );
                    final ObjList<OracleOutput> expFv = Sql2011WindowOracle.evaluateBySecondaryKey(
                            rows, true, false,
                            OracleFrame.rows(OracleBound.following(1), OracleBound.following(3), OracleExclusion.CURRENT_ROW)
                    );
                    for (int i = 0; i < 4_500; i++) {
                        assertDoubleClose("sr row " + i, expSr.getQuick(i).sum, actualSr[i]);
                        Assert.assertEquals("cg row " + i, expCg.getQuick(i).countStar, actualCg[i]);
                        assertDoubleClose("fv row " + i, expFv.getQuick(i).firstValue, actualFv[i]);
                    }
                }
            } finally {
                context.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testLegacyAndLiveViewsStrictlyProtected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prot (ts TIMESTAMP, g SYMBOL, a_int INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO prot VALUES
                        ('2024-01-01T00:00:01.000000Z', 'a', 1, 10.0),
                        ('2024-01-01T00:00:02.000000Z', 'a', 2, 20.0),
                        ('2024-01-01T00:00:03.000000Z', 'b', 3, 30.0)""");
            drainWalQueue();

            final ObjList<ErrorCase> legacyRejections = new ObjList<>();
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM prot",
                    "FOLLOWING",
                    "frame start supports UNBOUNDED PRECEDING, _number_ PRECEDING and CURRENT ROW only"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM prot",
                    "FOLLOWING",
                    "frame end supports UNBOUNDED FOLLOWING only when frame start is UNBOUNDED PRECEDING"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM prot",
                    "FOLLOWING",
                    "frame end supports _number_ PRECEDING and CURRENT ROW only"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) FROM prot",
                    "FOLLOWING",
                    "frame end supports _number_ PRECEDING and CURRENT ROW only"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM prot",
                    "EXCLUDE GROUP",
                    "only EXCLUDE NO OTHERS and EXCLUDE CURRENT ROW exclusion modes are supported"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM prot",
                    "EXCLUDE TIES",
                    "only EXCLUDE NO OTHERS and EXCLUDE CURRENT ROW exclusion modes are supported"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT nth_value(v, 2) IGNORE NULLS OVER (ORDER BY ts) FROM prot",
                    "IGNORE",
                    "RESPECT/IGNORE NULLS is not supported for current window function"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY a_int NULLS FIRST) FROM prot",
                    "NULLS",
                    "'rows', 'range', 'groups', 'cumulative' or ')' expected"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY a_int DESC NULLS FIRST) FROM prot",
                    "NULLS",
                    "'rows', 'range', 'groups', 'cumulative' or ')' expected"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM prot",
                    "sum",
                    "function not implemented for given window parameters"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM prot",
                    "FOLLOWING",
                    "frame end supports _number_ PRECEDING and CURRENT ROW only"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY ts RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING) FROM prot",
                    "FOLLOWING",
                    "frame end supports _number_ PRECEDING and CURRENT ROW only"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) FROM prot",
                    "a_int",
                    "RANGE is supported only for queries ordered by designated timestamp"
            ));
            legacyRejections.add(new ErrorCase(
                    "SELECT sum(v) OVER (ORDER BY a_int + 1 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM prot",
                    "+",
                    "Invalid column: +"
            ));

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                // Legacy MUST still reject every Batch-only extended frame with its exact existing error
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (int i = 0, n = legacyRejections.size(); i < n; i++) {
                    final ErrorCase c = legacyRejections.getQuick(i);
                    assertExceptionNoLeakCheck(c.sql, c.sql.indexOf(c.token), c.message);
                }

                // Live Views MUST reject extended frames under BOTH Legacy and Batch
                final ObjList<ErrorCase> liveViewRejections = new ObjList<>();
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv1 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) s FROM prot",
                        "FOLLOWING",
                        "frame start supports UNBOUNDED PRECEDING, _number_ PRECEDING and CURRENT ROW only"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv2 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY ts GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM prot",
                        "sum",
                        "function not implemented for given window parameters"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv3 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) s FROM prot",
                        "EXCLUDE GROUP",
                        "only EXCLUDE NO OTHERS and EXCLUDE CURRENT ROW exclusion modes are supported"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv4 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) s FROM prot",
                        "EXCLUDE TIES",
                        "only EXCLUDE NO OTHERS and EXCLUDE CURRENT ROW exclusion modes are supported"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv8 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, nth_value(v, 2) IGNORE NULLS OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM prot",
                        "IGNORE",
                        "RESPECT/IGNORE NULLS is not supported for current window function"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv9 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY ts NULLS LAST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM prot",
                        "NULLS",
                        "'rows', 'range', 'groups', 'cumulative' or ')' expected"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv5 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING) s FROM prot",
                        "FOLLOWING",
                        "frame end supports _number_ PRECEDING and CURRENT ROW only"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv6 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY a_int RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM prot",
                        "a_int",
                        "live view RANGE window function must ORDER BY the designated timestamp ASC [function=sum()]"
                ));
                liveViewRejections.add(new ErrorCase(
                        "CREATE LIVE VIEW lv7 FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sum(v) OVER (PARTITION BY g ORDER BY a_int + 1 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM prot",
                        "+",
                        "Invalid column: +"
                ));
                final ObjList<QueryEngine> engines = new ObjList<>(2);
                engines.add(QueryEngine.LEGACY);
                engines.add(QueryEngine.BATCH);
                for (int e = 0, en = engines.size(); e < en; e++) {
                    sqlExecutionContext.setQueryEngine(engines.getQuick(e));
                    for (int i = 0, n = liveViewRejections.size(); i < n; i++) {
                        final ErrorCase c = liveViewRejections.getQuick(i);
                        assertExceptionNoLeakCheck(c.sql, c.sql.indexOf(c.token), c.message);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testMemoryLimitOomAndCancellation() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE mem_t AS (
                        SELECT x::INT id,
                               ('p' || (x % 8))::SYMBOL p,
                               (x % 200)::INT k,
                               x::DOUBLE v,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String heavySql = """
                    SELECT id,
                           sum(v) OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING EXCLUDE TIES) AS s,
                           avg(v) OVER (PARTITION BY p ORDER BY k GROUPS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE GROUP) AS a
                    FROM mem_t""";

            final long prevLimit = configuration.getQueryMemoryLimitBytes();
            withBatchEngine(() -> {
                // OOM under tight per-query memory budget
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
                try {
                    try (RecordCursorFactory factory = select(heavySql)) {
                        final CairoException oom = Assert.assertThrows(CairoException.class, () -> printFactoryRows(factory, sqlExecutionContext));
                        Assert.assertTrue("expected out-of-memory error, got: " + oom.getFlyweightMessage(), oom.isOutOfMemory());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, prevLimit);
                }

                // Cancellation via circuit breaker (both before first row and mid-emit)
                final SqlExecutionCircuitBreaker prevBreaker = sqlExecutionContext.getCircuitBreaker();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try (RecordCursorFactory factory = select(heavySql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        breaker.cancel();
                        final CairoException cancelled = Assert.assertThrows(CairoException.class, cursor::hasNext);
                        Assert.assertTrue("expected cancellation before first row, got: " + cancelled.getFlyweightMessage(), cancelled.isCancellation());
                    }
                    breaker.reset();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        breaker.cancel();
                        final CairoException cancelled = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                        });
                        Assert.assertTrue("expected cancellation mid-emit, got: " + cancelled.getFlyweightMessage(), cancelled.isCancellation());
                    }
                } finally {
                    breaker.reset();
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                }

                // Table and connection still work cleanly after OOM and cancellation
                assertBatchQuery(
                        "SELECT count(*) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) c FROM mem_t WHERE id <= 3 ORDER BY id",
                        """
                                c
                                2
                                1
                                0
                                """
                );
            });
        });
    }

    @Test
    public void testNamedWindowInheritanceAndDeferredChecks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nw (id INT, p SYMBOL, k1 INT, k2 INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO nw VALUES
                        (1, 'a', 10, 1, 1.0, '2024-01-01T00:00:01.000000Z'),
                        (2, 'a', 10, 1, 2.0, '2024-01-01T00:00:02.000000Z'),
                        (3, 'a', 10, 2, 4.0, '2024-01-01T00:00:03.000000Z'),
                        (4, 'a', 20, 1, 8.0, '2024-01-01T00:00:04.000000Z'),
                        (5, 'b', 10, 1, 16.0, '2024-01-01T00:00:05.000000Z')""");

            withBatchEngine(() -> {
                // Inherit ORDER BY from base window into GROUPS + EXCLUDE TIES
                assertBatchQuery("""
                        SELECT id, sum(v) OVER w2 AS s
                        FROM nw
                        WINDOW w1 AS (PARTITION BY p ORDER BY k1),
                               w2 AS (w1 GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING EXCLUDE TIES)
                        ORDER BY id""", """
                        id\ts
                        1\t9.0
                        2\t10.0
                        3\t12.0
                        4\t8.0
                        5\t16.0
                        """);

                // Inherit single ORDER BY from base window into RANGE with offset + EXCLUDE GROUP
                assertBatchQuery("""
                        SELECT id, sum(v) OVER w2 AS s
                        FROM nw
                        WINDOW w1 AS (PARTITION BY p ORDER BY k1),
                               w2 AS (w1 RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING EXCLUDE GROUP)
                        ORDER BY id""", """
                        id\ts
                        1\t8.0
                        2\t8.0
                        3\t8.0
                        4\t7.0
                        5\tnull
                        """);

                // Inherit multi-column ORDER BY into peer RANGE without offset (valid in SQL:2011)
                assertBatchQuery("""
                        SELECT id, sum(v) OVER w2 AS s
                        FROM nw
                        WINDOW w1 AS (PARTITION BY p ORDER BY k1, k2),
                               w2 AS (w1 RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE TIES)
                        ORDER BY id""", """
                        id\ts
                        1\t1.0
                        2\t2.0
                        3\t4.0
                        4\t8.0
                        5\t16.0
                        """);

                // Deferred post-inheritance GROUPS check (base window has no ORDER BY)
                final String badGroups = """
                        SELECT sum(v) OVER w2
                        FROM nw
                        WINDOW w1 AS (PARTITION BY p),
                               w2 AS (w1 GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING)""";
                assertExceptionNoLeakCheck(badGroups, badGroups.indexOf("GROUPS"), "GROUPS mode requires an ORDER BY clause");

                // Deferred post-inheritance RANGE-with-offset check (base window has 2 ORDER BY columns)
                final String badRange = """
                        SELECT sum(v) OVER w2
                        FROM nw
                        WINDOW w1 AS (PARTITION BY p ORDER BY k1, k2),
                               w2 AS (w1 RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING)""";
                assertExceptionNoLeakCheck(
                        badRange,
                        badRange.indexOf("RANGE"),
                        "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
                );
            });
        });
    }

    @Test
    public void testNonDesignatedTemporalRangeOffsetLiterals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trl (id INT, other_ts TIMESTAMP, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trl VALUES
                        (1, '2024-01-01T00:00:00.000000Z', 1, '2024-01-01T00:00:00.000000Z'),
                        (2, '2024-01-01T01:00:00.000000Z', 2, '2024-01-01T00:01:00.000000Z'),
                        (3, '2024-01-01T02:30:00.000000Z', 4, '2024-01-01T00:02:00.000000Z'),
                        (4, '2024-01-01T10:00:00.000000Z', 8, '2024-01-01T00:03:00.000000Z')""");

            withBatchEngine(() -> {
                final String expectedOneHour = """
                        id\ts
                        1\t1.0
                        2\t3.0
                        3\t4.0
                        4\t8.0
                        """;
                final String expectedTenHours = """
                        id\ts
                        1\t1.0
                        2\t3.0
                        3\t7.0
                        4\t15.0
                        """;
                final String expected1000Seconds = """
                        id\ts
                        1\t1.0
                        2\t2.0
                        3\t4.0
                        4\t8.0
                        """;
                final String[][] validCases = {
                        {"1::BYTE HOUR", expectedOneHour},
                        {"1::SHORT HOUR", expectedOneHour},
                        {"1::INT HOUR", expectedOneHour},
                        {"1L HOUR", expectedOneHour},
                        {"'1' HOUR", expectedOneHour},
                        {"'10' HOUR", expectedTenHours},
                        {"'10'::VARCHAR HOUR", expectedTenHours},
                        {"'1_000' SECOND", expected1000Seconds},
                };
                for (String[] c : validCases) {
                    assertBatchQuery(
                            "SELECT id, sum(v) OVER (ORDER BY other_ts RANGE BETWEEN " + c[0] + " PRECEDING AND CURRENT ROW) s FROM trl ORDER BY id",
                            c[1]
                    );
                }

                // Exact error positions and messages for invalid temporal RANGE offset literals
                final String[][] invalidCases = {
                        {"'a' HOUR", "'a'", "integer offset expected for RANGE frame [orderType=TIMESTAMP, offsetType=CHAR]"},
                        {"'-1' HOUR", "'-1'", "non-negative RANGE frame offset expected"},
                        {"'-9223372036854775808' HOUR", "'-9223372036854775808'", "integer offset expected for RANGE frame [orderType=TIMESTAMP, offsetType=STRING]"},
                        {"'' HOUR", "''", "integer offset expected for RANGE frame [orderType=TIMESTAMP, offsetType=STRING]"},
                        {"' 1 ' HOUR", "' 1 '", "integer offset expected for RANGE frame [orderType=TIMESTAMP, offsetType=STRING]"},
                        {"'abc' HOUR", "'abc'", "integer offset expected for RANGE frame [orderType=TIMESTAMP, offsetType=STRING]"},
                        {"1.5 HOUR", "1.5", "integer offset expected for RANGE frame [orderType=TIMESTAMP, offsetType=DOUBLE]"},
                        {"'1'", "'1'", "integer offset expected for RANGE frame [orderType=TIMESTAMP, offsetType=CHAR]"},
                };
                for (String[] c : invalidCases) {
                    final String sql = "SELECT sum(v) OVER (ORDER BY other_ts RANGE BETWEEN " + c[0] + " PRECEDING AND CURRENT ROW) FROM trl";
                    assertExceptionNoLeakCheck(sql, sql.indexOf(c[1]), c[2]);
                }
            });
        });
    }

    @Test
    public void testBatchNthValueIgnoreNullsAllTypesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE nv_t (
                        id INT,
                        vd DOUBLE,
                        vl LONG,
                        vdt DATE,
                        vts TIMESTAMP,
                        vdec DECIMAL(10, 2),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    INSERT INTO nv_t VALUES
                        (1, NULL, NULL, NULL, NULL, NULL, '2024-01-01T00:00:01.000000Z'),
                        (2, 10.0, 100L, '2024-01-01', '2024-01-01T00:00:01.000000Z', 1.10m, '2024-01-01T00:00:02.000000Z'),
                        (3, NULL, NULL, NULL, NULL, NULL, '2024-01-01T00:00:03.000000Z'),
                        (4, 20.0, 200L, '2024-01-02', '2024-01-02T00:00:02.000000Z', 2.20m, '2024-01-01T00:00:04.000000Z'),
                        (5, 30.0, 300L, '2024-01-03', '2024-01-03T00:00:03.000000Z', 3.30m, '2024-01-01T00:00:05.000000Z')""");

            withBatchEngine(() -> {
                // Default running frame (non-extended): must still route NTH_VALUE IGNORE NULLS to StoredWindow
                assertBatchQuery("""
                        SELECT id,
                               nth_value(vd, 2) IGNORE NULLS OVER (ORDER BY ts) nd,
                               nth_value(vl, 2) IGNORE NULLS OVER (ORDER BY ts) nl,
                               nth_value(vdt, 2) IGNORE NULLS OVER (ORDER BY ts) ndt,
                               nth_value(vts, 2) IGNORE NULLS OVER (ORDER BY ts) nts,
                               nth_value(vdec, 2) IGNORE NULLS OVER (ORDER BY ts) ndec
                        FROM nv_t
                        ORDER BY id""", """
                        id\tnd\tnl\tndt\tnts\tndec
                        1\tnull\tnull\t\t\t
                        2\tnull\tnull\t\t\t
                        3\tnull\tnull\t\t\t
                        4\t20.0\t200\t2024-01-02T00:00:00.000Z\t2024-01-02T00:00:02.000000Z\t2.20
                        5\t20.0\t200\t2024-01-02T00:00:00.000Z\t2024-01-02T00:00:02.000000Z\t2.20
                        """);

                // Extended ROWS / FOLLOWING / EXCLUDE CURRENT ROW with both IGNORE NULLS and explicit RESPECT NULLS
                assertBatchQuery("""
                        SELECT id,
                               nth_value(vd, 2) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 3 FOLLOWING EXCLUDE CURRENT ROW) ign,
                               nth_value(vd, 2) RESPECT NULLS OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 3 FOLLOWING EXCLUDE CURRENT ROW) resp,
                               nth_value(vdec, 2) IGNORE NULLS OVER (ORDER BY id GROUPS BETWEEN CURRENT ROW AND 3 FOLLOWING EXCLUDE CURRENT ROW) ign_dec
                        FROM nv_t
                        ORDER BY id""", """
                        id\tign\tresp\tign_dec
                        1\t20.0\tnull\t2.20
                        2\t30.0\t20.0\t3.30
                        3\t30.0\t30.0\t3.30
                        4\tnull\tnull\t
                        5\tnull\tnull\t
                        """);
            });
        });
    }

    @Test
    public void testRangeZeroOffsetExcludeGroupEmptyFrame() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE rz (id INT, k INT, kd DOUBLE, dec DECIMAL(10, 2), ts TIMESTAMP)");
            execute("""
                    INSERT INTO rz VALUES
                        (1, 10, 1.0, 1.00m, '2024-01-01T00:00:00.000000Z'),
                        (2, 10, 1.0, 1.00m, '2024-01-01T00:00:00.000000Z'),
                        (3, 20, 2.0, 2.00m, '2024-01-01T00:00:01.000000Z')
                    """);

            withBatchEngine(() -> {
                // Zero-offset RANGE frames with EXCLUDE GROUP are always empty; verify both function orders
                // beside non-empty peer frames, plus EXCLUDE CURRENT ROW (non-empty when peers exist).
                assertBatchQuery("""
                        SELECT id,
                               count(*) OVER (ORDER BY k RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING EXCLUDE GROUP) AS eg_first,
                               count(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS cur_second,
                               count(*) OVER (ORDER BY k RANGE BETWEEN 0 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS eg_lo,
                               count(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND 0 FOLLOWING EXCLUDE GROUP) AS eg_hi,
                               sum(id) OVER (ORDER BY k RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING EXCLUDE GROUP) AS eg_sum,
                               count(*) OVER (ORDER BY k RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING EXCLUDE CURRENT ROW) AS ecr
                        FROM rz
                        ORDER BY id
                        """, """
                        id\teg_first\tcur_second\teg_lo\teg_hi\teg_sum\tecr
                        1\t0\t2\t0\t0\tnull\t1
                        2\t0\t2\t0\t0\tnull\t1
                        3\t0\t1\t0\t0\tnull\t0
                        """);

                // Reversed order in SELECT (non-empty frame first, zero-offset EXCLUDE GROUP second) plus DOUBLE/DECIMAL/TIMESTAMP.
                assertBatchQuery("""
                        SELECT id,
                               count(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS cur_first,
                               count(*) OVER (ORDER BY k RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING EXCLUDE GROUP) AS eg_second,
                               count(*) OVER (ORDER BY kd RANGE BETWEEN 0.0 PRECEDING AND 0.0 FOLLOWING EXCLUDE GROUP) AS eg_dbl,
                               count(*) OVER (ORDER BY dec RANGE BETWEEN 0.00m PRECEDING AND 0.00m FOLLOWING EXCLUDE GROUP) AS eg_dec,
                               count(*) OVER (ORDER BY ts RANGE BETWEEN 0 SECOND PRECEDING AND 0 SECOND FOLLOWING EXCLUDE GROUP) AS eg_ts
                        FROM rz
                        ORDER BY id
                        """, """
                        id\tcur_first\teg_second\teg_dbl\teg_dec\teg_ts
                        1\t2\t0\t0\t0\t0
                        2\t2\t0\t0\t0\t0
                        3\t1\t0\t0\t0\t0
                        """);
            });
        });
    }

    @Test
    public void testMultiPieceParallelAndFloatDoubleInfinitiesNan() throws Exception {
        assertMemoryLeak(() -> {
            // 1. FLOAT and DOUBLE ORDER BY keys with real -Infinity, -1.0, -0.0, +0.0, 1.0, +Infinity, NaN
            // QuestDB treats all non-finite floats (NaN, -Infinity, +Infinity) as NULL in a single NULL peer group.
            execute("CREATE TABLE flt_inf (id INT, kf FLOAT, kd DOUBLE, v DOUBLE)");
            execute("""
                    INSERT INTO flt_inf VALUES
                        (1, NaN::FLOAT, NaN, 1.0),
                        (2, '-Infinity'::FLOAT, '-Infinity'::DOUBLE, 2.0),
                        (3, '-Infinity'::FLOAT, '-Infinity'::DOUBLE, 4.0),
                        (4, -1.0f, -1.0, 8.0),
                        (5, -0.0f, -0.0, 16.0),
                        (6, 0.0f, 0.0, 32.0),
                        (7, 1.0f, 1.0, 64.0),
                        (8, 'Infinity'::FLOAT, 'Infinity'::DOUBLE, 128.0),
                        (9, 'Infinity'::FLOAT, 'Infinity'::DOUBLE, 256.0)""");

            withBatchEngine(() -> {
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY kf ASC RANGE BETWEEN 1.0 PRECEDING AND 1.0 FOLLOWING) sf_asc,
                               sum(v) OVER (ORDER BY kd ASC RANGE BETWEEN 1.0 PRECEDING AND 1.0 FOLLOWING) sd_asc,
                               sum(v) OVER (ORDER BY kd DESC NULLS LAST RANGE BETWEEN 1.0 PRECEDING AND 1.0 FOLLOWING) sd_desc,
                               sum(v) OVER (ORDER BY kd ASC NULLS LAST, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sd_run_last
                        FROM flt_inf
                        ORDER BY id""", """
                        id\tsf_asc\tsd_asc\tsd_desc\tsd_run_last
                        1\t391.0\t391.0\t391.0\t121.0
                        2\t391.0\t391.0\t391.0\t123.0
                        3\t391.0\t391.0\t391.0\t127.0
                        4\t56.0\t56.0\t56.0\t8.0
                        5\t120.0\t120.0\t120.0\t24.0
                        6\t120.0\t120.0\t120.0\t56.0
                        7\t112.0\t112.0\t112.0\t120.0
                        8\t391.0\t391.0\t391.0\t255.0
                        9\t391.0\t391.0\t391.0\t511.0
                        """);
            });
        });

        // 2. Multi-piece (>= 5_500 rows, > 4 * PIECE) single-partition and multi-partition parallel execution
        runParallel(4, (db, compiler, context) -> {
            final int rowCount = 5_500;
            db.execute("""
                    CREATE TABLE mp_t AS (
                        SELECT x::INT id,
                               ('p' || (x % 3))::SYMBOL p,
                               (CASE WHEN x % 25 = 0 THEN NULL ELSE ((x * 7) % 100)::INT END) k,
                               (CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 19)::DOUBLE END) v,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(5_500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final QueryEngine prev = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = """
                        SELECT id, p, k, v,
                               sum(v) OVER (ORDER BY k ASC RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING EXCLUDE TIES) AS sr_single,
                               count(*) OVER (PARTITION BY p ORDER BY k ASC GROUPS BETWEEN 1 PRECEDING AND 2 FOLLOWING EXCLUDE GROUP) AS cg_part,
                               nth_value(v, 2) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 3 FOLLOWING EXCLUDE CURRENT ROW) AS nv_single
                        FROM mp_t
                        ORDER BY id""";
                try (RecordCursorFactory factory = db.select(sql, context);
                     RecordCursor cursor = factory.getCursor(context)) {
                    final ObjList<OracleRow> rows = new ObjList<>(rowCount);
                    final double[] actualSr = new double[rowCount];
                    final long[] actualCg = new long[rowCount];
                    final double[] actualNv = new double[rowCount];
                    int rowIdx = 0;
                    while (cursor.hasNext()) {
                        final Record rec = cursor.getRecord();
                        final int id = rec.getInt(0);
                        final String p = rec.getSymA(1).toString();
                        final int k = rec.getInt(2);
                        final double v = rec.getDouble(3);
                        rows.add(new OracleRow(
                                id,
                                p,
                                k == Numbers.INT_NULL ? null : BigDecimal.valueOf(k),
                                BigDecimal.valueOf(id),
                                v,
                                Double.NaN,
                                null
                        ));
                        actualSr[rowIdx] = rec.getDouble(4);
                        actualCg[rowIdx] = rec.getLong(5);
                        actualNv[rowIdx] = rec.getDouble(6);
                        rowIdx++;
                    }
                    Assert.assertEquals(rowCount, rowIdx);

                    final ObjList<OracleOutput> expSr = Sql2011WindowOracle.evaluate(
                            rows, false, false,
                            OracleFrame.range(OracleBound.preceding(BigDecimal.valueOf(3)), OracleBound.following(BigDecimal.valueOf(3)), OracleExclusion.TIES)
                    );
                    final ObjList<OracleOutput> expCg = Sql2011WindowOracle.evaluate(
                            rows, true, false,
                            OracleFrame.groups(OracleBound.preceding(1), OracleBound.following(2), OracleExclusion.GROUP)
                    );
                    final ObjList<OracleOutput> expNv = Sql2011WindowOracle.evaluateBySecondaryKey(
                            rows, false, false,
                            OracleFrame.rows(OracleBound.preceding(1), OracleBound.following(3), OracleExclusion.CURRENT_ROW)
                    );
                    for (int i = 0; i < rowCount; i++) {
                        assertDoubleClose("sr_single row " + i, expSr.getQuick(i).sum, actualSr[i]);
                        Assert.assertEquals("cg_part row " + i, expCg.getQuick(i).countStar, actualCg[i]);
                        assertDoubleClose("nv_single row " + i, expNv.getQuick(i).nth2ValueIgnoreNulls, actualNv[i]);
                    }
                }
            } finally {
                context.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testOrderByNullsFirstLastRowsGroupsRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nf_t (id INT, k INT, v DOUBLE)");
            execute("""
                    INSERT INTO nf_t VALUES
                        (1, NULL, 1.0),
                        (2, 10, 2.0),
                        (3, 10, 4.0),
                        (4, 20, 8.0),
                        (5, NULL, 16.0)""");

            withBatchEngine(() -> {
                // EXPLAIN shows non-default NULL placements (nulls last for ASC, nulls first for DESC)
                assertExplainContains(
                        "SELECT sum(v) OVER (ORDER BY k ASC NULLS LAST ROWS UNBOUNDED PRECEDING) FROM nf_t",
                        "k nulls last"
                );
                assertExplainContains(
                        "SELECT sum(v) OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN 5 FOLLOWING AND UNBOUNDED FOLLOWING) FROM nf_t",
                        "k desc nulls first"
                );

                // ASC NULLS FIRST vs ASC NULLS LAST across ROWS, GROUPS, and RANGE
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY k ASC NULLS FIRST ROWS UNBOUNDED PRECEDING) r_af,
                               sum(v) OVER (ORDER BY k ASC NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) g_af,
                               sum(v) OVER (ORDER BY k ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 5 PRECEDING) rg_af,
                               sum(v) OVER (ORDER BY k ASC NULLS LAST ROWS UNBOUNDED PRECEDING) r_al,
                               sum(v) OVER (ORDER BY k ASC NULLS LAST GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) g_al,
                               sum(v) OVER (ORDER BY k ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 5 PRECEDING) rg_al
                        FROM nf_t
                        ORDER BY id""", """
                        id\tr_af\tg_af\trg_af\tr_al\tg_al\trg_al
                        1\t1.0\t17.0\t17.0\t15.0\t25.0\t31.0
                        2\t19.0\t23.0\t17.0\t2.0\t6.0\tnull
                        3\t23.0\t23.0\t17.0\t6.0\t6.0\tnull
                        4\t31.0\t14.0\t23.0\t14.0\t14.0\t6.0
                        5\t17.0\t17.0\t17.0\t31.0\t25.0\t31.0
                        """);

                // DESC NULLS FIRST vs DESC NULLS LAST across GROUPS and RANGE
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY k DESC NULLS FIRST GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING) g_df,
                               sum(v) OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN 5 FOLLOWING AND UNBOUNDED FOLLOWING) rg_df,
                               sum(v) OVER (ORDER BY k DESC NULLS LAST RANGE BETWEEN 5 FOLLOWING AND UNBOUNDED FOLLOWING) rg_dl
                        FROM nf_t
                        ORDER BY id""", """
                        id\tg_df\trg_df\trg_dl
                        1\t25.0\t31.0\t17.0
                        2\t6.0\tnull\t17.0
                        3\t6.0\tnull\t17.0
                        4\t14.0\t6.0\t23.0
                        5\t25.0\t31.0\t17.0
                        """);

                // SQL view round-trip & QueryModel.toSink preserve DESC + NULLS FIRST / NULLS LAST
                execute("""
                        CREATE VIEW nf_view AS (
                            SELECT id,
                                   sum(v) OVER (ORDER BY k DESC NULLS FIRST GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING) g_df,
                                   sum(v) OVER (ORDER BY k ASC NULLS LAST ROWS UNBOUNDED PRECEDING) r_al
                            FROM nf_t
                        )""");
                assertBatchQuery("SELECT id, g_df, r_al FROM nf_view ORDER BY id", """
                        id\tg_df\tr_al
                        1\t25.0\t15.0
                        2\t6.0\t2.0
                        3\t6.0\t6.0
                        4\t14.0\t14.0
                        5\t25.0\t31.0
                        """);

                final StringSink modelSink = new StringSink();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final ExecutionModel model = compiler.generateExecutionModel(
                            "SELECT sum(v) OVER (ORDER BY k DESC NULLS FIRST), sum(v) OVER (ORDER BY k ASC NULLS LAST) FROM nf_t",
                            sqlExecutionContext
                    );
                    Assert.assertEquals(ExecutionModel.QUERY, model.getModelType());
                    ((Sinkable) model).toSink(modelSink);
                }
                TestUtils.assertContains(modelSink, "order by k desc nulls first");
                TestUtils.assertContains(modelSink, "order by k nulls last");
            });
        });
    }

    @Test
    public void testOrderByExpressionsInWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE expr_t (id INT, p SYMBOL, a INT, b INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO expr_t VALUES
                        (1, 'p1', 1, 2, 10.0, '2024-01-01T00:00:01.000000Z'),
                        (2, 'p1', 2, 1, 20.0, '2024-01-01T00:00:02.000000Z'),
                        (3, 'p1', 3, 2, 30.0, '2024-01-01T00:00:03.000000Z'),
                        (4, 'p1', 4, 4, 40.0, '2024-01-01T00:00:04.000000Z'),
                        (5, 'p2', 5, 1, 50.0, '2024-01-01T00:00:05.000000Z'),
                        (6, 'p2', 2, 2, 60.0, '2024-01-01T00:00:06.000000Z')""");

            withBatchEngine(() -> {
                // a+b: p1 -> (1:3, 2:3, 3:5, 4:8); p2 -> (6:4, 5:6)
                assertBatchQuery("""
                        SELECT id + 100 AS id100,
                               sum(v) OVER (PARTITION BY p ORDER BY a + b RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS sr,
                               sum(v) OVER (PARTITION BY p ORDER BY a + b GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING EXCLUDE TIES) AS sg,
                               sum(v) OVER (PARTITION BY p ORDER BY -a ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS sn
                        FROM expr_t
                        ORDER BY id100""", """
                        id100\tsr\tsg\tsn
                        101\t60.0\t40.0\tnull
                        102\t60.0\t50.0\t10.0
                        103\t60.0\t70.0\t30.0
                        104\t40.0\t40.0\t50.0
                        105\t110.0\t50.0\t60.0
                        106\t110.0\t110.0\tnull
                        """);

                // Named window inheriting ORDER BY expression
                assertBatchQuery("""
                        SELECT id, sum(v) OVER w AS s
                        FROM expr_t
                        WINDOW w AS (PARTITION BY p ORDER BY a * 2 + b DESC RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING)
                        ORDER BY id""", """
                        id\ts
                        1\t30.0
                        2\t60.0
                        3\t50.0
                        4\t40.0
                        5\t50.0
                        6\t60.0
                        """);
            });
        });
    }

    @Test
    public void testParserAndBinderErrorsExactPositions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE err_t (
                        id INT,
                        a_int INT,
                        a_long LONG,
                        a_double DOUBLE,
                        a_date DATE,
                        a_ts TIMESTAMP,
                        a_ts_ns TIMESTAMP_NS,
                        a_dec DECIMAL(10, 2),
                        a_str STRING,
                        a_vc VARCHAR,
                        a_sym SYMBOL,
                        a_bool BOOLEAN,
                        a_uuid UUID,
                        v DOUBLE,
                        w DOUBLE
                    ) TIMESTAMP(a_ts) PARTITION BY DAY""");
            execute("""
                    INSERT INTO err_t VALUES (
                        1, 10, 100L, 1.5, '2024-01-01', '2024-01-01T00:00:00.000000Z',
                        '2024-01-01T00:00:00.000000000Z', 12.34m, 's', 'v', 'sym', true,
                        '00000000-0000-0000-0000-000000000001', 1.0, 2.0
                    )""");

            withBatchEngine(() -> {
                // BETWEEN X FOLLOWING AND CURRENT ROW -> rejected at ROW token
                final String folCur = "SELECT sum(v) OVER (ORDER BY a_int ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(folCur, folCur.indexOf("ROW)"), "frame starting from FOLLOWING must end with FOLLOWING");

                // GROUPS without ORDER BY
                final String groupsNoOrder = "SELECT sum(v) OVER (GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(groupsNoOrder, groupsNoOrder.indexOf("GROUPS"), "GROUPS mode requires an ORDER BY clause");

                // RANGE with offset and 0 or 2 ORDER BY columns
                final String rangeZeroOrder = "SELECT sum(v) OVER (RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(rangeZeroOrder, rangeZeroOrder.indexOf("RANGE"), "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column");

                final String rangeTwoOrder = "SELECT sum(v) OVER (ORDER BY a_int, a_long RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(rangeTwoOrder, rangeTwoOrder.indexOf("RANGE"), "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column");

                // Negative offsets (int, double, decimal, -Infinity)
                final String negInt = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN -1 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(negInt, negInt.indexOf("-1"), "non-negative RANGE frame offset expected");

                final String negDbl = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN -1.5 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(negDbl, negDbl.indexOf("-1.5"), "non-negative RANGE frame offset expected");

                final String negDec = "SELECT sum(v) OVER (ORDER BY a_dec RANGE BETWEEN -0.5m PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(negDec, negDec.indexOf("-0.5m"), "non-negative RANGE frame offset expected");

                // Non-finite float/double constant expressions (+/-Infinity, overflow) fold through
                // DoubleConstant.newInstance / FloatConstant.newInstance to NULL/NaN in QuestDB.
                final String negInfDbl = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN '-Infinity'::DOUBLE PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(negInfDbl, negInfDbl.indexOf("'-Infinity'::DOUBLE"), "RANGE frame offset cannot be NaN");

                final String negInfFlt = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN '-Infinity'::FLOAT PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(negInfFlt, negInfFlt.indexOf("'-Infinity'::FLOAT"), "RANGE frame offset cannot be NaN");

                // NULL offsets
                final String nullUntyped = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN NULL PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nullUntyped, nullUntyped.indexOf("NULL"), "RANGE frame offset cannot be NULL");

                final String nullInt = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN NULL::INT PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nullInt, nullInt.indexOf("NULL::INT"), "RANGE frame offset cannot be NULL");

                final String nullDec = "SELECT sum(v) OVER (ORDER BY a_dec RANGE BETWEEN NULL::DECIMAL(5,2) PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nullDec, nullDec.indexOf("NULL::DECIMAL"), "RANGE frame offset cannot be NULL");

                // NaN and +Infinity offsets (bare NaN is untyped NULL in QuestDB; typed NaN/Infinity fold to DOUBLE/FLOAT NaN)
                final String nanUntyped = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN NaN PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nanUntyped, nanUntyped.indexOf("NaN"), "RANGE frame offset cannot be NULL");

                final String nanDbl = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN NaN::DOUBLE PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nanDbl, nanDbl.indexOf("NaN::DOUBLE"), "RANGE frame offset cannot be NaN");

                final String nanFlt = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN NaN::FLOAT PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nanFlt, nanFlt.indexOf("NaN::FLOAT"), "RANGE frame offset cannot be NaN");

                final String nanDiv = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN 0.0 / 0.0 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nanDiv, nanDiv.indexOf("0.0 / 0.0"), "RANGE frame offset cannot be NaN");

                final String posInfDbl = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN 'Infinity'::DOUBLE PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(posInfDbl, posInfDbl.indexOf("'Infinity'::DOUBLE"), "RANGE frame offset cannot be NaN");

                final String posInfFlt = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN 'Infinity'::FLOAT PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(posInfFlt, posInfFlt.indexOf("'Infinity'::FLOAT"), "RANGE frame offset cannot be NaN");

                final String overflowInfDbl = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN 1e308 * 10.0 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(overflowInfDbl, overflowInfDbl.indexOf("1e308 * 10.0"), "RANGE frame offset cannot be NaN");

                // Non-constant, bind variable, and column offsets
                final String nonConst = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN rnd_int() PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nonConst, nonConst.indexOf("rnd_int()"), "constant expression expected");

                bindVariableService.clear();
                bindVariableService.setInt(0, 5);
                final String bindVar = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN $1 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(bindVar, bindVar.indexOf("$1"), "constant expression expected");
                bindVariableService.clear();

                final String colOffset = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN a_int PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(colOffset, colOffset.indexOf("a_int PRECEDING"), "Invalid column: a_int");

                // Wrong offset types
                final String strOnInt = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN '5' PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(strOnInt, strOnInt.indexOf("'5'"), "integer offset expected for RANGE frame");

                final String dblOnInt = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(dblOnInt, dblOnInt.indexOf("1.5"), "integer offset expected for RANGE frame");

                final String decOnInt = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN 1.5m PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(decOnInt, decOnInt.indexOf("1.5m"), "integer offset expected for RANGE frame");

                final String castDblOnDec = "SELECT sum(v) OVER (ORDER BY a_dec RANGE BETWEEN (1.5)::DOUBLE PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(castDblOnDec, castDblOnDec.indexOf("(1.5)"), "decimal or integer offset expected for RANGE frame");

                final String boolOnDbl = "SELECT sum(v) OVER (ORDER BY a_double RANGE BETWEEN true PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(boolOnDbl, boolOnDbl.indexOf("true"), "numeric offset expected for RANGE frame");

                // Unsupported RANGE ORDER BY types
                final ObjList<String> unsupportedOrderCols = new ObjList<>();
                unsupportedOrderCols.add("a_str");
                unsupportedOrderCols.add("a_vc");
                unsupportedOrderCols.add("a_sym");
                unsupportedOrderCols.add("a_bool");
                unsupportedOrderCols.add("a_uuid");
                for (int i = 0, n = unsupportedOrderCols.size(); i < n; i++) {
                    final String col = unsupportedOrderCols.getQuick(i);
                    final String sql = "SELECT sum(v) OVER (ORDER BY " + col + " RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                    assertExceptionNoLeakCheck(sql, sql.indexOf(col), "RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type:");
                }

                // Time unit on numeric RANGE ORDER BY
                final String unitOnInt = "SELECT sum(v) OVER (ORDER BY a_int RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(unitOnInt, unitOnInt.indexOf("1 SECOND"), "time unit is not supported for numeric RANGE ORDER BY type: INT");

                // Sub-millisecond time unit on DATE RANGE
                final String usOnDate = "SELECT sum(v) OVER (ORDER BY a_date RANGE BETWEEN 10 MICROSECOND PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(usOnDate, usOnDate.indexOf("10 MICROSECOND"), "sub-millisecond time unit is not supported for DATE RANGE frame");

                final String nsOnDate = "SELECT sum(v) OVER (ORDER BY a_date RANGE BETWEEN 10 NANOSECOND PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(nsOnDate, nsOnDate.indexOf("10 NANOSECOND"), "sub-millisecond time unit is not supported for DATE RANGE frame");

                // Temporal overflow
                final String dateOverflow = "SELECT sum(v) OVER (ORDER BY a_date RANGE BETWEEN 9223372036854775807 DAY PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(dateOverflow, dateOverflow.indexOf("9223372036854775807"), "RANGE frame start is out of range for DATE");

                final String tsOverflow = "SELECT sum(v) OVER (ORDER BY a_ts RANGE BETWEEN 1 SECOND PRECEDING AND 9223372036854775807 DAY FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(tsOverflow, tsOverflow.indexOf("9223372036854775807"), "RANGE frame end is out of range for TIMESTAMP");

                final String tsNsOverflow = "SELECT sum(v) OVER (ORDER BY a_ts_ns RANGE BETWEEN 9223372036854775807 DAY PRECEDING AND 1 SECOND FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(tsNsOverflow, tsNsOverflow.indexOf("9223372036854775807"), "RANGE frame start is out of range for TIMESTAMP_NS");

                // Non-RowsFrames window functions still reject extended frames
                final String pct = "SELECT percentile_cont(v, 0.5) OVER (ORDER BY a_ts ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(pct, pct.indexOf("FOLLOWING"), "frame start supports UNBOUNDED PRECEDING, _number_ PRECEDING and CURRENT ROW only");

                final String pctDisc = "SELECT percentile_disc(v, 0.5) OVER (ORDER BY a_int GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(pctDisc, pctDisc.indexOf("FOLLOWING"), "frame end supports _number_ PRECEDING and CURRENT ROW only");

                final String ema = "SELECT avg(v, 'alpha', 0.5) OVER (ORDER BY a_ts GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(ema, ema.indexOf("avg"), "function not implemented for given window parameters");

                final String vwema = "SELECT avg(v, 'period', 3, w) OVER (ORDER BY a_ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM err_t";
                assertExceptionNoLeakCheck(vwema, vwema.indexOf("EXCLUDE GROUP"), "only EXCLUDE NO OTHERS and EXCLUDE CURRENT ROW exclusion modes are supported");

                final String emaPeerRange = "SELECT avg(v, 'alpha', 0.5) OVER (ORDER BY a_int RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(emaPeerRange, emaPeerRange.indexOf("avg"), "avg() does not support framing; remove ROWS/RANGE clause");

                // Peer-RANGE frames (including inverted bounds like 1 PRECEDING AND 2 PRECEDING) on percentile_* / quantile_*
                // must be rejected cleanly, never short-circuited to whole partition.
                final String pctInvRange = "SELECT percentile_cont(v, 0.5) OVER (ORDER BY a_int RANGE BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM err_t";
                assertExceptionNoLeakCheck(pctInvRange, pctInvRange.indexOf("percentile_cont"), "percentile_cont window function only supports whole partition frames");

                final String pctDiscInvRange = "SELECT percentile_disc(v, 0.5) OVER (ORDER BY a_int RANGE BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM err_t";
                assertExceptionNoLeakCheck(pctDiscInvRange, pctDiscInvRange.indexOf("percentile_disc"), "percentile_disc window function only supports whole partition frames");

                final String pctDiscLongInvRange = "SELECT percentile_disc(a_long, 0.5) OVER (ORDER BY a_int RANGE BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM err_t";
                assertExceptionNoLeakCheck(pctDiscLongInvRange, pctDiscLongInvRange.indexOf("percentile_disc"), "percentile_disc window function only supports whole partition frames");

                final String qContInvRange = "SELECT quantile_cont(v, 0.5) OVER (ORDER BY a_int RANGE BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM err_t";
                assertExceptionNoLeakCheck(qContInvRange, qContInvRange.indexOf("quantile_cont"), "quantile_cont window function only supports whole partition frames");

                // Syntactically invalid BETWEEN CURRENT ROW AND PRECEDING on percentile_cont is rejected at parse time
                final String pctCurPrec = "SELECT percentile_cont(v, 0.5) OVER (ORDER BY a_int RANGE BETWEEN CURRENT ROW AND 1 PRECEDING) FROM err_t";
                assertExceptionNoLeakCheck(pctCurPrec, pctCurPrec.indexOf("PRECEDING"), "frame starting from CURRENT ROW must end with CURRENT ROW or FOLLOWING");

                // Negative subnormal decimal literal (-Double.MIN_VALUE) must still be rejected as negative
                final String negSubnormal = "SELECT sum(v) OVER (ORDER BY a_dec RANGE BETWEEN -5e-324 PRECEDING AND CURRENT ROW) FROM err_t";
                assertExceptionNoLeakCheck(negSubnormal, negSubnormal.indexOf("-5e-324"), "non-negative RANGE frame offset expected");

                // Malformed NULLS ordering clause in window ORDER BY
                final String badNulls = "SELECT sum(v) OVER (ORDER BY a_int NULLS foo) FROM err_t";
                assertExceptionNoLeakCheck(badNulls, badNulls.indexOf("foo"), "'first' or 'last' expected");

                // Aggregate and window calls inside window ORDER BY expression
                final String aggInOrder = "SELECT sum(v) OVER (ORDER BY sum(v) ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(aggInOrder, aggInOrder.indexOf("sum(v) ROWS"), "aggregate functions in order by are not supported");

                final String nestedAggInOrder = "SELECT sum(v) OVER (ORDER BY 1 + sum(v) ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(nestedAggInOrder, nestedAggInOrder.indexOf("sum(v) ROWS"), "Aggregate function cannot be passed as an argument");

                final String winInOrder = "SELECT sum(v) OVER (ORDER BY row_number() OVER () ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM err_t";
                assertExceptionNoLeakCheck(winInOrder, winInOrder.indexOf("row_number"), "window function is not allowed in ORDER BY clause of window specification");
            });
        });
    }

    @Test
    public void testRandomizedOracleComparisonAcrossModesAndTypes() throws Exception {
        assertMemoryLeak(() -> {
            final long seed = 0x5EED_2011_CAFE_BABEL;
            final Rnd rnd = new Rnd(seed, seed ^ 0x9E37_79B9_7F4A_7C15L);

            execute("""
                    CREATE TABLE rnd_t (
                        id INT,
                        p SYMBOL,
                        ki INT,
                        kl LONG,
                        kd DOUBLE,
                        kdec DECIMAL(10, 2),
                        kts TIMESTAMP,
                        v DOUBLE,
                        w DOUBLE,
                        d DECIMAL(10, 2)
                    )""");

            final int rowCount = 48;
            final ObjList<OracleRow> intRows = new ObjList<>(rowCount);
            final ObjList<OracleRow> longRows = new ObjList<>(rowCount);
            final ObjList<OracleRow> dblRows = new ObjList<>(rowCount);
            final ObjList<OracleRow> decRows = new ObjList<>(rowCount);
            final ObjList<OracleRow> tsRows = new ObjList<>(rowCount);

            final StringBuilder insert = new StringBuilder("INSERT INTO rnd_t VALUES ");
            for (int i = 0; i < rowCount; i++) {
                if (i > 0) {
                    insert.append(", ");
                }
                final String p = "p" + (rnd.nextPositiveInt() % 3);
                final boolean isKeyNull = rnd.nextPositiveInt() % 8 == 0;
                final int ki = isKeyNull ? Numbers.INT_NULL : (rnd.nextInt() % 7);
                final long kl = isKeyNull ? Numbers.LONG_NULL : (rnd.nextInt() % 9) * 10L;
                final double kd = isKeyNull ? Double.NaN : (rnd.nextInt() % 7) * 0.5;
                final BigDecimal kdec = isKeyNull ? null : BigDecimal.valueOf(rnd.nextInt() % 11, 1).setScale(2, RoundingMode.UNNECESSARY);
                final long kts = isKeyNull ? Numbers.LONG_NULL : 1_700_000_000_000_000L + (rnd.nextInt() % 7) * 1_000_000L;
                final boolean isVNull = rnd.nextPositiveInt() % 5 == 0;
                final double v = isVNull ? Double.NaN : (rnd.nextInt() % 20) * 0.5;
                final boolean isWNull = rnd.nextPositiveInt() % 5 == 0;
                final double w = isWNull ? Double.NaN : (rnd.nextInt() % 15) * 0.5;
                final BigDecimal d = isVNull ? null : BigDecimal.valueOf((long) (v * 100), 2);

                insert.append('(').append(i)
                        .append(", '").append(p).append('\'')
                        .append(", ").append(isKeyNull ? "NULL" : ki)
                        .append(", ").append(isKeyNull ? "NULL" : kl + "L")
                        .append(", ").append(isKeyNull ? "NULL" : kd)
                        .append(", ").append(isKeyNull ? "NULL" : kdec.toPlainString() + "m")
                        .append(", ").append(isKeyNull ? "NULL" : kts + "::TIMESTAMP")
                        .append(", ").append(isVNull ? "NULL" : v)
                        .append(", ").append(isWNull ? "NULL" : w)
                        .append(", ").append(isVNull ? "NULL" : d.toPlainString() + "m")
                        .append(')');

                intRows.add(new OracleRow(i, p, isKeyNull ? null : BigDecimal.valueOf(ki), null, v, w, d));
                longRows.add(new OracleRow(i, p, isKeyNull ? null : BigDecimal.valueOf(kl), null, v, w, d));
                dblRows.add(new OracleRow(i, p, isKeyNull ? null : BigDecimal.valueOf(kd), null, v, w, d));
                decRows.add(new OracleRow(i, p, kdec, null, v, w, d));
                tsRows.add(new OracleRow(i, p, isKeyNull ? null : BigDecimal.valueOf(kts), null, v, w, d));
            }
            execute(insert.toString());

            final ObjList<OracleExclusion> exclusions = new ObjList<>();
            exclusions.add(OracleExclusion.NO_OTHERS);
            exclusions.add(OracleExclusion.CURRENT_ROW);
            exclusions.add(OracleExclusion.GROUP);
            exclusions.add(OracleExclusion.TIES);

            withBatchEngine(() -> {
                for (int trial = 0; trial < 36; trial++) {
                    final boolean isPartitioned = rnd.nextBoolean();
                    final boolean isDesc = rnd.nextBoolean();
                    final int modePick = rnd.nextPositiveInt() % 3; // 0=ROWS, 1=GROUPS, 2=RANGE
                    final OracleExclusion exclusion = exclusions.getQuick(rnd.nextPositiveInt() % exclusions.size());

                    final String orderCol;
                    final ObjList<OracleRow> dataset;
                    final String unitSuffix;
                    final BigDecimal unitScale;
                    if (modePick == 2) {
                        final int typePick = rnd.nextPositiveInt() % 5;
                        switch (typePick) {
                            case 0 -> {
                                orderCol = "ki";
                                dataset = intRows;
                                unitSuffix = "";
                                unitScale = BigDecimal.ONE;
                            }
                            case 1 -> {
                                orderCol = "kl";
                                dataset = longRows;
                                unitSuffix = "";
                                unitScale = BigDecimal.ONE;
                            }
                            case 2 -> {
                                orderCol = "kd";
                                dataset = dblRows;
                                unitSuffix = "";
                                unitScale = BigDecimal.ONE;
                            }
                            case 3 -> {
                                orderCol = "kdec";
                                dataset = decRows;
                                unitSuffix = "";
                                unitScale = BigDecimal.ONE;
                            }
                            default -> {
                                orderCol = "kts";
                                dataset = tsRows;
                                unitSuffix = " SECOND";
                                unitScale = BigDecimal.valueOf(1_000_000L);
                            }
                        }
                    } else {
                        orderCol = "ki";
                        dataset = intRows;
                        unitSuffix = "";
                        unitScale = BigDecimal.ONE;
                    }

                    final OracleBound lo = randomBound(rnd, true, modePick == 2, orderCol, unitScale);
                    OracleBound hi = randomBound(rnd, false, modePick == 2, orderCol, unitScale, lo);
                    // Avoid QuestDB's legacy default running RANGE (UNBOUNDED PRECEDING..CURRENT ROW EXCLUDE NO OTHERS),
                    // which intentionally preserves Legacy row-ending semantics for backward compatibility.
                    if (modePick == 2
                            && lo.kind == BoundKind.UNBOUNDED_PRECEDING
                            && hi.kind == BoundKind.CURRENT_ROW
                            && exclusion == OracleExclusion.NO_OTHERS) {
                        hi = OracleBound.following(randomOffset(rnd, true, orderCol, unitScale));
                    }
                    final OracleFrame frame = switch (modePick) {
                        case 0 -> OracleFrame.rows(lo, hi, exclusion);
                        case 1 -> OracleFrame.groups(lo, hi, exclusion);
                        default -> OracleFrame.range(lo, hi, exclusion);
                    };

                    final String frameSql = frame.toSql(orderCol, unitSuffix, unitScale);
                    final String winClause = (isPartitioned ? "PARTITION BY p " : "")
                            + "ORDER BY " + orderCol + (isDesc ? " DESC " : " ASC ")
                            + frameSql;
                    final String sql = "SELECT id, "
                            + "count(*) OVER w, count(v) OVER w, sum(v) OVER w, avg(v) OVER w, min(v) OVER w, max(v) OVER w, "
                            + "first_value(v) OVER w, first_value(v) IGNORE NULLS OVER w, "
                            + "last_value(v) OVER w, last_value(v) IGNORE NULLS OVER w, "
                            + "nth_value(v, 2) OVER w, nth_value(v, 2) IGNORE NULLS OVER w "
                            + "FROM rnd_t WINDOW w AS (" + winClause + ") ORDER BY id";

                    final ObjList<OracleOutput> expected = Sql2011WindowOracle.evaluate(dataset, isPartitioned, isDesc, frame);
                    final String diag = "seed=" + seed + " trial=" + trial + " sql=" + sql;
                    try (RecordCursorFactory factory = select(sql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int row = 0;
                        while (cursor.hasNext()) {
                            final Record rec = cursor.getRecord();
                            Assert.assertEquals(diag + " id", row, rec.getInt(0));
                            final OracleOutput exp = expected.getQuick(row);
                            Assert.assertEquals(diag + " row=" + row + " count(*)", exp.countStar, rec.getLong(1));
                            Assert.assertEquals(diag + " row=" + row + " count(v)", exp.countVal, rec.getLong(2));
                            assertDoubleClose(diag + " row=" + row + " sum", exp.sum, rec.getDouble(3));
                            assertDoubleClose(diag + " row=" + row + " avg", exp.avg, rec.getDouble(4));
                            assertDoubleClose(diag + " row=" + row + " min", exp.min, rec.getDouble(5));
                            assertDoubleClose(diag + " row=" + row + " max", exp.max, rec.getDouble(6));
                            assertDoubleClose(diag + " row=" + row + " first", exp.firstValue, rec.getDouble(7));
                            assertDoubleClose(diag + " row=" + row + " first_ign", exp.firstValueIgnoreNulls, rec.getDouble(8));
                            assertDoubleClose(diag + " row=" + row + " last", exp.lastValue, rec.getDouble(9));
                            assertDoubleClose(diag + " row=" + row + " last_ign", exp.lastValueIgnoreNulls, rec.getDouble(10));
                            assertDoubleClose(diag + " row=" + row + " nth2", exp.nth2Value, rec.getDouble(11));
                            assertDoubleClose(diag + " row=" + row + " nth2_ign", exp.nth2ValueIgnoreNulls, rec.getDouble(12));
                            row++;
                        }
                        Assert.assertEquals(diag + " rowCount", rowCount, row);
                    }
                }
            });
        });
    }

    @Test
    public void testTier1ExcludeModesRowsRangeGroupsAllFamilies() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<OracleRow> rows = createTier1Table();
            final ObjList<OracleFrame> frames = new ObjList<>();
            for (OracleExclusion ex : OracleExclusion.values()) {
                // ROWS sliding & whole-partition & CURRENT ROW
                frames.add(OracleFrame.rows(OracleBound.preceding(1), OracleBound.following(1), ex));
                frames.add(OracleFrame.rows(OracleBound.unboundedPreceding(), OracleBound.unboundedFollowing(), ex));
                frames.add(OracleFrame.rows(OracleBound.currentRow(), OracleBound.currentRow(), ex));
                // RANGE peer-aware sliding, running, and CURRENT ROW
                frames.add(OracleFrame.range(OracleBound.unboundedPreceding(), OracleBound.currentRow(), ex));
                frames.add(OracleFrame.range(OracleBound.preceding(BigDecimal.valueOf(10)), OracleBound.following(BigDecimal.valueOf(10)), ex));
                frames.add(OracleFrame.range(OracleBound.currentRow(), OracleBound.currentRow(), ex));
                // GROUPS sliding and CURRENT ROW
                frames.add(OracleFrame.groups(OracleBound.preceding(1), OracleBound.following(1), ex));
                frames.add(OracleFrame.groups(OracleBound.currentRow(), OracleBound.currentRow(), ex));
            }

            withBatchEngine(() -> {
                for (int i = 0, n = frames.size(); i < n; i++) {
                    final OracleFrame frame = frames.getQuick(i);
                    // Skip default RANGE UNBOUNDED PRECEDING..CURRENT ROW EXCLUDE NO OTHERS (legacy row-ending compat)
                    if (frame.mode == OracleMode.RANGE
                            && frame.lo.kind == BoundKind.UNBOUNDED_PRECEDING
                            && frame.hi.kind == BoundKind.CURRENT_ROW
                            && frame.exclusion == OracleExclusion.NO_OTHERS) {
                        continue;
                    }
                    verifyAll15Families(rows, true, false, frame);
                    verifyAll15Families(rows, false, false, frame);
                }

                // Unordered window with EXCLUDE GROUP / TIES / CURRENT ROW (all partition rows are peers)
                assertBatchQuery("""
                        SELECT id,
                               count(*) OVER (PARTITION BY p ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) c_cur,
                               count(*) OVER (PARTITION BY p ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) c_grp,
                               count(*) OVER (PARTITION BY p ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) c_tie,
                               last_value(v) OVER (PARTITION BY p ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) lv_cur,
                               last_value(v) OVER (PARTITION BY p ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) lv_tie
                        FROM t1
                        ORDER BY id""", """
                        id\tc_cur\tc_grp\tc_tie\tlv_cur\tlv_tie
                        1\t6\t0\t1\t7.0\t1.0
                        2\t6\t0\t1\t7.0\tnull
                        3\t6\t0\t1\t7.0\t3.0
                        4\t6\t0\t1\t7.0\t4.0
                        5\t6\t0\t1\t7.0\tnull
                        6\t6\t0\t1\t7.0\t6.0
                        7\t6\t0\t1\t6.0\t7.0
                        8\t3\t0\t1\t11.0\t8.0
                        9\t3\t0\t1\t11.0\tnull
                        10\t3\t0\t1\t11.0\t10.0
                        11\t3\t0\t1\t10.0\t11.0
                        """);
            });
        });
    }

    @Test
    public void testTier1GroupsAllBoundCombinationsAndMultiColumnOrder() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<OracleRow> rows = createTier1Table();
            final ObjList<OracleFrame> frames = new ObjList<>();
            frames.add(OracleFrame.groups(OracleBound.unboundedPreceding(), OracleBound.currentRow(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.unboundedPreceding(), OracleBound.preceding(1), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.unboundedPreceding(), OracleBound.following(1), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.unboundedPreceding(), OracleBound.unboundedFollowing(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.preceding(2), OracleBound.preceding(1), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.preceding(1), OracleBound.currentRow(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.preceding(1), OracleBound.following(1), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.preceding(1), OracleBound.unboundedFollowing(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.currentRow(), OracleBound.currentRow(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.currentRow(), OracleBound.following(2), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.currentRow(), OracleBound.unboundedFollowing(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.following(1), OracleBound.following(2), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.following(1), OracleBound.unboundedFollowing(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.preceding(0), OracleBound.following(0), OracleExclusion.NO_OTHERS));
            // Inverted GROUPS bounds -> empty frames
            frames.add(OracleFrame.groups(OracleBound.preceding(1), OracleBound.preceding(2), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.groups(OracleBound.following(2), OracleBound.following(1), OracleExclusion.NO_OTHERS));

            withBatchEngine(() -> {
                for (int i = 0, n = frames.size(); i < n; i++) {
                    final OracleFrame frame = frames.getQuick(i);
                    verifyAll15Families(rows, true, false, frame);
                    verifyAll15Families(rows, true, true, frame);
                }

                // Multi-column ORDER BY k1 ASC, k2 DESC with NULL peers
                execute("CREATE TABLE mg (id INT, k1 INT, k2 INT, v DOUBLE)");
                execute("""
                        INSERT INTO mg VALUES
                            (1, NULL, 1, 1.0),
                            (2, NULL, 1, 2.0),
                            (3, NULL, 2, 4.0),
                            (4, 1, 10, 8.0),
                            (5, 1, 10, 16.0),
                            (6, 1, 5, 32.0)""");
                // Order (k1 ASC NULLS FIRST, k2 DESC):
                // peer group 0: (k1=NULL, k2=2) -> id=3 (v=4)
                // peer group 1: (k1=NULL, k2=1) -> id=1,2 (v=1,2)
                // peer group 2: (k1=1, k2=10)   -> id=4,5 (v=8,16)
                // peer group 3: (k1=1, k2=5)    -> id=6 (v=32)
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY k1 ASC, k2 DESC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) s_all,
                               sum(v) OVER (ORDER BY k1 ASC, k2 DESC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) s_ties
                        FROM mg
                        ORDER BY id""", """
                        id\ts_all\ts_ties
                        1\t31.0\t29.0
                        2\t31.0\t30.0
                        3\t7.0\t7.0
                        4\t59.0\t43.0
                        5\t59.0\t51.0
                        6\t56.0\t56.0
                        """);
            });
        });
    }

    @Test
    public void testTier1RowsExtendedBoundsAllFamilies() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<OracleRow> rows = createTier1Table();
            final ObjList<OracleFrame> frames = new ObjList<>();
            frames.add(OracleFrame.rows(OracleBound.following(1), OracleBound.following(3), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.rows(OracleBound.following(2), OracleBound.unboundedFollowing(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.rows(OracleBound.currentRow(), OracleBound.unboundedFollowing(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.rows(OracleBound.preceding(1), OracleBound.unboundedFollowing(), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.rows(OracleBound.following(0), OracleBound.following(0), OracleExclusion.NO_OTHERS));
            // Inverted ROWS frames -> empty
            frames.add(OracleFrame.rows(OracleBound.following(3), OracleBound.following(1), OracleExclusion.NO_OTHERS));
            frames.add(OracleFrame.rows(OracleBound.preceding(1), OracleBound.preceding(3), OracleExclusion.NO_OTHERS));

            withBatchEngine(() -> {
                for (int i = 0, n = frames.size(); i < n; i++) {
                    final OracleFrame frame = frames.getQuick(i);
                    verifyAll15Families(rows, true, false, frame);
                    verifyAll15Families(rows, false, false, frame);
                }

                // Also verify non-DOUBLE value & min/max families (LONG, TIMESTAMP, DECIMAL)
                assertBatchQuery("""
                        SELECT id,
                               min(lv) OVER w min_l, max(lv) OVER w max_l,
                               first_value(lv) OVER w fv_l, last_value(lv) OVER w lv_l, nth_value(lv, 2) OVER w nv_l,
                               min(d) OVER w min_d, max(d) OVER w max_d,
                               first_value(d) IGNORE NULLS OVER w fv_d, last_value(d) IGNORE NULLS OVER w lv_d
                        FROM t1
                        WHERE p = 'b'
                        WINDOW w AS (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)
                        ORDER BY id""", """
                        id\tmin_l\tmax_l\tfv_l\tlv_l\tnv_l\tmin_d\tmax_d\tfv_d\tlv_d
                        8\t100\t100\tnull\t100\t100\t10.00\t10.00\t10.00\t10.00
                        9\t100\t110\t100\t110\t110\t10.00\t11.00\t10.00\t11.00
                        10\t110\t110\t110\t110\tnull\t11.00\t11.00\t11.00\t11.00
                        11\tnull\tnull\tnull\tnull\tnull\t\t\t\t
                        """);
            });
        });
    }

    @Test
    public void testTier2RangeAllDecimalWidthsAndDirectionalScaleRounding() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Directional Floor/Ceil Theorem on DECIMAL(10, 2) with scale-3 offsets 0.005m and 0.015m
            execute("CREATE TABLE dec_dir (id INT, k DECIMAL(10, 2), v DOUBLE)");
            execute("""
                    INSERT INTO dec_dir VALUES
                        (1, 1.00m, 1.0),
                        (2, 1.01m, 2.0),
                        (3, 1.02m, 4.0),
                        (4, 1.03m, 8.0),
                        (5, 1.04m, 16.0)""");

            withBatchEngine(() -> {
                // ASC:
                // - 0.005m PRECEDING .. 0.005m FOLLOWING: floor(0.005)=0.00 on both -> [x, x]
                // - 0.015m PRECEDING .. 0.005m PRECEDING: lo=floor(0.015)=0.01, hi=ceil(0.005)=0.01 -> [x-0.01, x-0.01]
                // - 0.005m FOLLOWING .. 0.015m FOLLOWING: lo=ceil(0.005)=0.01, hi=floor(0.015)=0.01 -> [x+0.01, x+0.01]
                // - untyped literal 0.005 (exact decimal literal text) matches 0.005m identically
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY k ASC RANGE BETWEEN 0.005m PRECEDING AND 0.005m FOLLOWING) inward,
                               sum(v) OVER (ORDER BY k ASC RANGE BETWEEN 0.015m PRECEDING AND 0.005m PRECEDING) prec_band,
                               sum(v) OVER (ORDER BY k ASC RANGE BETWEEN 0.005m FOLLOWING AND 0.015m FOLLOWING) foll_band,
                               sum(v) OVER (ORDER BY k ASC RANGE BETWEEN 0.005 PRECEDING AND 0.005 FOLLOWING) lit_inward
                        FROM dec_dir
                        ORDER BY id""", """
                        id\tinward\tprec_band\tfoll_band\tlit_inward
                        1\t1.0\tnull\t2.0\t1.0
                        2\t2.0\t1.0\t4.0\t2.0
                        3\t4.0\t2.0\t8.0\t4.0
                        4\t8.0\t4.0\t16.0\t8.0
                        5\t16.0\t8.0\tnull\t16.0
                        """);

                // DESC: PRECEDING moves toward LARGER values, FOLLOWING moves toward SMALLER values!
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY k DESC RANGE BETWEEN 0.005m PRECEDING AND 0.005m FOLLOWING) inward,
                               sum(v) OVER (ORDER BY k DESC RANGE BETWEEN 0.015m PRECEDING AND 0.005m PRECEDING) prec_band,
                               sum(v) OVER (ORDER BY k DESC RANGE BETWEEN 0.005m FOLLOWING AND 0.015m FOLLOWING) foll_band
                        FROM dec_dir
                        ORDER BY id""", """
                        id\tinward\tprec_band\tfoll_band
                        1\t1.0\t2.0\tnull
                        2\t2.0\t4.0\t1.0
                        3\t4.0\t8.0\t2.0
                        4\t8.0\t16.0\t4.0
                        5\t16.0\tnull\t8.0
                        """);

                // Integer offset rescaled up (s_off=0 < s_col=2), underscore integer literal, extreme scientific exponents, and wide EXPLAIN
                // - 10_000 (underscore thousands separator) spans entire [1.00, 1.04] partition
                // - 1e-80 & 5e-324 (smallest positive IEEE 754 subnormal double): FLOOR -> 0.00, CEILING -> 0.01
                // - 1e80: saturates cleanly to span entire partition
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) int_off,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 10_000 PRECEDING AND 10_000 FOLLOWING) underscore_off,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 1e-80 PRECEDING AND 1e-80 FOLLOWING) sci_tiny_inward,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 1e-80 FOLLOWING AND 0.015m FOLLOWING) sci_tiny_ceil,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 5e-324 PRECEDING AND 5e-324 FOLLOWING) subnorm_inward,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 5e-324 FOLLOWING AND 0.015m FOLLOWING) subnorm_ceil,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 1e80 PRECEDING AND 1e80 FOLLOWING) sci_huge,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 99999999999999999999999999999999999999m PRECEDING AND 99999999999999999999999999999999999999m FOLLOWING) huge_off
                        FROM dec_dir
                        ORDER BY id""", """
                        id\tint_off\tunderscore_off\tsci_tiny_inward\tsci_tiny_ceil\tsubnorm_inward\tsubnorm_ceil\tsci_huge\thuge_off
                        1\t31.0\t31.0\t1.0\t2.0\t1.0\t2.0\t31.0\t31.0
                        2\t31.0\t31.0\t2.0\t4.0\t2.0\t4.0\t31.0\t31.0
                        3\t31.0\t31.0\t4.0\t8.0\t4.0\t8.0\t31.0\t31.0
                        4\t31.0\t31.0\t8.0\t16.0\t8.0\t16.0\t31.0\t31.0
                        5\t31.0\t31.0\t16.0\tnull\t16.0\tnull\t31.0\t31.0
                        """);

                // EXPLAIN must print offsets wider than column declared precision without clamping (e.g. 10000.00 on DECIMAL(4, 2))
                execute("CREATE TABLE dec42 (k DECIMAL(4, 2), v DOUBLE)");
                execute("INSERT INTO dec42 VALUES (1.00m, 1.0)");
                assertExplainContains(
                        "SELECT sum(v) OVER (ORDER BY k RANGE BETWEEN 10000 PRECEDING AND 10000 FOLLOWING) FROM dec42",
                        "range between 10000.00 preceding and 10000.00 following"
                );

                // 2. All 6 DECIMAL physical widths: DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256
                execute("""
                        CREATE TABLE dec_widths (
                            id INT,
                            d8 DECIMAL(2, 1),
                            d16 DECIMAL(4, 2),
                            d32 DECIMAL(9, 2),
                            d64 DECIMAL(18, 4),
                            d128 DECIMAL(38, 6),
                            d256 DECIMAL(76, 6),
                            v DOUBLE
                        )""");
                execute("""
                        INSERT INTO dec_widths VALUES
                            (1, NULL, NULL, NULL, NULL, NULL, NULL, 1.0),
                            (2, -9.0m, -90.00m, -1000.00m, -100000.0000m, -90000000000000000000000000000000.000000m, -4000000000000000000000000000000000000000000000000000000000000000000000.000000m, 2.0),
                            (3, 0.0m, 0.00m, 0.00m, 0.0000m, 0.000000m, 0.000000m, 4.0),
                            (4, 0.5m, 0.50m, 10.00m, 10.0000m, 100.000000m, 100.000000m, 8.0),
                            (5, 9.0m, 90.00m, 1000.00m, 100000.0000m, 90000000000000000000000000000000.000000m, 4000000000000000000000000000000000000000000000000000000000000000000000.000000m, 16.0)""");

                // Note: for DECIMAL128, span between -9e31 and +9e31 is 1.8e32 (scale 6 -> 1.8e38 > i128::MAX = 1.701e38, fits in u128!)
                // For DECIMAL256, 9e69 (76-digit literal) spans [-4e69, +4e69], and 2e70 exercises scientific double -> U256 scaling.
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY d8 RANGE BETWEEN 0.5m PRECEDING AND 0.5m FOLLOWING) s8,
                               sum(v) OVER (ORDER BY d16 RANGE BETWEEN 0.50m PRECEDING AND 0.50m FOLLOWING) s16,
                               sum(v) OVER (ORDER BY d32 RANGE BETWEEN 10.00m PRECEDING AND 10.00m FOLLOWING) s32,
                               sum(v) OVER (ORDER BY d64 RANGE BETWEEN 10.0000m PRECEDING AND 10.0000m FOLLOWING) s64,
                               sum(v) OVER (ORDER BY d128 RANGE BETWEEN 100.000000m PRECEDING AND 100.000000m FOLLOWING) s128_narrow,
                               sum(v) OVER (ORDER BY d128 RANGE BETWEEN 200000000000000000000000000000000.000000m PRECEDING AND 200000000000000000000000000000000.000000m FOLLOWING) s128_wide,
                               sum(v) OVER (ORDER BY d256 RANGE BETWEEN 100.000000m PRECEDING AND 100.000000m FOLLOWING) s256_narrow,
                               sum(v) OVER (ORDER BY d256 RANGE BETWEEN 9000000000000000000000000000000000000000000000000000000000000000000000.000000m PRECEDING AND 9000000000000000000000000000000000000000000000000000000000000000000000.000000m FOLLOWING) s256_wide,
                               sum(v) OVER (ORDER BY d256 RANGE BETWEEN 2e70 PRECEDING AND 2e70 FOLLOWING) s256_wide_sci
                        FROM dec_widths
                        ORDER BY id""", """
                        id\ts8\ts16\ts32\ts64\ts128_narrow\ts128_wide\ts256_narrow\ts256_wide\ts256_wide_sci
                        1\t1.0\t1.0\t1.0\t1.0\t1.0\t1.0\t1.0\t1.0\t1.0
                        2\t2.0\t2.0\t2.0\t2.0\t2.0\t30.0\t2.0\t30.0\t30.0
                        3\t12.0\t12.0\t12.0\t12.0\t12.0\t30.0\t12.0\t30.0\t30.0
                        4\t12.0\t12.0\t12.0\t12.0\t12.0\t30.0\t12.0\t30.0\t30.0
                        5\t16.0\t16.0\t16.0\t16.0\t16.0\t30.0\t16.0\t30.0\t30.0
                        """);
            });
        });
    }

    @Test
    public void testTier2RangeNumericTypesAscDescAndBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE num_r (
                        id INT,
                        kb BYTE,
                        ks SHORT,
                        ki INT,
                        kl LONG,
                        kf FLOAT,
                        kd DOUBLE,
                        v DOUBLE
                    )""");
            execute("""
                    INSERT INTO num_r VALUES
                        (1, -128::BYTE, -32768::SHORT, NULL, NULL, NULL, NULL, 1.0),
                        (2, -128::BYTE, -32768::SHORT, -2147483647, -9223372036854775807L, -0.0f, -0.0, 2.0),
                        (3, 0::BYTE, 0::SHORT, 0, 0L, 0.0f, 0.0, 4.0),
                        (4, 10::BYTE, 100::SHORT, 10, 100L, 1.5f, 1.5, 8.0),
                        (5, 127::BYTE, 32767::SHORT, 2147483647, 9223372036854775807L, 3.0f, 3.0, 16.0)""");

            withBatchEngine(() -> {
                // BYTE and SHORT (including full-width offsets >= 255 / 65535 without signed wraparound)
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY kb ASC RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) sb_narrow,
                               sum(v) OVER (ORDER BY kb ASC RANGE BETWEEN 300 PRECEDING AND 300 FOLLOWING) sb_wide,
                               sum(v) OVER (ORDER BY ks DESC RANGE BETWEEN 100 PRECEDING AND 100 FOLLOWING) ss_desc,
                               sum(v) OVER (ORDER BY ks ASC RANGE BETWEEN 100000 PRECEDING AND 100000 FOLLOWING) ss_wide
                        FROM num_r
                        ORDER BY id""", """
                        id\tsb_narrow\tsb_wide\tss_desc\tss_wide
                        1\t3.0\t31.0\t3.0\t31.0
                        2\t3.0\t31.0\t3.0\t31.0
                        3\t12.0\t31.0\t12.0\t31.0
                        4\t12.0\t31.0\t12.0\t31.0
                        5\t16.0\t31.0\t16.0\t31.0
                        """);

                // INT and LONG boundary values (MIN+1, MAX, NULL, and huge offsets) + DESC
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY ki ASC RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) si_asc,
                               sum(v) OVER (ORDER BY ki DESC RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) si_desc,
                               sum(v) OVER (ORDER BY kl ASC RANGE BETWEEN 100 PRECEDING AND 100 FOLLOWING) sl_narrow,
                               sum(v) OVER (ORDER BY kl ASC RANGE BETWEEN 9223372036854775807 PRECEDING AND 9223372036854775807 FOLLOWING) sl_huge
                        FROM num_r
                        ORDER BY id""", """
                        id\tsi_asc\tsi_desc\tsl_narrow\tsl_huge
                        1\t1.0\t1.0\t1.0\t1.0
                        2\t2.0\t2.0\t2.0\t6.0
                        3\t12.0\t12.0\t12.0\t30.0
                        4\t12.0\t12.0\t12.0\t28.0
                        5\t16.0\t16.0\t16.0\t28.0
                        """);

                // FLOAT and DOUBLE (-0.0 == +0.0 peer equality, fractional offsets, -0.0 offset canonicalization, ASC & DESC)
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY kf ASC RANGE BETWEEN 1.5 PRECEDING AND 1.5 FOLLOWING) sf_asc,
                               sum(v) OVER (ORDER BY kd DESC RANGE BETWEEN 1.5 PRECEDING AND 1.5 FOLLOWING) sd_desc,
                               sum(v) OVER (ORDER BY kd ASC RANGE BETWEEN -0.0 PRECEDING AND -0.0 FOLLOWING) sd_neg0
                        FROM num_r
                        ORDER BY id""", """
                        id\tsf_asc\tsd_desc\tsd_neg0
                        1\t1.0\t1.0\t1.0
                        2\t14.0\t14.0\t6.0
                        3\t14.0\t14.0\t6.0
                        4\t30.0\t30.0\t8.0
                        5\t24.0\t24.0\t16.0
                        """);

                // SQL:2011 NULL-key semantics on inverted RANGE bounds:
                // Non-NULL rows get empty frame, NULL rows still match their NULL peer group!
                execute("CREATE TABLE inv_null (id INT, k INT, v DOUBLE)");
                execute("INSERT INTO inv_null VALUES (1, NULL, 10.0), (2, NULL, 20.0), (3, 5, 30.0), (4, 10, 40.0)");
                assertBatchQuery("""
                        SELECT id,
                               count(*) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 10 PRECEDING) c_inv_p,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 5 PRECEDING AND 10 PRECEDING) s_inv_p,
                               count(*) OVER (ORDER BY k RANGE BETWEEN 10 FOLLOWING AND 5 FOLLOWING) c_inv_f,
                               sum(v) OVER (ORDER BY k RANGE BETWEEN 10 FOLLOWING AND 5 FOLLOWING) s_inv_f
                        FROM inv_null
                        ORDER BY id""", """
                        id\tc_inv_p\ts_inv_p\tc_inv_f\ts_inv_f
                        1\t2\t30.0\t2\t30.0
                        2\t2\t30.0\t2\t30.0
                        3\t0\tnull\t0\tnull
                        4\t0\tnull\t0\tnull
                        """);
            });
        });
    }

    @Test
    public void testTier2RangeTemporalTypesAndSubUnitRounding() throws Exception {
        assertMemoryLeak(() -> {
            // 1. DATE (pre-1970, NULL, raw ms, MILLISECOND/SECOND/MINUTE/HOUR/DAY, ASC & DESC)
            execute("CREATE TABLE dt_t (id INT, d DATE, v DOUBLE)");
            execute("""
                    INSERT INTO dt_t VALUES
                        (1, NULL, 1.0),
                        (2, '1969-12-31T00:00:00.000Z', 2.0),
                        (3, '1970-01-01T00:00:00.000Z', 4.0),
                        (4, '1970-01-01T01:00:00.000Z', 8.0),
                        (5, '1970-01-02T00:00:00.000Z', 16.0)""");

            // 2. TIMESTAMP (microsecond) - non-designated column + nanosecond directional floor/ceil
            execute("CREATE TABLE ts_us_t (id INT, t TIMESTAMP, v DOUBLE)");
            execute("""
                    INSERT INTO ts_us_t VALUES
                        (1, NULL, 1.0),
                        (2, '2024-01-01T00:00:00.000000Z', 2.0),
                        (3, '2024-01-01T00:00:00.000001Z', 4.0),
                        (4, '2024-01-01T00:00:00.000002Z', 8.0),
                        (5, '2024-01-01T00:00:00.000003Z', 16.0)""");

            // 3. TIMESTAMP_NS (nanosecond) - designated and non-designated
            execute("CREATE TABLE ts_ns_t (id INT, t TIMESTAMP_NS, v DOUBLE) TIMESTAMP(t) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_ns_t VALUES
                        (1, '2024-01-01T00:00:00.000000100Z', 1.0),
                        (2, '2024-01-01T00:00:00.000000100Z', 2.0),
                        (3, '2024-01-01T00:00:00.000000600Z', 4.0),
                        (4, '2024-01-01T00:00:00.000001500Z', 8.0)""");

            withBatchEngine(() -> {
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY d ASC RANGE BETWEEN 1 DAY PRECEDING AND 1 HOUR FOLLOWING) s_day_hr,
                               sum(v) OVER (ORDER BY d DESC RANGE BETWEEN 1 HOUR PRECEDING AND 1 DAY FOLLOWING) s_desc,
                               sum(v) OVER (ORDER BY d ASC RANGE BETWEEN 3600000 PRECEDING AND 3600000 FOLLOWING) s_raw_ms
                        FROM dt_t
                        ORDER BY id""", """
                        id\ts_day_hr\ts_desc\ts_raw_ms
                        1\t1.0\t1.0\t1.0
                        2\t2.0\t2.0\t2.0
                        3\t14.0\t14.0\t12.0
                        4\t12.0\t12.0\t12.0
                        5\t28.0\t28.0\t16.0
                        """);

                // Nanosecond offset on microsecond TIMESTAMP:
                // - 1500ns PRECEDING..1500ns FOLLOWING: inward floor(1500/1000) = 1us on both sides -> [t-1us, t+1us]
                // - 2500ns PRECEDING..1500ns PRECEDING: lo=floor(2500)=2us, hi=ceil(1500)=2us -> [t-2us, t-2us]
                // - 1500ns FOLLOWING..2500ns FOLLOWING: lo=ceil(1500)=2us, hi=floor(2500)=2us -> [t+2us, t+2us]
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY t ASC RANGE BETWEEN 1500 NANOSECOND PRECEDING AND 1500 NANOSECOND FOLLOWING) s_in,
                               sum(v) OVER (ORDER BY t ASC RANGE BETWEEN 2500 NANOSECOND PRECEDING AND 1500 NANOSECOND PRECEDING) s_pb,
                               sum(v) OVER (ORDER BY t ASC RANGE BETWEEN 1500 NANOSECOND FOLLOWING AND 2500 NANOSECOND FOLLOWING) s_fb
                        FROM ts_us_t
                        ORDER BY id""", """
                        id\ts_in\ts_pb\ts_fb
                        1\t1.0\t1.0\t1.0
                        2\t6.0\tnull\t8.0
                        3\t14.0\tnull\t16.0
                        4\t28.0\t2.0\tnull
                        5\t24.0\t4.0\tnull
                        """);

                // TIMESTAMP_NS with NANOSECOND and MICROSECOND units, FOLLOWING, and EXCLUDE TIES
                assertBatchQuery("""
                        SELECT id,
                               sum(v) OVER (ORDER BY t ASC RANGE BETWEEN 500 NANOSECOND PRECEDING AND 500 NANOSECOND FOLLOWING) s_ns,
                               sum(v) OVER (ORDER BY t ASC RANGE BETWEEN 1 MICROSECOND PRECEDING AND 1 MICROSECOND FOLLOWING EXCLUDE TIES) s_us_ties
                        FROM ts_ns_t
                        ORDER BY id""", """
                        id\ts_ns\ts_us_ties
                        1\t7.0\t5.0
                        2\t7.0\t6.0
                        3\t7.0\t15.0
                        4\t8.0\t12.0
                        """);
            });
        });
    }

    private static void assertDoubleClose(String message, double expected, double actual) {
        if (Double.isNaN(expected)) {
            Assert.assertTrue(message + ": expected NaN, got " + actual, Double.isNaN(actual));
            return;
        }
        Assert.assertFalse(message + ": expected " + expected + ", got NaN", Double.isNaN(actual));
        final double tol = Math.max(FLOAT_TOLERANCE, Math.abs(expected) * FLOAT_TOLERANCE);
        Assert.assertEquals(message, expected, actual, tol);
    }

    private static OracleBound randomBound(Rnd rnd, boolean isLower, boolean isRange, String orderCol, BigDecimal unitScale) {
        return randomBound(rnd, isLower, isRange, orderCol, unitScale, null);
    }

    private static OracleBound randomBound(
            Rnd rnd,
            boolean isLower,
            boolean isRange,
            String orderCol,
            BigDecimal unitScale,
            @Nullable OracleBound lower
    ) {
        if (isLower) {
            final int kind = rnd.nextPositiveInt() % 4;
            return switch (kind) {
                case 0 -> OracleBound.unboundedPreceding();
                case 1 -> OracleBound.preceding(randomOffset(rnd, isRange, orderCol, unitScale));
                case 2 -> OracleBound.currentRow();
                default -> OracleBound.following(randomOffset(rnd, isRange, orderCol, unitScale));
            };
        }
        // SQL:2011 syntax forbids BETWEEN X FOLLOWING AND PRECEDING/CURRENT ROW and BETWEEN CURRENT ROW AND PRECEDING
        if (lower != null && lower.kind == BoundKind.FOLLOWING) {
            return rnd.nextBoolean()
                    ? OracleBound.following(randomOffset(rnd, isRange, orderCol, unitScale))
                    : OracleBound.unboundedFollowing();
        }
        if (lower != null && lower.kind == BoundKind.CURRENT_ROW) {
            final int kind = rnd.nextPositiveInt() % 3;
            return switch (kind) {
                case 0 -> OracleBound.currentRow();
                case 1 -> OracleBound.following(randomOffset(rnd, isRange, orderCol, unitScale));
                default -> OracleBound.unboundedFollowing();
            };
        }
        final int kind = rnd.nextPositiveInt() % 4;
        return switch (kind) {
            case 0 -> OracleBound.preceding(randomOffset(rnd, isRange, orderCol, unitScale));
            case 1 -> OracleBound.currentRow();
            case 2 -> OracleBound.following(randomOffset(rnd, isRange, orderCol, unitScale));
            default -> OracleBound.unboundedFollowing();
        };
    }

    private static BigDecimal randomOffset(Rnd rnd, boolean isRange, String orderCol, BigDecimal unitScale) {
        if (!isRange) {
            return BigDecimal.valueOf(rnd.nextPositiveInt() % 4);
        }
        return switch (orderCol) {
            case "kd", "kdec" -> BigDecimal.valueOf(rnd.nextPositiveInt() % 5, 1); // 0.0 .. 0.4
            case "kl" -> BigDecimal.valueOf((rnd.nextPositiveInt() % 4) * 10L);
            case "kts" -> BigDecimal.valueOf(rnd.nextPositiveInt() % 4).multiply(unitScale);
            default -> BigDecimal.valueOf(rnd.nextPositiveInt() % 4);
        };
    }

    private void assertBatchQuery(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
    }

    private void assertExplainContains(String sql, String expectedFragment) throws Exception {
        try (RecordCursorFactory factory = select("EXPLAIN " + sql)) {
            final String plan = printFactoryRows(factory, sqlExecutionContext);
            TestUtils.assertContains(plan, expectedFragment);
        }
    }

    private ObjList<OracleRow> createTier1Table() throws SqlException {
        execute("""
                CREATE TABLE t1 (
                    id INT,
                    p SYMBOL,
                    k INT,
                    v DOUBLE,
                    w DOUBLE,
                    lv LONG,
                    d DECIMAL(10, 2),
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY""");
        execute("""
                INSERT INTO t1 VALUES
                    (1, 'a', 10, 1.0, 10.0, 10L, 1.00m, '2024-01-01T00:00:01.000000Z'),
                    (2, 'a', 10, NULL, 20.0, NULL, NULL, '2024-01-01T00:00:02.000000Z'),
                    (3, 'a', 10, 3.0, 30.0, 30L, 3.00m, '2024-01-01T00:00:03.000000Z'),
                    (4, 'a', 20, 4.0, NULL, 40L, 4.00m, '2024-01-01T00:00:04.000000Z'),
                    (5, 'a', 20, NULL, NULL, NULL, NULL, '2024-01-01T00:00:05.000000Z'),
                    (6, 'a', 30, 6.0, 60.0, 60L, 6.00m, '2024-01-01T00:00:06.000000Z'),
                    (7, 'a', 40, 7.0, 50.0, 70L, 7.00m, '2024-01-01T00:00:07.000000Z'),
                    (8, 'b', 10, 8.0, 80.0, 80L, 8.00m, '2024-01-01T00:00:08.000000Z'),
                    (9, 'b', 10, NULL, 90.0, NULL, NULL, '2024-01-01T00:00:09.000000Z'),
                    (10, 'b', 20, 10.0, 70.0, 100L, 10.00m, '2024-01-01T00:00:10.000000Z'),
                    (11, 'b', 30, 11.0, 110.0, 110L, 11.00m, '2024-01-01T00:00:11.000000Z')""");
        final ObjList<OracleRow> rows = new ObjList<>(11);
        rows.add(new OracleRow(1, "a", BigDecimal.valueOf(10), null, 1.0, 10.0, new BigDecimal("1.00")));
        rows.add(new OracleRow(2, "a", BigDecimal.valueOf(10), null, Double.NaN, 20.0, null));
        rows.add(new OracleRow(3, "a", BigDecimal.valueOf(10), null, 3.0, 30.0, new BigDecimal("3.00")));
        rows.add(new OracleRow(4, "a", BigDecimal.valueOf(20), null, 4.0, Double.NaN, new BigDecimal("4.00")));
        rows.add(new OracleRow(5, "a", BigDecimal.valueOf(20), null, Double.NaN, Double.NaN, null));
        rows.add(new OracleRow(6, "a", BigDecimal.valueOf(30), null, 6.0, 60.0, new BigDecimal("6.00")));
        rows.add(new OracleRow(7, "a", BigDecimal.valueOf(40), null, 7.0, 50.0, new BigDecimal("7.00")));
        rows.add(new OracleRow(8, "b", BigDecimal.valueOf(10), null, 8.0, 80.0, new BigDecimal("8.00")));
        rows.add(new OracleRow(9, "b", BigDecimal.valueOf(10), null, Double.NaN, 90.0, null));
        rows.add(new OracleRow(10, "b", BigDecimal.valueOf(20), null, 10.0, 70.0, new BigDecimal("10.00")));
        rows.add(new OracleRow(11, "b", BigDecimal.valueOf(30), null, 11.0, 110.0, new BigDecimal("11.00")));
        return rows;
    }

    private void verifyAll15Families(ObjList<OracleRow> rows, boolean isPartitioned, boolean isDesc, OracleFrame frame) throws Exception {
        final String winClause = (isPartitioned ? "PARTITION BY p " : "")
                + "ORDER BY k " + (isDesc ? "DESC " : "ASC ")
                + frame.toSql("k", "", BigDecimal.ONE);
        final String sql = """
                SELECT id,
                       count(*) OVER w,
                       count(v) OVER w,
                       sum(v) OVER w,
                       avg(v) OVER w,
                       ksum(v) OVER w,
                       min(v) OVER w,
                       max(v) OVER w,
                       stddev_pop(v) OVER w,
                       stddev_samp(v) OVER w,
                       var_pop(v) OVER w,
                       var_samp(v) OVER w,
                       covar_pop(v, w) OVER w,
                       covar_samp(v, w) OVER w,
                       corr(v, w) OVER w,
                       sum(d) OVER w,
                       avg(d) OVER w,
                       first_value(v) OVER w,
                       first_value(v) IGNORE NULLS OVER w,
                       last_value(v) OVER w,
                       last_value(v) IGNORE NULLS OVER w,
                       nth_value(v, 2) OVER w,
                       nth_value(v, 2) IGNORE NULLS OVER w
                FROM t1
                WINDOW w AS (""" + winClause + ") ORDER BY id";

        final ObjList<OracleOutput> expected = Sql2011WindowOracle.evaluate(rows, isPartitioned, isDesc, frame);
        final Decimal128 d128 = new Decimal128();
        final Decimal256 d256 = new Decimal256();
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final RecordMetadata meta = factory.getMetadata();
            final int sumDecType = meta.getColumnType(15);
            final int avgDecType = meta.getColumnType(16);
            int idx = 0;
            while (cursor.hasNext()) {
                final Record rec = cursor.getRecord();
                final int id = rec.getInt(0);
                final OracleOutput exp = expected.getQuick(idx);
                Assert.assertEquals(sql + " id", rows.getQuick(idx).id, id);
                final String ctx = sql + " [row=" + idx + ", id=" + id + "]";
                Assert.assertEquals(ctx + " count(*)", exp.countStar, rec.getLong(1));
                Assert.assertEquals(ctx + " count(v)", exp.countVal, rec.getLong(2));
                assertDoubleClose(ctx + " sum", exp.sum, rec.getDouble(3));
                assertDoubleClose(ctx + " avg", exp.avg, rec.getDouble(4));
                assertDoubleClose(ctx + " ksum", exp.sum, rec.getDouble(5));
                assertDoubleClose(ctx + " min", exp.min, rec.getDouble(6));
                assertDoubleClose(ctx + " max", exp.max, rec.getDouble(7));
                assertDoubleClose(ctx + " stddev_pop", exp.stddevPop, rec.getDouble(8));
                assertDoubleClose(ctx + " stddev_samp", exp.stddevSamp, rec.getDouble(9));
                assertDoubleClose(ctx + " var_pop", exp.varPop, rec.getDouble(10));
                assertDoubleClose(ctx + " var_samp", exp.varSamp, rec.getDouble(11));
                assertDoubleClose(ctx + " covar_pop", exp.covarPop, rec.getDouble(12));
                assertDoubleClose(ctx + " covar_samp", exp.covarSamp, rec.getDouble(13));
                assertDoubleClose(ctx + " corr", exp.corr, rec.getDouble(14));
                final BigDecimal actualSumDec = readDecimal(rec, 15, sumDecType, d128, d256);
                final BigDecimal actualAvgDec = readDecimal(rec, 16, avgDecType, d128, d256);
                assertDecimalEquals(ctx + " sum(d)", exp.decSum, actualSumDec);
                assertDecimalEquals(ctx + " avg(d)", exp.decAvg(ColumnType.getDecimalScale(avgDecType)), actualAvgDec);
                assertDoubleClose(ctx + " first_value", exp.firstValue, rec.getDouble(17));
                assertDoubleClose(ctx + " first_value ignore nulls", exp.firstValueIgnoreNulls, rec.getDouble(18));
                assertDoubleClose(ctx + " last_value", exp.lastValue, rec.getDouble(19));
                assertDoubleClose(ctx + " last_value ignore nulls", exp.lastValueIgnoreNulls, rec.getDouble(20));
                assertDoubleClose(ctx + " nth_value(2)", exp.nth2Value, rec.getDouble(21));
                assertDoubleClose(ctx + " nth_value(2) ignore nulls", exp.nth2ValueIgnoreNulls, rec.getDouble(22));
                idx++;
            }
            Assert.assertEquals(sql + " rowCount", rows.size(), idx);
        }
    }

    private static void assertDecimalEquals(String message, @Nullable BigDecimal expected, @Nullable BigDecimal actual) {
        if (expected == null) {
            Assert.assertNull(message + ": expected null, got " + actual, actual);
            return;
        }
        Assert.assertNotNull(message + ": expected " + expected + ", got null", actual);
        Assert.assertEquals(message + ": expected " + expected + ", got " + actual, 0, expected.compareTo(actual));
    }

    private static @Nullable BigDecimal readDecimal(Record rec, int col, int type, Decimal128 d128, Decimal256 d256) {
        final int scale = ColumnType.getDecimalScale(type);
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8 -> {
                final byte v = rec.getDecimal8(col);
                yield v == Decimals.DECIMAL8_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL16 -> {
                final short v = rec.getDecimal16(col);
                yield v == Decimals.DECIMAL16_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL32 -> {
                final int v = rec.getDecimal32(col);
                yield v == Decimals.DECIMAL32_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL64 -> {
                final long v = rec.getDecimal64(col);
                yield v == Decimals.DECIMAL64_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL128 -> {
                rec.getDecimal128(col, d128);
                d128.setScale(scale);
                yield d128.isNull() ? null : d128.toBigDecimal();
            }
            case ColumnType.DECIMAL256 -> {
                rec.getDecimal256(col, d256);
                d256.setScale(scale);
                yield d256.isNull() ? null : d256.toBigDecimal();
            }
            default -> throw new AssertionError("unexpected decimal type: " + ColumnType.nameOf(type));
        };
    }

    private void withBatchEngine(BatchAction action) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            action.run();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    @FunctionalInterface
    private interface BatchAction {
        void run() throws Exception;
    }

    private enum BoundKind {
        UNBOUNDED_PRECEDING,
        PRECEDING,
        CURRENT_ROW,
        FOLLOWING,
        UNBOUNDED_FOLLOWING
    }

    private enum OracleExclusion {
        NO_OTHERS("EXCLUDE NO OTHERS"),
        CURRENT_ROW("EXCLUDE CURRENT ROW"),
        GROUP("EXCLUDE GROUP"),
        TIES("EXCLUDE TIES");

        final String sql;

        OracleExclusion(String sql) {
            this.sql = sql;
        }
    }

    private enum OracleMode {
        ROWS("ROWS"),
        GROUPS("GROUPS"),
        RANGE("RANGE");

        final String sql;

        OracleMode(String sql) {
            this.sql = sql;
        }
    }

    private record ErrorCase(String sql, String token, String message) {
    }

    private record OracleBound(BoundKind kind, BigDecimal magnitude) {
        static OracleBound currentRow() {
            return new OracleBound(BoundKind.CURRENT_ROW, BigDecimal.ZERO);
        }

        static OracleBound following(long n) {
            return new OracleBound(BoundKind.FOLLOWING, BigDecimal.valueOf(n));
        }

        static OracleBound following(BigDecimal v) {
            return new OracleBound(BoundKind.FOLLOWING, v);
        }

        static OracleBound preceding(long n) {
            return new OracleBound(BoundKind.PRECEDING, BigDecimal.valueOf(n));
        }

        static OracleBound preceding(BigDecimal v) {
            return new OracleBound(BoundKind.PRECEDING, v);
        }

        static OracleBound unboundedFollowing() {
            return new OracleBound(BoundKind.UNBOUNDED_FOLLOWING, BigDecimal.ZERO);
        }

        static OracleBound unboundedPreceding() {
            return new OracleBound(BoundKind.UNBOUNDED_PRECEDING, BigDecimal.ZERO);
        }

        String toSql(boolean isRange, String orderCol, String unitSuffix, BigDecimal unitScale) {
            return switch (kind) {
                case UNBOUNDED_PRECEDING -> "UNBOUNDED PRECEDING";
                case CURRENT_ROW -> "CURRENT ROW";
                case UNBOUNDED_FOLLOWING -> "UNBOUNDED FOLLOWING";
                case PRECEDING -> formatMagnitude(isRange, orderCol, unitSuffix, unitScale) + " PRECEDING";
                case FOLLOWING -> formatMagnitude(isRange, orderCol, unitSuffix, unitScale) + " FOLLOWING";
            };
        }

        private String formatMagnitude(boolean isRange, String orderCol, String unitSuffix, BigDecimal unitScale) {
            if (!isRange) {
                return magnitude.toBigInteger().toString();
            }
            if (!unitSuffix.isEmpty()) {
                return magnitude.divide(unitScale, 0, RoundingMode.UNNECESSARY).toBigInteger() + unitSuffix;
            }
            if ("kdec".equals(orderCol)) {
                return magnitude.toPlainString() + "m";
            }
            return magnitude.toPlainString();
        }
    }

    private record OracleFrame(OracleMode mode, OracleBound lo, OracleBound hi, OracleExclusion exclusion) {
        static OracleFrame groups(OracleBound lo, OracleBound hi, OracleExclusion ex) {
            return new OracleFrame(OracleMode.GROUPS, lo, hi, ex);
        }

        static OracleFrame range(OracleBound lo, OracleBound hi, OracleExclusion ex) {
            return new OracleFrame(OracleMode.RANGE, lo, hi, ex);
        }

        static OracleFrame rows(OracleBound lo, OracleBound hi, OracleExclusion ex) {
            return new OracleFrame(OracleMode.ROWS, lo, hi, ex);
        }

        String toSql(String orderCol, String unitSuffix, BigDecimal unitScale) {
            final boolean isRange = mode == OracleMode.RANGE;
            return mode.sql + " BETWEEN "
                    + lo.toSql(isRange, orderCol, unitSuffix, unitScale) + " AND "
                    + hi.toSql(isRange, orderCol, unitSuffix, unitScale) + " "
                    + exclusion.sql;
        }
    }

    private static final class OracleOutput {
        final double avg;
        final double corr;
        final long countStar;
        final long countVal;
        final double covarPop;
        final double covarSamp;
        final long decCount;
        final @Nullable BigDecimal decSum;
        final double firstValue;
        final double firstValueIgnoreNulls;
        final double lastValue;
        final double lastValueIgnoreNulls;
        final double max;
        final double min;
        final double nth2Value;
        final double nth2ValueIgnoreNulls;
        final double stddevPop;
        final double stddevSamp;
        final double sum;
        final double varPop;
        final double varSamp;

        OracleOutput(
                long countStar,
                long countVal,
                double sum,
                double avg,
                double min,
                double max,
                double stddevPop,
                double stddevSamp,
                double varPop,
                double varSamp,
                double covarPop,
                double covarSamp,
                double corr,
                @Nullable BigDecimal decSum,
                long decCount,
                double firstValue,
                double firstValueIgnoreNulls,
                double lastValue,
                double lastValueIgnoreNulls,
                double nth2Value,
                double nth2ValueIgnoreNulls
        ) {
            this.countStar = countStar;
            this.countVal = countVal;
            this.sum = sum;
            this.avg = avg;
            this.min = min;
            this.max = max;
            this.stddevPop = stddevPop;
            this.stddevSamp = stddevSamp;
            this.varPop = varPop;
            this.varSamp = varSamp;
            this.covarPop = covarPop;
            this.covarSamp = covarSamp;
            this.corr = corr;
            this.decSum = decSum;
            this.decCount = decCount;
            this.firstValue = firstValue;
            this.firstValueIgnoreNulls = firstValueIgnoreNulls;
            this.lastValue = lastValue;
            this.lastValueIgnoreNulls = lastValueIgnoreNulls;
            this.nth2Value = nth2Value;
            this.nth2ValueIgnoreNulls = nth2ValueIgnoreNulls;
        }

        @Nullable BigDecimal decAvg(int resultScale) {
            if (decSum == null || decCount == 0) {
                return null;
            }
            return decSum.divide(BigDecimal.valueOf(decCount), resultScale, RoundingMode.HALF_UP);
        }
    }

    private record OracleRow(
            int id,
            String partition,
            @Nullable BigDecimal orderKey,
            @Nullable BigDecimal secondaryOrderKey,
            double v,
            double w,
            @Nullable BigDecimal d
    ) {
    }

    /**
     * Independent brute-force SQL:2011 reference evaluator used as an oracle for Batch window frames.
     */
    private static final class Sql2011WindowOracle {
        private Sql2011WindowOracle() {
        }

        static ObjList<OracleOutput> evaluate(ObjList<OracleRow> rows, boolean isPartitioned, boolean isDesc, OracleFrame frame) {
            return evaluateInternal(rows, isPartitioned, isDesc, false, frame);
        }

        static ObjList<OracleOutput> evaluateBySecondaryKey(ObjList<OracleRow> rows, boolean isPartitioned, boolean isDesc, OracleFrame frame) {
            return evaluateInternal(rows, isPartitioned, isDesc, true, frame);
        }

        private static int compareKeys(@Nullable BigDecimal a, @Nullable BigDecimal b, boolean isDesc) {
            if (a == null && b == null) {
                return 0;
            }
            if (a == null) {
                return isDesc ? 1 : -1;
            }
            if (b == null) {
                return isDesc ? -1 : 1;
            }
            final int cmp = a.compareTo(b);
            return isDesc ? -cmp : cmp;
        }

        private static OracleOutput computeAggregates(ObjList<OracleRow> part, IntList included) {
            final int countStar = included.size();
            long countVal = 0;
            double sum = 0.0;
            double min = Double.NaN;
            double max = Double.NaN;
            BigDecimal decSum = null;
            long decCount = 0;
            double firstVal = Double.NaN;
            double firstNonNull = Double.NaN;
            double lastVal = Double.NaN;
            double lastNonNull = Double.NaN;
            double nth2Val = Double.NaN;
            double nth2NonNull = Double.NaN;
            int nonNullSeen = 0;

            for (int k = 0; k < countStar; k++) {
                final OracleRow row = part.getQuick(included.getQuick(k));
                if (k == 0) {
                    firstVal = row.v;
                }
                if (k == 1) {
                    nth2Val = row.v;
                }
                lastVal = row.v;

                if (!Double.isNaN(row.v)) {
                    if (countVal == 0) {
                        min = row.v;
                        max = row.v;
                        firstNonNull = row.v;
                    } else {
                        if (row.v < min) {
                            min = row.v;
                        }
                        if (row.v > max) {
                            max = row.v;
                        }
                    }
                    nonNullSeen++;
                    if (nonNullSeen == 2) {
                        nth2NonNull = row.v;
                    }
                    lastNonNull = row.v;
                    sum += row.v;
                    countVal++;
                }
                if (row.d != null) {
                    decSum = decSum == null ? row.d : decSum.add(row.d);
                    decCount++;
                }
            }

            final double finalSum = countVal == 0 ? Double.NaN : sum;
            final double avg = countVal == 0 ? Double.NaN : sum / countVal;
            double varPop = Double.NaN;
            double varSamp = Double.NaN;
            double stddevPop = Double.NaN;
            double stddevSamp = Double.NaN;
            if (countVal >= 1) {
                double ss = 0.0;
                for (int k = 0; k < countStar; k++) {
                    final double v = part.getQuick(included.getQuick(k)).v;
                    if (!Double.isNaN(v)) {
                        final double diff = v - avg;
                        ss += diff * diff;
                    }
                }
                varPop = ss / countVal;
                stddevPop = Math.sqrt(varPop);
                if (countVal >= 2) {
                    varSamp = ss / (countVal - 1);
                    stddevSamp = Math.sqrt(varSamp);
                }
            }

            long pairCount = 0;
            double sumX = 0.0;
            double sumY = 0.0;
            for (int k = 0; k < countStar; k++) {
                final OracleRow row = part.getQuick(included.getQuick(k));
                if (!Double.isNaN(row.v) && !Double.isNaN(row.w)) {
                    sumX += row.v;
                    sumY += row.w;
                    pairCount++;
                }
            }
            double covarPop = Double.NaN;
            double covarSamp = Double.NaN;
            double corr = Double.NaN;
            if (pairCount >= 1) {
                final double mx = sumX / pairCount;
                final double my = sumY / pairCount;
                double sxy = 0.0;
                double sxx = 0.0;
                double syy = 0.0;
                for (int k = 0; k < countStar; k++) {
                    final OracleRow row = part.getQuick(included.getQuick(k));
                    if (!Double.isNaN(row.v) && !Double.isNaN(row.w)) {
                        final double dx = row.v - mx;
                        final double dy = row.w - my;
                        sxy += dx * dy;
                        sxx += dx * dx;
                        syy += dy * dy;
                    }
                }
                covarPop = sxy / pairCount;
                if (pairCount >= 2) {
                    covarSamp = sxy / (pairCount - 1);
                    final double denom = Math.sqrt(sxx * syy);
                    if (denom > 0.0) {
                        corr = sxy / denom;
                    }
                }
            }

            return new OracleOutput(
                    countStar, countVal, finalSum, avg, min, max,
                    stddevPop, stddevSamp, varPop, varSamp,
                    covarPop, covarSamp, corr,
                    decSum, decCount,
                    firstVal, firstNonNull, lastVal, lastNonNull, nth2Val, nth2NonNull
            );
        }

        private static ObjList<OracleOutput> evaluateInternal(
                ObjList<OracleRow> rows,
                boolean isPartitioned,
                boolean isDesc,
                boolean isSecondaryKey,
                OracleFrame frame
        ) {
            final int total = rows.size();
            final ObjList<OracleOutput> results = new ObjList<>(total);
            results.setAll(total, null);

            final Map<String, ObjList<IndexedRow>> partitions = new HashMap<>();
            for (int i = 0; i < total; i++) {
                final OracleRow row = rows.getQuick(i);
                final String partKey = isPartitioned ? row.partition : "";
                partitions.computeIfAbsent(partKey, ignored -> new ObjList<>()).add(new IndexedRow(i, row));
            }

            final IntList included = new IntList();
            for (ObjList<IndexedRow> partIndexed : partitions.values()) {
                // Stable sort preserving input order on ties
                final java.util.ArrayList<IndexedRow> sorted = new java.util.ArrayList<>(partIndexed.size());
                for (int i = 0, n = partIndexed.size(); i < n; i++) {
                    sorted.add(partIndexed.getQuick(i));
                }
                sorted.sort(Comparator.comparing(
                        r -> isSecondaryKey ? r.row.secondaryOrderKey : r.row.orderKey,
                        (a, b) -> compareKeys(a, b, isDesc)
                ));

                final int n = sorted.size();
                final ObjList<OracleRow> part = new ObjList<>(n);
                for (int i = 0; i < n; i++) {
                    part.add(sorted.get(i).row);
                }

                // Compute peer groups
                final int[] groupOf = new int[n];
                final IntList peerStarts = new IntList();
                final IntList peerEnds = new IntList();
                int g = 0;
                for (int i = 0; i < n; ) {
                    final BigDecimal keyI = isSecondaryKey ? part.getQuick(i).secondaryOrderKey : part.getQuick(i).orderKey;
                    int j = i + 1;
                    while (j < n) {
                        final BigDecimal keyJ = isSecondaryKey ? part.getQuick(j).secondaryOrderKey : part.getQuick(j).orderKey;
                        if (compareKeys(keyI, keyJ, isDesc) != 0) {
                            break;
                        }
                        j++;
                    }
                    peerStarts.add(i);
                    peerEnds.add(j);
                    for (int k = i; k < j; k++) {
                        groupOf[k] = g;
                    }
                    g++;
                    i = j;
                }
                final int groupCount = peerStarts.size();

                int nonNullStart = 0;
                while (nonNullStart < n && (isSecondaryKey ? part.getQuick(nonNullStart).secondaryOrderKey : part.getQuick(nonNullStart).orderKey) == null) {
                    nonNullStart++;
                }
                int nonNullEnd = n;
                while (nonNullEnd > nonNullStart && (isSecondaryKey ? part.getQuick(nonNullEnd - 1).secondaryOrderKey : part.getQuick(nonNullEnd - 1).orderKey) == null) {
                    nonNullEnd--;
                }

                // QuestDB mirrors LAST_VALUE on sorted unexcluded whole-partition frames to FIRST_VALUE
                // over the reversed ORDER BY (keeping equal keys in input order, see NativeWindowSpec).
                final boolean isMirroredWhole = frame.lo.kind == BoundKind.UNBOUNDED_PRECEDING
                        && frame.hi.kind == BoundKind.UNBOUNDED_FOLLOWING
                        && frame.exclusion == OracleExclusion.NO_OTHERS
                        && !(isSecondaryKey && !isDesc);
                double mirroredLastVal = Double.NaN;
                double mirroredLastNonNull = Double.NaN;
                if (isMirroredWhole && n > 0) {
                    final java.util.ArrayList<IndexedRow> rev = new java.util.ArrayList<>(partIndexed.size());
                    for (int i = 0; i < n; i++) {
                        rev.add(partIndexed.getQuick(i));
                    }
                    rev.sort(Comparator.comparing(
                            r -> isSecondaryKey ? r.row.secondaryOrderKey : r.row.orderKey,
                            (a, b) -> compareKeys(a, b, !isDesc)
                    ));
                    mirroredLastVal = rev.get(0).row.v;
                    for (int i = 0; i < n; i++) {
                        if (!Double.isNaN(rev.get(i).row.v)) {
                            mirroredLastNonNull = rev.get(i).row.v;
                            break;
                        }
                    }
                }

                for (int i = 0; i < n; i++) {
                    final int curGroup = groupOf[i];
                    final int peerStart = peerStarts.getQuick(curGroup);
                    final int peerEnd = peerEnds.getQuick(curGroup);
                    final BigDecimal curKey = isSecondaryKey ? part.getQuick(i).secondaryOrderKey : part.getQuick(i).orderKey;

                    included.clear();
                    if (frame.mode == OracleMode.ROWS) {
                        final long start = switch (frame.lo.kind) {
                            case UNBOUNDED_PRECEDING -> 0;
                            case PRECEDING -> Math.max(0, i - frame.lo.magnitude.longValue());
                            case CURRENT_ROW -> i;
                            case FOLLOWING -> Math.min(n, i + frame.lo.magnitude.longValue());
                            case UNBOUNDED_FOLLOWING -> n;
                        };
                        final long end = switch (frame.hi.kind) {
                            case UNBOUNDED_PRECEDING -> 0;
                            case PRECEDING -> Math.max(0, i - frame.hi.magnitude.longValue() + 1);
                            case CURRENT_ROW -> i + 1;
                            case FOLLOWING -> Math.min(n, i + frame.hi.magnitude.longValue() + 1);
                            case UNBOUNDED_FOLLOWING -> n;
                        };
                        for (int j = (int) start; j < (int) end; j++) {
                            if (passesExclusion(j, i, peerStart, peerEnd, frame.exclusion)) {
                                included.add(j);
                            }
                        }
                    } else if (frame.mode == OracleMode.GROUPS) {
                        final int start = switch (frame.lo.kind) {
                            case UNBOUNDED_PRECEDING -> 0;
                            case PRECEDING -> {
                                final long target = curGroup - frame.lo.magnitude.longValue();
                                yield peerStarts.getQuick((int) Math.max(0, target));
                            }
                            case CURRENT_ROW -> peerStart;
                            case FOLLOWING -> {
                                final long target = curGroup + frame.lo.magnitude.longValue();
                                yield target >= groupCount ? n : peerStarts.getQuick((int) target);
                            }
                            case UNBOUNDED_FOLLOWING -> n;
                        };
                        final int end = switch (frame.hi.kind) {
                            case UNBOUNDED_PRECEDING -> 0;
                            case PRECEDING -> {
                                final long target = curGroup - frame.hi.magnitude.longValue();
                                yield target < 0 ? 0 : peerEnds.getQuick((int) target);
                            }
                            case CURRENT_ROW -> peerEnd;
                            case FOLLOWING -> {
                                final long target = curGroup + frame.hi.magnitude.longValue();
                                yield peerEnds.getQuick((int) Math.min(groupCount - 1, target));
                            }
                            case UNBOUNDED_FOLLOWING -> n;
                        };
                        for (int j = start; j < end; j++) {
                            if (passesExclusion(j, i, peerStart, peerEnd, frame.exclusion)) {
                                included.add(j);
                            }
                        }
                    } else {
                        // SQL:2011 peer-aware contiguous RANGE [start, end)
                        final int start = rangeStart(part, isSecondaryKey, nonNullStart, nonNullEnd, n, curKey, peerStart, isDesc, frame.lo);
                        final int end = rangeEnd(part, isSecondaryKey, nonNullStart, nonNullEnd, n, curKey, peerEnd, isDesc, frame.hi);
                        for (int j = start; j < end; j++) {
                            if (passesExclusion(j, i, peerStart, peerEnd, frame.exclusion)) {
                                included.add(j);
                            }
                        }
                    }
                    OracleOutput out = computeAggregates(part, included);
                    if (isMirroredWhole) {
                        out = new OracleOutput(
                                out.countStar, out.countVal, out.sum, out.avg, out.min, out.max,
                                out.stddevPop, out.stddevSamp, out.varPop, out.varSamp,
                                out.covarPop, out.covarSamp, out.corr,
                                out.decSum, out.decCount,
                                out.firstValue, out.firstValueIgnoreNulls,
                                mirroredLastVal, mirroredLastNonNull,
                                out.nth2Value, out.nth2ValueIgnoreNulls
                        );
                    }
                    results.setQuick(sorted.get(i).originalIndex, out);
                }
            }
            return results;
        }

        private static int rangeEnd(
                ObjList<OracleRow> part,
                boolean isSecondaryKey,
                int nonNullStart,
                int nonNullEnd,
                int n,
                @Nullable BigDecimal curKey,
                int peerEnd,
                boolean isDesc,
                OracleBound hi
        ) {
            if (curKey == null) {
                return hi.kind == BoundKind.UNBOUNDED_FOLLOWING ? n : peerEnd;
            }
            if (hi.kind == BoundKind.UNBOUNDED_FOLLOWING) {
                return n;
            }
            if (hi.kind == BoundKind.UNBOUNDED_PRECEDING) {
                return 0;
            }
            final BigDecimal target = switch (hi.kind) {
                case CURRENT_ROW -> curKey;
                case PRECEDING -> isDesc ? curKey.add(hi.magnitude) : curKey.subtract(hi.magnitude);
                case FOLLOWING -> isDesc ? curKey.subtract(hi.magnitude) : curKey.add(hi.magnitude);
                default -> throw new AssertionError();
            };
            int j = nonNullStart;
            while (j < nonNullEnd) {
                final BigDecimal keyJ = isSecondaryKey ? part.getQuick(j).secondaryOrderKey : part.getQuick(j).orderKey;
                assert keyJ != null;
                final int cmp = keyJ.compareTo(target);
                if (!isDesc ? cmp > 0 : cmp < 0) {
                    break;
                }
                j++;
            }
            return j;
        }

        private static int rangeStart(
                ObjList<OracleRow> part,
                boolean isSecondaryKey,
                int nonNullStart,
                int nonNullEnd,
                int n,
                @Nullable BigDecimal curKey,
                int peerStart,
                boolean isDesc,
                OracleBound lo
        ) {
            if (curKey == null) {
                return lo.kind == BoundKind.UNBOUNDED_PRECEDING ? 0 : peerStart;
            }
            if (lo.kind == BoundKind.UNBOUNDED_PRECEDING) {
                return 0;
            }
            if (lo.kind == BoundKind.UNBOUNDED_FOLLOWING) {
                return n;
            }
            final BigDecimal target = switch (lo.kind) {
                case CURRENT_ROW -> curKey;
                case PRECEDING -> isDesc ? curKey.add(lo.magnitude) : curKey.subtract(lo.magnitude);
                case FOLLOWING -> isDesc ? curKey.subtract(lo.magnitude) : curKey.add(lo.magnitude);
                default -> throw new AssertionError();
            };
            int j = nonNullStart;
            while (j < nonNullEnd) {
                final BigDecimal keyJ = isSecondaryKey ? part.getQuick(j).secondaryOrderKey : part.getQuick(j).orderKey;
                assert keyJ != null;
                final int cmp = keyJ.compareTo(target);
                if (!isDesc ? cmp >= 0 : cmp <= 0) {
                    break;
                }
                j++;
            }
            return j;
        }

        private static boolean passesExclusion(int j, int cur, int peerStart, int peerEnd, OracleExclusion exclusion) {
            return switch (exclusion) {
                case NO_OTHERS -> true;
                case CURRENT_ROW -> j != cur;
                case GROUP -> j < peerStart || j >= peerEnd;
                case TIES -> j == cur || j < peerStart || j >= peerEnd;
            };
        }

        private record IndexedRow(int originalIndex, OracleRow row) {
        }
    }
}
