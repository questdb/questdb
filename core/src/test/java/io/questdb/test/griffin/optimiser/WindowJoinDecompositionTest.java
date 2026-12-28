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

package io.questdb.test.griffin.optimiser;

import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive correctness, plan-shape, and safety tests for {@code WindowJoinDecomposition}.
 * Every test runs under {@link ParanoiaState#PLAN_PARANOIA_MODE} and cross-checks
 * rewritten BATCH and LEGACY results against un-rewritten BATCH ({@code Adder::Pairs})
 * and un-rewritten LEGACY oracles.
 */
public class WindowJoinDecompositionTest extends AbstractCairoTest {
    private QueryEngine prevEngine;
    private boolean prevParanoia;

    @Before
    @Override
    public void setUp() {
        super.setUp();
        prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        prevEngine = sqlExecutionContext.getQueryEngine();
    }

    @After
    @Override
    public void tearDown() throws Exception {
        ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        sqlExecutionContext.setQueryEngine(prevEngine);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
        super.tearDown();
    }

    @Test
    public void testConfigToggleDisable() throws Exception {
        assertMemoryLeak(() -> {
            createFinanceTables();
            final String sql = """
                    SELECT t.ts, avg(p.mid - t.price) AS diff
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            // Enabled (default): rewritten on BATCH, untouched on LEGACY.
            assertDecomposedPlans(sql, true, "values: [avg(mid)]", "Projection");

            // Disabled: stays un-rewritten on both BATCH and LEGACY.
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
            try {
                final String batchPlan = explain(sql, QueryEngine.BATCH);
                TestUtils.assertContains(batchPlan, "values: [avg(mid - price) AS diff]");
                final String legacyPlan = explain(sql, QueryEngine.LEGACY);
                TestUtils.assertContains(legacyPlan, "vectorized: false");
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
            }
            assertOracle4Way(sql);
        });
    }

    @Test
    public void testHostileFallibilitySafety() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE hm (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        flag BOOLEAN,
                        zero_dec DECIMAL(10, 2),
                        bad_str STRING,
                        s VARCHAR,
                        neg_len INT
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO hm VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', true,  2.00m, '12.50', 'abcdef', 3),
                    ('2025-01-01T00:01:00.000000Z', 'A', false, 2.00m, '12.50', 'abcdef', 3),
                    ('2025-01-01T00:10:00.000000Z', 'B', true,  0.00m, 'not_a_num', 'abcdef', -5)
                    """);
            execute("""
                    CREATE TABLE hs (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        v DOUBLE,
                        bad_str STRING,
                        huge_dec DECIMAL(76, 0),
                        big_str STRING
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO hs VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 10.0, '10.25', '10'::DECIMAL(76, 0), 'hello'),
                    ('2025-01-01T00:00:02.000000Z', 'A', 20.0, '20.50', '20'::DECIMAL(76, 0), 'world'),
                    ('2025-01-01T00:01:01.000000Z', 'A', 30.0, 'bad_dec', '5000000000000000000000000000000000000000000000000000000000000000000000000000'::DECIMAL(76, 0), 'alpha'),
                    ('2025-01-01T00:01:02.000000Z', 'A', 40.0, 'bad_dec', '5000000000000000000000000000000000000000000000000000000000000000000000000000'::DECIMAL(76, 0), 'beta'),
                    ('2025-01-01T00:01:03.000000Z', 'A', 50.0, 'bad_dec', '5000000000000000000000000000000000000000000000000000000000000000000000000000'::DECIMAL(76, 0), 'gamma')
                    """);
            // Row B at 00:10 has an EMPTY window (no slave rows for B), so fallible master expressions MUST NOT
            // be hoisted and MUST NOT throw!
            final String[] fallibleMasterQueries = {
                    """
                    SELECT t.ts, sum(p.v + (10.00m / t.zero_dec)::DOUBLE) AS s
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, avg(p.v + t.bad_str::DECIMAL(10, 2)::DOUBLE) AS a
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, sum(p.v) FILTER (WHERE t.bad_str::DECIMAL(10, 2) > 0m) AS s
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, sum(p.v) FILTER (WHERE length(substring(t.s, 1, t.neg_len)) > 0) AS s
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """
            };
            for (String sql : fallibleMasterQueries) {
                assertNotDecomposed(sql, true);
                assertOracle4Way(sql);
            }

            // Row A at 00:01 has t.flag = false and slave rows with bad_str = 'bad_dec' & huge_dec that would overflow
            // DECIMAL256 sum! Hoisting t.flag would evaluate fallible slave expressions or overflowing aggregates on
            // short-circuited FALSE rows, so these MUST NOT decompose and MUST NOT throw!
            final String[] fallibleSlaveQueries = {
                    """
                    SELECT t.ts, sum(CASE WHEN t.flag THEN p.bad_str::DECIMAL(10, 2) END) AS s
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, first(p.bad_str::DECIMAL(10, 2)) FILTER (WHERE t.flag) AS f
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, sum(p.huge_dec) FILTER (WHERE t.flag) AS s
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, string_agg(p.big_str, ',') FILTER (WHERE t.flag) AS sa
                    FROM hm t
                    WINDOW JOIN hs p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """
            };
            for (String sql : fallibleSlaveQueries) {
                assertNotDecomposed(sql, true);
                assertOracle4Way(sql);
            }

            // Intra-projection fallible alias chain on master over ScanPlan: bad2 references bad1 defined in the
            // same ProjectPlan. On empty-window row B (zero_dec = 0.00m), hoisting bad2 must NOT occur!
            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
            try {
                final String[] intraProjFallibleQueries = {
                        """
                        SELECT t.ts, avg(p.v + t.bad2) AS a
                        FROM (
                            SELECT ts, sym, 10.00m / zero_dec AS bad1, (bad1 + 1.00m)::DOUBLE AS bad2
                            FROM hm
                        ) t
                        WINDOW JOIN hs p ON t.sym = p.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                        EXCLUDE PREVAILING
                        """,
                        """
                        SELECT t.ts, avg(p.v + t.bad2) AS a
                        FROM (
                            SELECT ts, sym, (10.00m / zero_dec)::DOUBLE AS bad1, bad1 + 1.0 AS bad2
                            FROM hm
                        ) t
                        WINDOW JOIN hs p ON t.sym = p.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                        EXCLUDE PREVAILING
                        """
                };
                for (String sql : intraProjFallibleQueries) {
                    assertNotDecomposed(sql, false);
                    assertOracle4Way(sql);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "false");
            }
        });
    }

    @Test
    public void testRule1FilterAllTypesAndAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_all (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        flag BOOLEAN,
                        thr INT,
                        side SYMBOL
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_all VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', true,  10,   'B'),
                    ('2025-01-01T00:00:10.000000Z', 'A', false, 10,   'S'),
                    ('2025-01-01T00:00:20.000000Z', 'A', true,  NULL, 'B'),
                    ('2025-01-01T00:00:30.000000Z', 'A', true,  -5,   'B'),
                    ('2025-01-01T00:05:00.000000Z', 'B', true,  10,   'B')
                    """);
            execute("""
                    CREATE TABLE s_all (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        c_byte BYTE,
                        c_short SHORT,
                        c_bool BOOLEAN,
                        c_char CHAR,
                        c_int INT,
                        c_long LONG,
                        c_float FLOAT,
                        c_double DOUBLE,
                        c_dec DECIMAL(10, 2),
                        c_str STRING,
                        c_var VARCHAR,
                        c_sym SYMBOL,
                        c_ts TIMESTAMP,
                        c_date DATE,
                        c_uuid UUID,
                        c_ipv4 IPv4,
                        c_l256 LONG256,
                        c_geo GEOHASH(4c)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_all VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 1::BYTE, 10::SHORT, true,  'a', 10,   100L,  1.5::FLOAT, 2.5,  10.25m, 's1', 'v1', 'X', '2025-01-01T01:00:00.000000Z', '2025-01-01'::DATE, '11111111-1111-1111-1111-111111111111', '1.2.3.4', 0x01, #u09t),
                    ('2025-01-01T00:00:02.000000Z', 'A', 2::BYTE, 20::SHORT, false, 'b', NULL, NULL,  NULL,       NULL, NULL,   NULL, NULL, NULL, NULL,                         NULL,               NULL,                                   NULL,      NULL, NULL),
                    ('2025-01-01T00:00:03.000000Z', 'A', 3::BYTE, 30::SHORT, true,  'c', 30,   300L,  3.5::FLOAT, 7.5,  20.75m, 's3', 'v3', 'Y', '2025-01-01T02:00:00.000000Z', '2025-01-02'::DATE, '22222222-2222-2222-2222-222222222222', '5.6.7.8', 0x02, #u09w),
                    ('2025-01-01T00:00:11.000000Z', 'A', 4::BYTE, 40::SHORT, false, 'd', 40,   400L,  4.5::FLOAT, 8.5,  30.00m, 's4', 'v4', 'Z', '2025-01-01T03:00:00.000000Z', '2025-01-03'::DATE, '33333333-3333-3333-3333-333333333333', '9.10.11.12', 0x03, #u09x),
                    ('2025-01-01T00:00:21.000000Z', 'A', 5::BYTE, 50::SHORT, true,  'e', 50,   500L,  5.5::FLOAT, 9.5,  40.00m, 's5', 'v5', 'X', '2025-01-01T04:00:00.000000Z', '2025-01-04'::DATE, '44444444-4444-4444-4444-444444444444', '13.14.15.16', 0x04, #u09y)
                    """);

            // Rule 1 across ALL types (including non-nullable BYTE, SHORT, BOOLEAN, CHAR and DECIMAL, SYMBOL, VARCHAR, UUID, IPv4, LONG256, GEOHASH):
            final String allTypesFilter = """
                    SELECT
                        t.ts,
                        count() FILTER (WHERE t.flag) AS c_star,
                        count(p.c_byte) FILTER (WHERE t.flag) AS c_b,
                        sum(p.c_byte) FILTER (WHERE t.flag) AS s_b,
                        sum(p.c_short) FILTER (WHERE t.flag) AS s_sh,
                        bool_and(p.c_bool) FILTER (WHERE t.flag) AS ba,
                        bool_or(p.c_bool) FILTER (WHERE t.flag) AS bo,
                        first(p.c_char) FILTER (WHERE t.flag) AS fc,
                        min(p.c_char) FILTER (WHERE t.flag) AS min_c,
                        count_distinct(p.c_int) FILTER (WHERE t.flag) AS cd_i,
                        sum(p.c_int) FILTER (WHERE t.flag) AS s_i,
                        avg(p.c_long) FILTER (WHERE t.flag) AS a_l,
                        sum(p.c_float) FILTER (WHERE t.flag) AS s_f,
                        ksum(p.c_double) FILTER (WHERE t.flag) AS ks_d,
                        nsum(p.c_double) FILTER (WHERE t.flag) AS ns_d,
                        stddev_samp(p.c_double) FILTER (WHERE t.flag) AS sd_d,
                        var_pop(p.c_double) FILTER (WHERE t.flag) AS vp_d,
                        bit_and(p.c_int) FILTER (WHERE t.flag) AS bi_and,
                        bit_or(p.c_int) FILTER (WHERE t.flag) AS bi_or,
                        bit_xor(p.c_int) FILTER (WHERE t.flag) AS bi_xor,
                        mode(p.c_int) FILTER (WHERE t.flag) AS mo_i,
                        avg(p.c_dec) FILTER (WHERE t.flag) AS a_dec,
                        first(p.c_str) FILTER (WHERE t.flag) AS f_str,
                        string_agg(p.c_var, ',') FILTER (WHERE t.flag) AS sa_var,
                        last_not_null(p.c_var) FILTER (WHERE t.flag) AS l_var,
                        first_not_null(p.c_sym) FILTER (WHERE t.flag) AS f_sym,
                        min(p.c_ts) FILTER (WHERE t.flag) AS min_ts,
                        max(p.c_date) FILTER (WHERE t.flag) AS max_dt,
                        first_not_null(p.c_uuid) FILTER (WHERE t.flag) AS f_u,
                        max(p.c_ipv4) FILTER (WHERE t.flag) AS max_ip,
                        sum(p.c_l256) FILTER (WHERE t.flag) AS s_256,
                        first_not_null(p.c_geo) FILTER (WHERE t.flag) AS f_geo
                    FROM m_all t
                    WINDOW JOIN s_all p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(allTypesFilter, false, "Projection", "Window Join");
            assertOracle4Way(allTypesFilter);

            // Nullable master predicate (thr > 0 evaluates to TRUE, FALSE, NULL):
            final String nullablePredFilter = """
                    SELECT
                        t.ts,
                        count() FILTER (WHERE t.thr > 0) AS c_star,
                        count(p.c_int) FILTER (WHERE t.thr > 0) AS c_i,
                        sum(p.c_double) FILTER (WHERE t.thr > 0) AS s_d,
                        avg(p.c_double) FILTER (WHERE t.thr > 0) AS a_d
                    FROM m_all t
                    WINDOW JOIN s_all p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(nullablePredFilter, true, "Projection", "Window Join");
            assertOracle4Way(nullablePredFilter);

            // Compound FILTER splitting master + slave conjuncts in BOTH orders, plus arithmetic inside:
            final String[] compoundQueries = {
                    """
                    SELECT t.ts, sum(p.c_int) FILTER (WHERE t.flag AND p.c_int > 15) AS s
                    FROM m_all t
                    WINDOW JOIN s_all p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, count() FILTER (WHERE p.c_int > 15 AND t.flag AND t.side = 'B') AS c
                    FROM m_all t
                    WINDOW JOIN s_all p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """,
                    """
                    SELECT t.ts, sum(p.c_int - t.thr) FILTER (WHERE t.flag AND p.c_int > 5) AS s
                    FROM m_all t
                    WINDOW JOIN s_all p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """
            };
            for (String sql : compoundQueries) {
                assertDecomposedPlans(sql, false, "Projection", "Window Join");
                assertOracle4Way(sql);
            }

            // Mixed FILTER conjunct (reads both master and slave inside one comparison) -> MUST NOT decompose!
            final String mixedFilter = """
                    SELECT t.ts, sum(p.c_int) FILTER (WHERE p.c_int > t.thr) AS s
                    FROM m_all t
                    WINDOW JOIN s_all p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(mixedFilter, true);
            assertOracle4Way(mixedFilter);
        });
    }

    @Test
    public void testRule2CaseAndSwitch() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_case (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        flag BOOLEAN,
                        code INT,
                        side SYMBOL,
                        fallback DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_case VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', true,  1,    'B', 100.0),
                    ('2025-01-01T00:00:10.000000Z', 'A', false, 2,    'S', 200.0),
                    ('2025-01-01T00:00:20.000000Z', 'A', true,  NULL, 'X', 300.0),
                    ('2025-01-01T00:00:30.000000Z', 'A', true,  3,    'M', 400.0),
                    ('2025-01-01T00:00:40.000000Z', 'A', true,  4,    'Q', 500.0),
                    ('2025-01-01T00:05:00.000000Z', 'B', true,  1,    'B', 600.0)
                    """);
            execute("""
                    CREATE TABLE s_case (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        b1 BYTE,
                        b2 BYTE,
                        sh1 SHORT,
                        sh2 SHORT,
                        bo1 BOOLEAN,
                        bo2 BOOLEAN,
                        ch1 CHAR,
                        ch2 CHAR,
                        v1 DOUBLE,
                        v2 DOUBLE,
                        dec1 DECIMAL(10, 2),
                        dec2 DECIMAL(10, 2),
                        sym_s SYMBOL
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_case VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 1::BYTE, 10::BYTE, 100::SHORT, 200::SHORT, true,  false, 'a', 'z', 2.0,  20.0, 1.25m, 10.25m, 'P1'),
                    ('2025-01-01T00:00:02.000000Z', 'A', 2::BYTE, 11::BYTE, 101::SHORT, 201::SHORT, false, true,  'b', 'y', NULL, 22.0, NULL,  12.50m, NULL),
                    ('2025-01-01T00:00:03.000000Z', 'A', 3::BYTE, 12::BYTE, 102::SHORT, 202::SHORT, true,  true,  'c', 'x', 6.0,  24.0, 3.75m, 14.75m, 'P2'),
                    ('2025-01-01T00:00:11.000000Z', 'A', 4::BYTE, 13::BYTE, 103::SHORT, 203::SHORT, false, false, 'd', 'w', 8.0,  26.0, 4.00m, 16.00m, 'P3'),
                    ('2025-01-01T00:00:21.000000Z', 'A', 5::BYTE, 14::BYTE, 104::SHORT, 204::SHORT, true,  false, 'e', 'v', 10.0, 28.0, 5.00m, 18.00m, 'P4'),
                    ('2025-01-01T00:00:31.000000Z', 'A', 6::BYTE, 15::BYTE, 105::SHORT, 205::SHORT, false, true,  'f', 'u', 12.0, 30.0, 6.00m, 20.00m, 'P5'),
                    ('2025-01-01T00:00:41.000000Z', 'A', 7::BYTE, 16::BYTE, 106::SHORT, 206::SHORT, true,  true,  'g', 't', 14.0, 32.0, 7.00m, 22.00m, 'P6')
                    """);

            // 2-arg CASE (ELSE NULL) on nullable types: COUNT -> 0L, SUM/AVG/MIN/MAX/FIRST/STDDEV/DECIMAL -> NULL.
            final String twoArgNullable = """
                    SELECT
                        t.ts,
                        count(CASE WHEN t.code = 1 THEN p.v1 END) AS cnt,
                        count_distinct(CASE WHEN t.code = 1 THEN p.sym_s END) AS cd,
                        sum(CASE WHEN t.code = 1 THEN p.v1 END) AS s,
                        avg(CASE WHEN t.code = 1 THEN p.v1 END) AS a,
                        min(CASE WHEN t.code = 1 THEN p.v1 END) AS mn,
                        max(CASE WHEN t.code = 1 THEN p.v1 END) AS mx,
                        first(CASE WHEN t.code = 1 THEN p.sym_s END) AS fs,
                        stddev_samp(CASE WHEN t.code = 1 THEN p.v1 END) AS sd,
                        avg(CASE WHEN t.code = 1 THEN p.dec1 END) AS a_dec
                    FROM m_case t
                    WINDOW JOIN s_case p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(twoArgNullable, false, "Projection", "Window Join");
            assertOracle4Way(twoArgNullable);

            // CRITICAL NON-NULLABLE GUARD: BYTE, SHORT, BOOLEAN, CHAR under 2-arg CASE (ELSE NULL) or explicit ELSE NULL
            // MUST NOT be rewritten because QuestDB CASE produces 0/false/0 instead of SQL NULL!
            final String[] forbiddenNoNullCases = {
                    "SELECT t.ts, count(CASE WHEN t.flag THEN p.b1 END) AS c FROM m_case t WINDOW JOIN s_case p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, sum(CASE WHEN t.flag THEN p.b1 END) AS s FROM m_case t WINDOW JOIN s_case p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, count(CASE WHEN t.flag THEN p.sh1 ELSE NULL END) AS c FROM m_case t WINDOW JOIN s_case p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, bool_or(CASE WHEN t.flag THEN p.bo1 END) AS b FROM m_case t WINDOW JOIN s_case p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, first(CASE WHEN t.flag THEN p.ch1 END) AS ch FROM m_case t WINDOW JOIN s_case p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING"
            };
            for (String sql : forbiddenNoNullCases) {
                assertNotDecomposed(sql, true);
                assertOracle4Way(sql);
            }

            // Non-NULL ELSE on BYTE, SHORT, BOOLEAN, CHAR DOES decompose cleanly!
            final String nonNullElseFixedTypes = """
                    SELECT
                        t.ts,
                        sum(CASE WHEN t.flag THEN p.b1 ELSE p.b2 END) AS sb,
                        sum(CASE WHEN t.flag THEN p.sh1 ELSE p.sh2 END) AS ssh,
                        bool_and(CASE WHEN t.flag THEN p.bo1 ELSE p.bo2 END) AS b_and,
                        first(CASE WHEN t.flag THEN p.ch1 ELSE p.ch2 END) AS fch
                    FROM m_case t
                    WINDOW JOIN s_case p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(nonNullElseFixedTypes, false, "Projection", "Window Join");
            assertOracle4Way(nonNullElseFixedTypes);

            // Multi-branch CASE (up to 4 WHEN branches) + constant/pure-master branches + nested arithmetic:
            final String multiBranch4 = """
                    SELECT
                        t.ts,
                        sum(CASE WHEN t.code = 1 THEN p.v1 + 1.0 WHEN t.code = 2 THEN p.v2 - t.fallback WHEN t.code = 3 THEN 0.0 WHEN t.code = 4 THEN t.fallback ELSE p.v1 END) AS s,
                        avg(CASE WHEN t.code = 1 THEN p.v1 WHEN t.code = 2 THEN p.v2 WHEN t.code = 3 THEN 0.0 ELSE t.fallback END) AS a,
                        min(CASE WHEN t.code = 1 THEN p.v1 WHEN t.code = 2 THEN p.v2 ELSE t.fallback END) AS mn,
                        count(CASE WHEN t.code = 1 THEN p.v1 ELSE t.fallback END) AS c,
                        first(CASE WHEN t.code = 1 THEN p.v1 ELSE t.fallback END) AS f
                    FROM m_case t
                    WINDOW JOIN s_case p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(multiBranch4, true, "Projection", "Window Join");
            assertOracle4Way(multiBranch4);

            // 5 WHEN branches exceeds MAX_CASE_BRANCHES (4) -> NOT decomposed, still exact.
            final String multiBranch5 = """
                    SELECT
                        t.ts,
                        sum(CASE
                            WHEN t.code = 1 THEN p.v1
                            WHEN t.code = 2 THEN p.v2
                            WHEN t.code = 3 THEN p.v1 + 1.0
                            WHEN t.code = 4 THEN p.v2 + 1.0
                            WHEN t.code = 5 THEN 0.0
                            ELSE p.v1
                        END) AS s
                    FROM m_case t
                    WINDOW JOIN s_case p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(multiBranch5, true);
            assertOracle4Way(multiBranch5);

            // SWITCH (CASE t.side WHEN ...): with ELSE, without ELSE, and DECIMAL inside CASE:
            final String switchWithElse = """
                    SELECT
                        t.ts,
                        avg(CASE t.side WHEN 'B' THEN p.v1 - t.fallback WHEN 'S' THEN t.fallback - p.v2 ELSE 0.0 END) AS a,
                        sum(CASE t.side WHEN 'B' THEN p.v1 WHEN 'S' THEN p.v2 END) AS s_opt,
                        sum(CASE WHEN t.flag THEN p.dec1 ELSE p.dec2 END) AS s_dec
                    FROM m_case t
                    WINDOW JOIN s_case p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(switchWithElse, false, "Projection", "Window Join");
            assertOracle4Way(switchWithElse);

            // SWITCH without ELSE on non-nullable BYTE -> MUST NOT decompose!
            final String switchNoNullByte = """
                    SELECT t.ts, count(CASE t.side WHEN 'B' THEN p.b1 END) AS c
                    FROM m_case t
                    WINDOW JOIN s_case p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(switchNoNullByte, true);
            assertOracle4Way(switchNoNullByte);
        });
    }

    @Test
    public void testRule3AdditiveSumAndAvg() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_add (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        bi BYTE,
                        si SHORT,
                        ii INT,
                        li LONG,
                        fi FLOAT,
                        di DOUBLE,
                        d2 DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_add VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', 2::BYTE, 10::SHORT, 1_000_000_000, 100L,  1.5::FLOAT, 2.5,   0.5),
                    ('2025-01-01T00:00:10.000000Z', 'A', 0::BYTE, 0::SHORT,  NULL,          NULL,  NULL,       NULL,  1.0),
                    ('2025-01-01T00:00:20.000000Z', 'A', -3::BYTE,-5::SHORT, -20,           -50L,  -0.5::FLOAT,-1.25, 0.25),
                    ('2025-01-01T00:05:00.000000Z', 'B', 1::BYTE, 1::SHORT,  5,             5L,    1.0::FLOAT, 1.0,   1.0)
                    """);
            execute("""
                    CREATE TABLE s_add (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        bi BYTE,
                        si SHORT,
                        ii INT,
                        li LONG,
                        fi FLOAT,
                        di DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_add VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 1::BYTE, 2::SHORT, 10,   1000L, 0.5::FLOAT, 1.25),
                    ('2025-01-01T00:00:02.000000Z', 'A', 2::BYTE, 3::SHORT, NULL, NULL,  NULL,       NULL),
                    ('2025-01-01T00:00:03.000000Z', 'A', 3::BYTE, 4::SHORT, 20,   2000L, 1.5::FLOAT, 3.75),
                    ('2025-01-01T00:00:04.000000Z', 'A', 4::BYTE, 5::SHORT, 30,   3000L, 2.5::FLOAT, 5.0),
                    ('2025-01-01T00:00:05.000000Z', 'A', 5::BYTE, 6::SHORT, 40,   4000L, 3.5::FLOAT, 6.0),
                    ('2025-01-01T00:00:05.500000Z', 'A', 6::BYTE, 7::SHORT, 50,   5000L, 4.5::FLOAT, 8.0),
                    ('2025-01-01T00:00:11.000000Z', 'A', 1::BYTE, 1::SHORT, 5,    50L,   1.0::FLOAT, 2.0),
                    ('2025-01-01T00:00:21.000000Z', 'A', 2::BYTE, 2::SHORT, NULL, NULL,  NULL,       NULL)
                    """);
            // Notice row 0 has ii = 1_000_000_000 and 5 non-null slave ii rows -> 5 * 1_000_000_000 = 5_000_000_000L
            // (verifies LONG widening prevents 32-bit INT overflow in l * count!).
            // Row 1 has NULL master operands; Row 2 has all-NULL nullable slave columns (except non-nullable BYTE/SHORT);
            // Row 3 ('B') has an empty window.
            final String additiveSql = """
                    SELECT
                        t.ts,
                        sum(p.ii + t.ii) AS s_ii_add,
                        sum(t.ii + p.ii) AS s_ii_comm,
                        sum(p.ii - t.ii) AS s_ii_sub,
                        sum(t.ii - p.ii) AS s_ii_rsub,
                        sum(-p.li) AS s_li_neg,
                        sum(p.li + t.li) AS s_li_add,
                        sum(p.fi + t.fi) AS s_fi_add,
                        sum(p.di + t.di) AS s_di_add,
                        sum((p.di - t.di) + t.d2) AS s_nested,
                        sum(-(p.di - t.di)) AS s_neg_sub,
                        sum(p.bi + t.bi) AS s_bi_add,
                        sum(p.si - t.si) AS s_si_sub,
                        sum(p.ii + t.di) AS s_mixed_id,
                        avg(p.ii + t.ii) AS a_ii_add,
                        avg(t.li - p.li) AS a_li_rsub,
                        avg(p.fi - t.fi) AS a_fi_sub,
                        avg(p.di + t.di) AS a_di_add,
                        avg((p.di - t.di) + t.d2) AS a_nested,
                        avg(-p.di) AS a_neg,
                        avg(p.bi + t.si) AS a_mixed_bs
                    FROM m_add t
                    WINDOW JOIN s_add p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 6 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(additiveSql, true, "Projection", "Window Join");
            assertOracle4Way(additiveSql);

            // Independently verify SUM(FLOAT) keeps FLOAT type (not widened to DOUBLE) and 32-bit widening did not wrap:
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(
                    "SELECT sum(p.fi + t.fi) AS sf, sum(p.ii + t.ii) AS si FROM m_add t " +
                            "WINDOW JOIN s_add p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 6 SECONDS FOLLOWING EXCLUDE PREVAILING"
            )) {
                Assert.assertEquals(ColumnType.FLOAT, factory.getMetadata().getColumnType(0));
                Assert.assertEquals(ColumnType.LONG, factory.getMetadata().getColumnType(1));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    // 5 non-null slave rows: sum(10+20+30+40+50) = 150 + 5 * 1_000_000_000 = 5_000_000_150L
                    Assert.assertEquals(5_000_000_150L, cursor.getRecord().getLong(1));
                }
            }
        });
    }

    @Test
    public void testRule4MultiplicativeAndFloatDivision() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_mul (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        iv INT,
                        lv LONG,
                        fv FLOAT,
                        dv DOUBLE,
                        dec_m DECIMAL(10, 2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_mul VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', 2,    3L,   2.0::FLOAT,  4.0,   2.00m),
                    ('2025-01-01T00:00:10.000000Z', 'A', -2,   -3L,  -2.0::FLOAT, -4.0,  -2.00m),
                    ('2025-01-01T00:00:20.000000Z', 'A', 0,    0L,   0.0::FLOAT,  0.0,   0.00m),
                    ('2025-01-01T00:00:30.000000Z', 'A', NULL, NULL, NULL,        NULL,  NULL),
                    ('2025-01-01T00:05:00.000000Z', 'B', 2,    3L,   2.0::FLOAT,  4.0,   2.00m)
                    """);
            execute("""
                    CREATE TABLE s_mul (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        iv INT,
                        lv LONG,
                        fv FLOAT,
                        dv DOUBLE,
                        dec_s DECIMAL(10, 2)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_mul VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 1,    5L,   1.0::FLOAT, 2.0,  1.25m),
                    ('2025-01-01T00:00:02.000000Z', 'A', 1,    NULL, NULL,       NULL, NULL),
                    ('2025-01-01T00:00:03.000000Z', 'A', 3,    7L,   3.0::FLOAT, 6.0,  3.75m),
                    ('2025-01-01T00:00:11.000000Z', 'A', 1,    5L,   1.0::FLOAT, 2.0,  1.25m),
                    ('2025-01-01T00:00:12.000000Z', 'A', 3,    7L,   3.0::FLOAT, 6.0,  3.75m),
                    ('2025-01-01T00:00:21.000000Z', 'A', 4,    8L,   2.0::FLOAT, 8.0,  4.00m),
                    ('2025-01-01T00:00:31.000000Z', 'A', 4,    8L,   2.0::FLOAT, 8.0,  4.00m)
                    """);

            // Valid Rule 4 rewrites: * for INT/LONG/FLOAT/DOUBLE, / for FLOAT/DOUBLE, plus COUNT:
            final String validMulDiv = """
                    SELECT
                        t.ts,
                        sum(p.iv * t.iv) AS s_im,
                        sum(t.lv * p.lv) AS s_lm,
                        sum(p.fv * t.fv) AS s_fm,
                        sum(p.dv * t.dv) AS s_dm,
                        sum(p.fv / t.fv) AS s_fd,
                        sum(p.dv / t.dv) AS s_dd,
                        avg(p.iv * t.iv) AS a_im,
                        avg(t.lv * p.lv) AS a_lm,
                        avg(p.fv / t.fv) AS a_fd,
                        avg(p.dv / t.dv) AS a_dd,
                        count(p.dv * t.dv) AS c_dm,
                        count(p.dv / t.dv) AS c_dd,
                        count(p.iv * t.iv) AS c_im
                    FROM m_mul t
                    WINDOW JOIN s_mul p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(validMulDiv, true, "Projection", "Window Join");
            assertOracle4Way(validMulDiv);

            // FORBIDDEN Rule 4 cases: INT/LONG division (truncation breaks linearity!), l / r (non-linear), DECIMAL arithmetic:
            final String[] forbiddenQueries = {
                    // Integer division: (1/2) + (1/2) + (3/2) = 0 + 0 + 1 = 1 != (1+1+3)/2 = 2!
                    "SELECT t.ts, sum(p.iv / t.iv) AS s FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, avg(p.lv / t.lv) AS a FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    // Master in numerator: l / r
                    "SELECT t.ts, sum(t.dv / p.dv) AS s FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, avg(t.dv / p.dv) AS a FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    // DECIMAL arithmetic (excluded; DECIMAL FILTER/CASE are tested in Rules 1 & 2)
                    "SELECT t.ts, sum(p.dec_s + t.dec_m) AS s FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, avg(p.dec_s - t.dec_m) AS a FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, sum(p.dec_s * t.dec_m) AS s FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, min(p.dec_s + t.dec_m) AS m FROM m_mul t WINDOW JOIN s_mul p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING"
            };
            for (String sql : forbiddenQueries) {
                assertNotDecomposed(sql, true);
                assertOracle4Way(sql);
            }
        });
    }

    @Test
    public void testRule5MinMaxSignToleranceAndInfinity() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_ext (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        iv INT,
                        lv LONG,
                        fv FLOAT,
                        dv DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Insert exact IEEE-754 special values directly via TableWriter: +Inf, -Inf, NaN, -0.0, +0.0, +/-1e-12!
            try (TableWriter writer = getWriter("m_ext")) {
                appendExtMaster(writer, "2025-01-01T00:00:00.000000Z", "A", 2, 2L, 2.0f, 2.0);
                appendExtMaster(writer, "2025-01-01T00:00:10.000000Z", "A", -2, -2L, -2.0f, -2.0);
                appendExtMaster(writer, "2025-01-01T00:00:20.000000Z", "A", 0, 0L, 0.0f, 0.0);
                appendExtMaster(writer, "2025-01-01T00:00:30.000000Z", "A", 0, 0L, -0.0f, -0.0);
                appendExtMaster(writer, "2025-01-01T00:00:40.000000Z", "A", Integer.MIN_VALUE, Long.MIN_VALUE, Float.NaN, Double.NaN);
                // DOUBLE_TOLERANCE = 1e-10 boundary: +/-1e-12 MUST preserve exact sign via sign(l)!
                appendExtMaster(writer, "2025-01-01T00:00:50.000000Z", "A", 1, 1L, 1.0e-12f, 1.0e-12);
                appendExtMaster(writer, "2025-01-01T00:01:00.000000Z", "A", -1, -1L, -1.0e-12f, -1.0e-12);
                // +/-Infinity: MIN/MAX of +, -, * MUST yield NULL (NaN); MIN/MAX of / yields 0.0!
                appendExtMaster(writer, "2025-01-01T00:01:10.000000Z", "A", 1, 1L, Float.POSITIVE_INFINITY, Double.POSITIVE_INFINITY);
                appendExtMaster(writer, "2025-01-01T00:01:20.000000Z", "A", -1, -1L, Float.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY);
                // Empty window with +Infinity and with normal value:
                appendExtMaster(writer, "2025-01-01T00:05:00.000000Z", "B", 2, 2L, Float.POSITIVE_INFINITY, Double.POSITIVE_INFINITY);
                writer.commit();
            }

            execute("""
                    CREATE TABLE s_ext (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        iv INT,
                        lv LONG,
                        fv FLOAT,
                        dv DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Populate matching windows [t, t+5s] for each A row at 0s, 10s, ..., 80s with negative, positive, and NULL values.
            try (TableWriter writer = getWriter("s_ext")) {
                for (int sec = 0; sec <= 80; sec += 10) {
                    final long baseTs = MicrosFormatUtils.parseTimestamp("2025-01-01T00:00:00.000000Z") + sec * 1_000_000L;
                    appendExtSlave(writer, baseTs + 1_000_000L, "A", -5, -50L, -4.0f, -4.0);
                    appendExtSlave(writer, baseTs + 2_000_000L, "A", Integer.MIN_VALUE, Long.MIN_VALUE, Float.NaN, Double.NaN);
                    appendExtSlave(writer, baseTs + 3_000_000L, "A", 10, 100L, 8.0f, 8.0);
                }
                writer.commit();
            }

            final String minMaxAll = """
                    SELECT
                        t.ts,
                        min(p.iv + t.iv) AS mn_ia,
                        max(p.iv - t.iv) AS mx_is,
                        min(t.lv - p.lv) AS mn_lr,
                        max(-p.lv) AS mx_ln,
                        min(p.iv * t.iv) AS mn_im,
                        max(p.lv * t.lv) AS mx_lm,
                        min(p.dv + t.dv) AS mn_da,
                        max(p.dv + t.dv) AS mx_da,
                        min(t.dv - p.dv) AS mn_dr,
                        max(t.dv - p.dv) AS mx_dr,
                        min(-p.dv) AS mn_dn,
                        min(p.dv * t.dv) AS mn_dm,
                        max(p.dv * t.dv) AS mx_dm,
                        min(p.dv / t.dv) AS mn_dd,
                        max(p.dv / t.dv) AS mx_dd,
                        min(p.fv * t.fv) AS mn_fm,
                        max(p.fv / t.fv) AS mx_fd,
                        count(p.dv + t.dv) AS c_da,
                        count(p.dv * t.dv) AS c_dm,
                        count(p.dv / t.dv) AS c_dd
                    FROM m_ext t
                    WINDOW JOIN s_ext p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(minMaxAll, true, "Projection", "Window Join");
            assertOracle4Way(minMaxAll);

            // Constant-sign optimization: MIN((p.dv - t.dv) * 2.0) emits ONLY min(dv);
            // MIN((p.dv - t.dv) * -2.0) emits ONLY max(dv)!
            final String constPos = """
                    SELECT t.ts, min((p.dv - t.dv) * 2.0) AS mn
                    FROM m_ext t WINDOW JOIN s_ext p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String constPosPlan = explain(constPos, QueryEngine.BATCH);
            TestUtils.assertContains(constPosPlan, "values: [min(dv)]");
            assertOracle4Way(constPos);

            final String constNeg = """
                    SELECT t.ts, min((p.dv - t.dv) * -2.0) AS mn
                    FROM m_ext t WINDOW JOIN s_ext p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String constNegPlan = explain(constNeg, QueryEngine.BATCH);
            TestUtils.assertContains(constNegPlan, "values: [max(dv)]");
            assertOracle4Way(constNeg);

            // INT / LONG MIN/MAX division MUST NOT decompose:
            final String intMinDiv = """
                    SELECT t.ts, min(p.iv / t.iv) AS mn
                    FROM m_ext t WINDOW JOIN s_ext p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(intMinDiv, true);
            assertOracle4Way(intMinDiv);
        });
    }

    @Test
    public void testShowcaseFinanceQueriesAndDeduplication() throws Exception {
        assertMemoryLeak(() -> {
            createFinanceTables();

            // 1. Multi-layer markout in bps: AVG((p.mid - t.price) / t.price * 10000.0)
            // 2. Side-aware PnL: SUM(t.qty * (p.bid - t.price))
            // 3. Side-conditioned spread: AVG(CASE WHEN t.side = 'B' THEN p.ask - t.price ELSE t.price - p.bid END)
            for (String prevailing : new String[]{"EXCLUDE PREVAILING", "INCLUDE PREVAILING"}) {
                final String showcaseSql = String.format("""
                        SELECT
                            t.ts,
                            t.sym,
                            avg((p.mid - t.price) / t.price * 10000.0) AS markout_bps,
                            sum(t.qty * (p.bid - t.price)) AS pnl,
                            avg(CASE WHEN t.side = 'B' THEN p.ask - t.price ELSE t.price - p.bid END) AS side_spread
                        FROM trades t
                        WINDOW JOIN prices p ON t.sym = p.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                        %s
                        """, prevailing);
                assertDecomposedPlans(showcaseSql, true, "Projection", "Window Join", "avg(mid)", "sum(bid)", "count(bid)", "avg(ask)", "avg(bid)");
                if ("EXCLUDE PREVAILING".equals(prevailing)) {
                    assertOracle4Way(showcaseSql);
                } else {
                    // INCLUDE PREVAILING has 3 quotes per window: IEEE-754 reassociation of / 3 can differ by ~1e-14.
                    assertOracle4WayTolerance(showcaseSql, 1e-11);
                }
            }

            // Verify hand-computed exact expected values for EXCLUDE PREVAILING:
            // Trade 0 (A, 00:00:00, B, price=100.0, qty=10): quotes in [00:00:00, 00:00:05] -> (mid=102, bid=101, ask=103) and (mid=104, bid=103, ask=105)
            //   markout_bps = ((103 - 100) / 100) * 10000 = 300.0
            //   pnl = 10 * ((101 + 103) - 100 * 2) = 40.0
            //   side_spread = avg(103, 105) - 100 = 4.0
            // Trade 1 (A, 00:00:10, S, price=200.0, qty=5): quotes in [00:00:10, 00:00:15] -> (mid=196, bid=195, ask=197) and (mid=NULL, bid=NULL, ask=NULL)
            //   markout_bps = ((196 - 200) / 200) * 10000 = -200.0
            //   pnl = 5 * (195 - 200 * 1) = -25.0
            //   side_spread = 200 - 195 = 5.0
            // Trade 2 (B, 00:00:20, B, price=50.0, qty=8): empty window -> all NULL
            final String exactExpected = """
                    ts\tsym\tmarkout_bps\tpnl\tside_spread
                    2025-01-01T00:00:00.000000Z\tA\t300.0\t40.0\t4.0
                    2025-01-01T00:00:10.000000Z\tA\t-200.0\t-25.0\t5.0
                    2025-01-01T00:00:20.000000Z\tB\tnull\tnull\tnull
                    """;
            final String showcaseExclude = """
                    SELECT
                        t.ts,
                        t.sym,
                        avg((p.mid - t.price) / t.price * 10000.0) AS markout_bps,
                        sum(t.qty * (p.bid - t.price)) AS pnl,
                        avg(CASE WHEN t.side = 'B' THEN p.ask - t.price ELSE t.price - p.bid END) AS side_spread
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                sqlExecutionContext.setQueryEngine(qe);
                assertQuery(showcaseExclude).noLeakCheck().noRandomAccess().sizeMayVary().timestamp("ts").returns(exactExpected);
            }

            // Deduplication check: sharing untouched pure-slave sum(p.mid) + count(p.mid) across multiple mixed aggregates!
            final String dedupSql = """
                    SELECT
                        t.ts,
                        sum(p.mid) AS raw_sum,
                        sum(p.mid - t.price) AS diff_sum,
                        sum(p.mid + t.price) AS add_sum,
                        avg(p.mid - t.price) AS diff_avg,
                        avg(p.mid + t.price) AS add_avg
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            final String batchDedupPlan = explain(dedupSql, QueryEngine.BATCH);
            TestUtils.assertContains(batchDedupPlan, "values: [sum(mid) AS raw_sum, count(mid), avg(mid)]");
            assertOracle4Way(dedupSql);
        });
    }

    @Test
    public void testSqlContextsAndExecutionModes() throws Exception {
        assertMemoryLeak(() -> {
            createFinanceTables();

            // CTE, subquery, outer WHERE, GROUP BY, ORDER BY, LIMIT, negative LIMIT, UNION ALL, outer JOIN:
            final String[] contextQueries = {
                    """
                    WITH w AS (
                        SELECT t.ts, t.sym, t.side, avg(p.mid - t.price) AS diff, sum(t.qty * (p.bid - t.price)) AS pnl
                        FROM trades t
                        WINDOW JOIN prices p ON t.sym = p.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                        EXCLUDE PREVAILING
                    )
                    SELECT sym, side, sum(pnl) AS total_pnl, avg(diff) AS avg_diff
                    FROM w
                    WHERE diff IS NOT NULL
                    GROUP BY sym, side
                    ORDER BY sym, side
                    """,
                    """
                    SELECT * FROM (
                        SELECT t.ts, avg(p.mid - t.price) AS diff
                        FROM trades t
                        WINDOW JOIN prices p ON t.sym = p.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                        INCLUDE PREVAILING
                    ) ORDER BY ts DESC LIMIT 2
                    """,
                    """
                    SELECT t.ts, avg(p.mid - t.price) AS diff
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    LIMIT -2
                    """,
                    """
                    SELECT t.ts, avg(p.mid - t.price) AS diff
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    UNION ALL
                    SELECT t.ts, avg(p.mid - t.price) AS diff
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    INCLUDE PREVAILING
                    """
            };
            for (String sql : contextQueries) {
                assertOracle4WayTolerance(sql, 1e-11);
            }

            // Bind variables inside hoisted master expressions:
            bindVariableService.clear();
            bindVariableService.setDouble(0, 10000.0);
            bindVariableService.setStr(1, "B");
            final String bindSql = """
                    SELECT
                        t.ts,
                        avg((p.mid - t.price) / t.price * $1) AS markout,
                        sum(p.bid - t.price) FILTER (WHERE t.side = $2) AS buy_diff
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(bindSql, false, "Projection", "Window Join");
            assertOracle4Way(bindSql);

            // Cursor reuse across INSERT and TRUNCATE (compile once, execute -> insert -> re-execute -> truncate -> re-execute):
            final String reuseSql = """
                    SELECT t.ts, avg(p.mid - t.price) AS diff, sum(t.qty * (p.bid - t.price)) AS pnl
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                sqlExecutionContext.setQueryEngine(qe);
                try (RecordCursorFactory factory = select(reuseSql)) {
                    final String pass1 = printCursor(factory);
                    execute("INSERT INTO prices VALUES ('2025-01-01T00:00:21.000000Z', 'B', 52.0, 51.0, 53.0)");
                    final String pass2 = printCursor(factory);
                    Assert.assertNotEquals("Expected new quote row to update B's window", pass1, pass2);
                    TestUtils.assertContains(pass2, "2025-01-01T00:00:20.000000Z\t2.0\t8.0");
                    execute("TRUNCATE TABLE prices");
                    final String pass3 = printCursor(factory);
                    TestUtils.assertContains(pass3, "2025-01-01T00:00:00.000000Z\tnull\tnull");
                }
                // Restore tables for the next engine pass.
                execute("DROP TABLE trades");
                execute("DROP TABLE prices");
                createFinanceTables();
            }

            // WAL + O3 + Parquet partition:
            execute("CREATE TABLE wt (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wp (ts TIMESTAMP, sym SYMBOL, mid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO wt VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', 50.0),
                    ('2025-01-02T00:00:00.000000Z', 'A', 200.0)
                    """);
            execute("INSERT INTO wt VALUES ('2025-01-01T00:00:10.000000Z', 'A', 100.0)");
            execute("""
                    INSERT INTO wp VALUES
                    ('2025-01-01T00:00:02.000000Z', 'A', 54.0),
                    ('2025-01-02T00:00:02.000000Z', 'A', 206.0)
                    """);
            execute("INSERT INTO wp VALUES ('2025-01-01T00:00:12.000000Z', 'A', 104.0)");
            drainWalQueue();
            execute("ALTER TABLE wp CONVERT PARTITION TO PARQUET WHERE ts >= '2025-01-01T00:00:00.000000Z' AND ts < '2025-01-02T00:00:00.000000Z'");
            drainWalQueue();

            final String walParquetSql = """
                    SELECT t.ts, avg(p.mid - t.price) AS diff, sum(p.mid - t.price) AS total_diff
                    FROM wt t
                    WINDOW JOIN wp p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(walParquetSql, true, "Projection", "Window Join");
            assertOracle4Way(walParquetSql);

            // Column added after data exists (column top NULLs):
            execute("CREATE TABLE mt_addcol (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO mt_addcol VALUES ('2025-01-01T00:00:00.000000Z', 'A', 100.0)");
            execute("ALTER TABLE mt_addcol ADD COLUMN qty DOUBLE");
            execute("INSERT INTO mt_addcol VALUES ('2025-01-01T00:00:10.000000Z', 'A', 200.0, 2.0)");
            final String addColSql = """
                    SELECT t.ts, sum(coalesce(t.qty, 1.0) * (p.mid - t.price)) AS scaled
                    FROM mt_addcol t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(addColSql, true, "Projection", "Window Join");
            assertOracle4Way(addColSql);

            // Multi-worker parallel BATCH execution on > 64 rows per window (exercises segment-tree Blocks in Ranges!):
            try (WorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST)) {
                TestUtils.execute(pool, (eng, compiler, ctx) -> {
                    eng.execute("""
                            CREATE TABLE big_t AS (
                                SELECT
                                    timestamp_sequence('2025-01-01T00:00:00.000000Z', 1_000_000L) AS ts,
                                    ('S' || (x % 4))::SYMBOL AS sym,
                                    CASE WHEN x % 2 = 0 THEN 'B' ELSE 'S' END::SYMBOL AS side,
                                    100.0 + (x % 16) AS price,
                                    (1 + (x % 8))::DOUBLE AS qty
                                FROM long_sequence(500)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """, ctx);
                    eng.execute("""
                            CREATE TABLE big_p AS (
                                SELECT
                                    timestamp_sequence('2025-01-01T00:00:00.000000Z', 50_000L) AS ts,
                                    ('S' || (x % 4))::SYMBOL AS sym,
                                    100.5 + (x % 32) AS mid,
                                    100.0 + (x % 32) AS bid,
                                    101.0 + (x % 32) AS ask
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """, ctx);
                    final String bigSql = """
                            SELECT
                                t.ts,
                                t.sym,
                                avg((p.mid - t.price) / t.price * 10000.0) AS bps,
                                sum(t.qty * (p.bid - t.price)) AS pnl,
                                min(p.ask - t.price) AS min_spread,
                                max(p.ask - t.price) AS max_spread,
                                avg(CASE WHEN t.side = 'B' THEN p.ask - t.price ELSE t.price - p.bid END) AS side_sp
                            FROM big_t t
                            WINDOW JOIN big_p p ON t.sym = p.sym
                            RANGE BETWEEN 0 SECONDS PRECEDING AND 30 SECONDS FOLLOWING
                            EXCLUDE PREVAILING
                            """;
                    ctx.setQueryEngine(QueryEngine.LEGACY);
                    final String legacyExpected = TestUtils.printSqlToString(eng, ctx, bigSql, new StringSink()).toString();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final String batchActual = TestUtils.printSqlToString(eng, ctx, bigSql, new StringSink()).toString();
                    assertRowsMatchWithFloatTolerance("BATCH vs LEGACY", bigSql, legacyExpected, batchActual, 1e-12);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testStepGatingPrevailingAndMultiStep() throws Exception {
        assertMemoryLeak(() -> {
            createFinanceTables();
            execute("""
                    CREATE TABLE prices2 (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        venue SYMBOL,
                        px DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO prices2 VALUES
                    ('2024-12-31T23:59:55.000000Z', 'A', 'V1', 99.0),
                    ('2024-12-31T23:59:55.000000Z', 'A', 'V1', 99.5),
                    ('2025-01-01T00:00:01.000000Z', 'A', 'V1', 101.0),
                    ('2025-01-01T00:00:03.000000Z', 'A', 'V2', 105.0),
                    ('2025-01-01T00:00:11.000000Z', 'A', 'V1', 199.0)
                    """);
            execute("""
                    CREATE TABLE trades_ext (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        venue SYMBOL,
                        price DOUBLE,
                        lo LONG,
                        hi LONG,
                        flag BOOLEAN
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO trades_ext VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', 'V1', 100.0, 0L, 5_000_000L, true),
                    ('2025-01-01T00:00:10.000000Z', 'A', 'V1', 200.0, 0L, 5_000_000L, false),
                    ('2025-01-01T00:00:20.000000Z', 'B', 'V1', 50.0,  0L, 5_000_000L, true)
                    """);

            // 1. All-or-nothing step gating: one un-decomposable mixed aggregate (stddev_samp(p.mid - t.price))
            // must skip decomposing the entire step!
            final String mixedStep = """
                    SELECT t.ts, avg(p.mid - t.price) AS a, stddev_samp(p.mid - t.price) AS sd
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(mixedStep, true);
            assertOracle4Way(mixedStep);

            // 2. Residual ON filter skips decomposition:
            final String residualFilter = """
                    SELECT t.ts, avg(p.mid - t.price) AS a
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym AND p.mid > t.price
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(residualFilter, true);
            assertOracle4Way(residualFilter);

            // 3. INCLUDE PREVAILING with prevailing ties and SYMBOL column:
            final String prevailingTies = """
                    SELECT
                        t.ts,
                        avg(p.px - t.price) AS a_diff,
                        first(p.venue) FILTER (WHERE t.flag) AS f_venue
                    FROM trades_ext t
                    WINDOW JOIN prices2 p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    INCLUDE PREVAILING
                    """;
            assertDecomposedPlans(prevailingTies, false, "Projection", "Window Join");
            assertOracle4WayTolerance(prevailingTies, 1e-11);

            // 4. Unkeyed, multi-key, and dynamic bounds (batch supports multi-key & dynamic bounds natively):
            final String unkeyed = """
                    SELECT t.ts, avg(p.mid - t.price) AS a
                    FROM trades t
                    WINDOW JOIN prices p
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(unkeyed, true, "Projection", "Window Join");
            assertOracle4Way(unkeyed);

            final String multiKey = """
                    SELECT t.ts, avg(p.px - t.price) AS a
                    FROM trades_ext t
                    WINDOW JOIN prices2 p ON t.sym = p.sym AND t.venue = p.venue
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(multiKey, false, "Projection", "Window Join", "values: [avg(px)]");
            assertOracle4Way(multiKey);

            final String dynamicBounds = """
                    SELECT t.ts, avg(p.px - t.price) AS a
                    FROM trades_ext t
                    WINDOW JOIN prices2 p ON t.sym = p.sym
                    RANGE BETWEEN t.lo PRECEDING AND t.hi FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(dynamicBounds, false, "Projection", "Window Join", "values: [avg(px)]");
            assertOracle4Way(dynamicBounds);

            // 5. Cross-resolution TIMESTAMP (micro) master vs TIMESTAMP_NS slave:
            execute("CREATE TABLE prices_ns (ts TIMESTAMP_NS, sym SYMBOL, mid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO prices_ns VALUES
                    ('2025-01-01T00:00:01.000000000Z', 'A', 102.0),
                    ('2025-01-01T00:00:03.000000000Z', 'A', 104.0),
                    ('2025-01-01T00:00:11.000000000Z', 'A', 196.0)
                    """);
            final String crossRes = """
                    SELECT t.ts, avg(p.mid - t.price) AS diff
                    FROM trades t
                    WINDOW JOIN prices_ns p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(crossRes, true, "Projection", "Window Join", "values: [avg(mid)]");
            assertOracle4Way(crossRes);

            // 6. Multi-step WindowJoinPlan:
            // 6a. Two independent steps -> BOTH decompose!
            final String multiStepIndependent = """
                    SELECT
                        t.ts,
                        avg(p1.mid - t.price) AS diff1,
                        avg(p2.px - t.price) AS diff2
                    FROM trades t
                    WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    WINDOW JOIN prices2 p2 ON t.sym = p2.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String indepPlan = explain(multiStepIndependent, QueryEngine.BATCH);
            TestUtils.assertContains(indepPlan, "values: [avg(mid)]");
            TestUtils.assertContains(indepPlan, "values: [avg(px) AS avg1]");
            assertOracle4Way(multiStepIndependent);

            // 6b. Step 1 references step 0's untouched pure-slave agg, while step 0 ALSO has a mixed agg ->
            // step 0's untouched agg keeps its column ID so BOTH step 0 and step 1 decompose cleanly!
            final String multiStepUntouchedRef = """
                    SELECT
                        s0.ts,
                        s0.diff1,
                        avg(p2.px - s0.raw_mid) AS diff2
                    FROM (
                        SELECT t.ts, t.sym, avg(p1.mid) AS raw_mid, avg(p1.mid - t.price) AS diff1
                        FROM trades t
                        WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    ) s0
                    WINDOW JOIN prices2 p2 ON s0.sym = p2.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            assertOracle4Way(multiStepUntouchedRef);

            // 6c. Step 1 references step 0's mixed agg: must remain 100% exact under PARANOIA_MODE!
            final String multiStepDepOnMixed = """
                    SELECT
                        s0.ts,
                        s0.diff1,
                        avg(p2.px - s0.diff1) AS diff2
                    FROM (
                        SELECT t.ts, t.sym, avg(p1.mid - t.price) AS diff1
                        FROM trades t
                        WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    ) s0
                    WINDOW JOIN prices2 p2 ON s0.sym = p2.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            assertOracle4Way(multiStepDepOnMixed);
        });
    }

    @Test
    public void testVolatileObservedAndSubqueryGuards() throws Exception {
        assertMemoryLeak(() -> {
            createFinanceTables();
            execute("CREATE TABLE small_sym (s SYMBOL)");
            execute("INSERT INTO small_sym VALUES ('A')");

            // Volatile functions (rnd_double(), systimestamp()) combined with a master column MUST NOT be hoisted:
            final String rndQuery = """
                    SELECT t.ts, sum(p.mid + (t.price + rnd_double())) AS s
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(rndQuery, true);

            final String sysTsQuery = """
                    SELECT t.ts, sum(p.mid + (t.price + systimestamp()::DOUBLE)) AS s
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(sysTsQuery, true);

            // Subquery (CursorExpression via IN (SELECT ...)) in master predicate MUST NOT be hoisted:
            final String subqueryFilterSql = """
                    SELECT t.ts, sum(p.mid) FILTER (WHERE t.sym IN (SELECT s FROM small_sym)) AS s
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(subqueryFilterSql, true);
            assertOracle4Way(subqueryFilterSql);

            final String subqueryCaseSql = """
                    SELECT t.ts, avg(CASE WHEN t.sym IN (SELECT s FROM small_sym) THEN p.mid END) AS a
                    FROM trades t
                    WINDOW JOIN prices p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(subqueryCaseSql, true);
            assertOracle4Way(subqueryCaseSql);

            // Custom observed HostFunctionFactory (canReadAhead() == false) MUST NOT be hoisted:
            final AtomicInteger obsCalls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> obsDesc = new ObjList<>();
            obsDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.DOUBLE;
                }

                @Override
                public String getSignature() {
                    return "obs_dbl(D)";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    final Function arg = args.getQuick(0);
                    return new DoubleFunction() {
                        @Override
                        public double getDouble(Record rec) {
                            obsCalls.incrementAndGet();
                            return arg.getDouble(rec);
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_dbl", obsDesc);
            try {
                // Only B row (empty window): obs_dbl(t.price) MUST NOT be called at all!
                final String obsMasterSql = """
                        SELECT t.ts, sum(p.mid + obs_dbl(t.price)) AS s
                        FROM (SELECT * FROM trades WHERE sym = 'B') t
                        WINDOW JOIN prices p ON t.sym = p.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                        EXCLUDE PREVAILING
                        """;
                assertNotDecomposed(obsMasterSql, false);
                obsCalls.set(0);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                printSql(obsMasterSql, new StringSink());
                Assert.assertEquals("Observed master function must not run on empty window", 0, obsCalls.get());

                // False master predicate: obs_dbl(p.mid) under FILTER MUST NOT be called at all!
                final String obsSlaveSql = """
                        SELECT t.ts, sum(obs_dbl(p.mid)) FILTER (WHERE t.side = 'NONE') AS s
                        FROM trades t
                        WINDOW JOIN prices p ON t.sym = p.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                        EXCLUDE PREVAILING
                        """;
                assertNotDecomposed(obsSlaveSql, true);
                obsCalls.set(0);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                printSql(obsSlaveSql, new StringSink());
                Assert.assertEquals("Observed slave function must not run under false FILTER", 0, obsCalls.get());
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_dbl");
            }
        });
    }

    @Test
    public void testCharNullInCountAndCountDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_ch (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        flag BOOLEAN,
                        ch CHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try (TableWriter writer = getWriter("m_ch")) {
                appendCharMaster(writer, "2025-01-01T00:00:00.000000Z", "A", true, 'x');
                appendCharMaster(writer, "2025-01-01T00:00:10.000000Z", "A", true, (char) 0);
                appendCharMaster(writer, "2025-01-01T00:00:20.000000Z", "A", false, 'y');
                appendCharMaster(writer, "2025-01-01T00:05:00.000000Z", "B", true, 'z');
                writer.commit();
            }
            execute("""
                    CREATE TABLE s_ch (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        ch1 CHAR,
                        ch2 CHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try (TableWriter writer = getWriter("s_ch")) {
                appendCharSlave(writer, "2025-01-01T00:00:01.000000Z", "A", 'a', (char) 0);
                appendCharSlave(writer, "2025-01-01T00:00:02.000000Z", "A", (char) 0, 'b');
                appendCharSlave(writer, "2025-01-01T00:00:03.000000Z", "A", 'c', (char) 0);
                appendCharSlave(writer, "2025-01-01T00:00:11.000000Z", "A", (char) 0, 'd');
                appendCharSlave(writer, "2025-01-01T00:00:12.000000Z", "A", 'e', 'f');
                appendCharSlave(writer, "2025-01-01T00:00:21.000000Z", "A", (char) 0, (char) 0);
                appendCharSlave(writer, "2025-01-01T00:00:22.000000Z", "A", 'g', 'h');
                writer.commit();
            }

            // CHAR '\0' is treated as SQL NULL by count(CHAR) and count_distinct(CHAR):
            // decomposition MUST emit count(ch1)/count(ch2) (not count()) and guard pure-master ch != NULL!
            final String charCountSql = """
                    SELECT
                        t.ts,
                        count(p.ch1) FILTER (WHERE t.flag) AS cf_s,
                        count(CASE WHEN t.flag THEN p.ch1 ELSE p.ch2 END) AS cc_s,
                        count(t.ch) AS cm,
                        count_distinct(t.ch) AS cdm,
                        count(CASE WHEN t.flag THEN t.ch ELSE p.ch1 END) AS cc_ms,
                        count_distinct(CASE WHEN t.flag THEN t.ch ELSE p.ch1 END) AS cdc_ms
                    FROM m_ch t
                    WINDOW JOIN s_ch p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(charCountSql, false, "Projection", "Window Join", "count(ch1)", "count(ch2)");
            assertOracle4Way(charCountSql);

            // Hand-verified counts:
            // Row 0 (00:00, flag=true, ch='x', window=3 rows: ch1={a,\0,c}, ch2={\0,b,\0}): cf_s=2, cc_s=2, cm=3, cdm=1, cc_ms=3, cdc_ms=1
            // Row 1 (00:10, flag=true, ch='\0', window=2 rows: ch1={\0,e}, ch2={d,f}): cf_s=1, cc_s=1, cm=0, cdm=0, cc_ms=0, cdc_ms=0
            // Row 2 (00:20, flag=false, ch='y', window=2 rows: ch1={\0,g}, ch2={\0,h}): cf_s=0, cc_s=1, cm=2, cdm=1, cc_ms=1, cdc_ms=1
            // Row 3 (05:00, B, empty window): all 0
            final String expected = """
                    ts\tcf_s\tcc_s\tcm\tcdm\tcc_ms\tcdc_ms
                    2025-01-01T00:00:00.000000Z\t2\t2\t3\t1\t3\t1
                    2025-01-01T00:00:10.000000Z\t1\t1\t0\t0\t0\t0
                    2025-01-01T00:00:20.000000Z\t0\t1\t2\t1\t1\t1
                    2025-01-01T00:05:00.000000Z\t0\t0\t0\t0\t0\t0
                    """;
            for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                sqlExecutionContext.setQueryEngine(qe);
                assertQuery(charCountSql).noLeakCheck().noRandomAccess().sizeMayVary().timestamp("ts").returns(expected);
            }
        });
    }

    @Test
    public void testArrayAggregatesUnderConditionalNotDecomposed() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_arr (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        flag BOOLEAN
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_arr VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', true),
                    ('2025-01-01T00:00:10.000000Z', 'A', false),
                    ('2025-01-01T00:05:00.000000Z', 'B', true)
                    """);
            execute("""
                    CREATE TABLE s_arr (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        v DOUBLE,
                        arr DOUBLE[]
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Window for row 0 (flag=true): matching shapes [1, 2] and [3, 4].
            // Window for row 1 (flag=false): mismatched lengths [1, 2] and [3, 4, 5], which fails if array_elem_* runs!
            execute("""
                    INSERT INTO s_arr VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 1.0, ARRAY[1.0, 2.0]),
                    ('2025-01-01T00:00:02.000000Z', 'A', 2.0, ARRAY[3.0, 4.0]),
                    ('2025-01-01T00:00:11.000000Z', 'A', 3.0, ARRAY[1.0, 2.0]),
                    ('2025-01-01T00:00:12.000000Z', 'A', 4.0, ARRAY[3.0, 4.0, 5.0])
                    """);

            final String[] arrayConditionalQueries = {
                    "SELECT t.ts, array_agg(p.v) FILTER (WHERE t.flag) AS aa FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, array_elem_sum(p.arr) FILTER (WHERE t.flag) AS aes FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, array_elem_avg(p.arr) FILTER (WHERE t.flag) AS aea FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, array_elem_min(p.arr) FILTER (WHERE t.flag) AS aemn FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, array_elem_max(p.arr) FILTER (WHERE t.flag) AS aemx FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, first(p.arr) FILTER (WHERE t.flag) AS fa FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, last(p.arr) FILTER (WHERE t.flag) AS la FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT t.ts, first(CASE WHEN t.flag THEN p.arr END) AS fca FROM m_arr t WINDOW JOIN s_arr p ON t.sym = p.sym RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING"
            };
            for (String sql : arrayConditionalQueries) {
                assertNotDecomposed(sql, false);
                assertOracle4Way(sql);
            }
        });
    }

    @Test
    public void testSumWideningLongAndFloatToDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_wide (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        flag BOOLEAN,
                        di DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_wide VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', true,  1.0),
                    ('2025-01-01T00:00:10.000000Z', 'A', true,  2.0),
                    ('2025-01-01T00:00:20.000000Z', 'A', true,  0.5),
                    ('2025-01-01T00:00:30.000000Z', 'A', false, 1.0),
                    ('2025-01-01T00:05:00.000000Z', 'B', true,  1.0)
                    """);
            execute("""
                    CREATE TABLE s_wide (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        li LONG,
                        li2 LONG,
                        fi FLOAT,
                        fi2 FLOAT,
                        di DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try (TableWriter writer = getWriter("s_wide")) {
                // Window 0 (00:00..00:05): LONG sum would wrap 64-bit if summed as LONG ([Long.MAX_VALUE, 100L])!
                // FLOAT sum would overflow float32 to +Infinity ([2.0e38f, 2.0e38f])!
                appendWideSlave(writer, "2025-01-01T00:00:01.000000Z", "A", Long.MAX_VALUE, Long.MAX_VALUE - 50L, 2.0e38f, 1.9e38f, 10.0);
                appendWideSlave(writer, "2025-01-01T00:00:02.000000Z", "A", 100L, 200L, 2.0e38f, 1.9e38f, 20.0);
                // Window 1 (00:10..00:15): FLOAT sum would lose 24-bit precision ([16777216.0f, 1.0f, 1.0f, 1.0f])!
                appendWideSlave(writer, "2025-01-01T00:00:11.000000Z", "A", 1000L, 1500L, 16777216.0f, 16777216.0f, 1.0);
                appendWideSlave(writer, "2025-01-01T00:00:12.000000Z", "A", 2000L, 2500L, 1.0f, 2.0f, 2.0);
                appendWideSlave(writer, "2025-01-01T00:00:13.000000Z", "A", 3000L, 3500L, 1.0f, 2.0f, 3.0);
                appendWideSlave(writer, "2025-01-01T00:00:14.000000Z", "A", 4000L, 4500L, 1.0f, 2.0f, 4.0);
                // Window 2 (00:20..00:25): includes NULLs alongside large FLOAT/LONG.
                appendWideSlave(writer, "2025-01-01T00:00:21.000000Z", "A", Long.MAX_VALUE, Long.MAX_VALUE - 10L, 2.0e38f, 1.8e38f, 5.0);
                appendWideSlave(writer, "2025-01-01T00:00:22.000000Z", "A", Long.MIN_VALUE, Long.MIN_VALUE, Float.NaN, Float.NaN, Double.NaN);
                appendWideSlave(writer, "2025-01-01T00:00:23.000000Z", "A", 100L, 250L, 2.0e38f, 1.8e38f, 6.0);
                // Window 3 (00:30..00:35): flag=false path for CASE (also exercises li2/fi2 wrap/overflow!).
                appendWideSlave(writer, "2025-01-01T00:00:31.000000Z", "A", 50L, Long.MAX_VALUE, 1.0f, 2.0e38f, 7.0);
                appendWideSlave(writer, "2025-01-01T00:00:32.000000Z", "A", 60L, 100L, 2.0f, 2.0e38f, 8.0);
                writer.commit();
            }

            // Arithmetic widening: SUM(p.li + t.di), SUM(p.li * t.di), SUM(p.fi + t.di), SUM(p.fi * t.di), SUM(p.fi / t.di)
            // MUST cast slave leaves to DOUBLE (sum(li::DOUBLE), sum(fi::DOUBLE)) so accumulation stays in DOUBLE!
            final String arithWideSql = """
                    SELECT
                        t.ts,
                        sum(p.li + t.di) AS s_ld_add,
                        sum(p.li * t.di) AS s_ld_mul,
                        sum(p.fi + t.di) AS s_fd_add,
                        sum(p.fi * t.di) AS s_fd_mul,
                        sum(p.fi / t.di) AS s_fd_div
                    FROM m_wide t
                    WINDOW JOIN s_wide p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(arithWideSql, false, "Projection", "Window Join", "sum(li::DOUBLE)", "sum(fi::DOUBLE)");
            assertOracle4WayTolerance(arithWideSql, 1e-12);

            // Verify specifically that row 0 did NOT wrap LONG negative or overflow FLOAT to Infinity,
            // and row 1 did NOT lose the three +1.0f increments past 2^24!
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select(arithWideSql);
                 RecordCursor c = f.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(c.hasNext());
                final Record r0 = c.getRecord();
                Assert.assertTrue("LONG+DOUBLE must not wrap negative", r0.getDouble(1) > 9.0e18);
                Assert.assertTrue("FLOAT+DOUBLE must not overflow to Infinity", Double.isFinite(r0.getDouble(3)) && r0.getDouble(3) > 3.9e38);
                Assert.assertTrue(c.hasNext());
                final Record r1 = c.getRecord();
                // 16777216 + 1 + 1 + 1 + 4 * 2.0 = 16777227.0 (in float32 sum(fi) would have stuck at 16777216 + 8 = 16777224!)
                Assert.assertEquals(16777227.0, r1.getDouble(3), 0.0);
            }

            // CASE widening: SUM(CASE WHEN t.flag THEN p.fi ELSE p.di END) and SUM(CASE WHEN t.flag THEN p.li ELSE p.di END)
            final String caseWideSql = """
                    SELECT
                        t.ts,
                        sum(CASE WHEN t.flag THEN p.fi ELSE p.di END) AS s_case_f,
                        sum(CASE WHEN t.flag THEN p.li ELSE p.di END) AS s_case_l
                    FROM m_wide t
                    WINDOW JOIN s_wide p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(caseWideSql, false, "Projection", "Window Join", "sum(fi::DOUBLE)", "sum(li::DOUBLE)");
            assertOracle4Way(caseWideSql);

            // Nested CASE-inside-arithmetic widening: CASE itself has type LONG or FLOAT, while the enclosing + t.di
            // widens the SUM target to DOUBLE. Every pure-slave leaf inside CASE MUST widen to DOUBLE on the slave!
            final String nestedCaseArithWideSql = """
                    SELECT
                        t.ts,
                        sum((CASE WHEN t.flag THEN p.li ELSE p.li2 END) + t.di) AS s_case_l_add,
                        sum((CASE WHEN t.flag THEN p.fi ELSE p.fi2 END) + t.di) AS s_case_f_add
                    FROM m_wide t
                    WINDOW JOIN s_wide p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(
                    nestedCaseArithWideSql,
                    false,
                    "Projection",
                    "Window Join",
                    "sum(li::DOUBLE)",
                    "sum(li2::DOUBLE)",
                    "sum(fi::DOUBLE)",
                    "sum(fi2::DOUBLE)"
            );
            assertOracle4WayTolerance(nestedCaseArithWideSql, 1e-12);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select(nestedCaseArithWideSql);
                 RecordCursor c = f.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(c.hasNext());
                final Record r0 = c.getRecord();
                Assert.assertTrue("Nested CASE LONG+DOUBLE must not wrap negative (row 0)", r0.getDouble(1) > 9.0e18);
                Assert.assertTrue("Nested CASE FLOAT+DOUBLE must not overflow to Infinity (row 0)", Double.isFinite(r0.getDouble(2)) && r0.getDouble(2) > 3.9e38);
                Assert.assertTrue(c.hasNext());
                final Record r1 = c.getRecord();
                Assert.assertEquals(16777227.0, r1.getDouble(2), 0.0);
                Assert.assertTrue(c.hasNext()); // row 2
                Assert.assertTrue(c.hasNext()); // row 3 (flag = false -> uses li2/fi2!)
                final Record r3 = c.getRecord();
                Assert.assertTrue("Nested CASE ELSE LONG+DOUBLE must not wrap negative (row 3)", r3.getDouble(1) > 9.0e18);
                Assert.assertTrue("Nested CASE ELSE FLOAT+DOUBLE must not overflow to Infinity (row 3)", Double.isFinite(r3.getDouble(2)) && r3.getDouble(2) > 3.9e38);
            }
        });
    }

    @Test
    public void testFirstLastInfinityConstantInfinityAndFloatExtras() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_inf (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        flag BOOLEAN,
                        code INT,
                        fv FLOAT,
                        dv DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try (TableWriter writer = getWriter("m_inf")) {
                appendInfMaster(writer, "2025-01-01T00:00:00.000000Z", "A", true, 1, Float.POSITIVE_INFINITY, Double.POSITIVE_INFINITY);
                appendInfMaster(writer, "2025-01-01T00:00:10.000000Z", "A", true, 2, Float.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY);
                appendInfMaster(writer, "2025-01-01T00:00:20.000000Z", "A", false, 3, -0.0f, -0.0);
                appendInfMaster(writer, "2025-01-01T00:00:30.000000Z", "A", true, 1, -1.0e-12f, -1.0e-12);
                appendInfMaster(writer, "2025-01-01T00:00:40.000000Z", "A", true, 2, 1.0e-12f, 1.0e-12);
                appendInfMaster(writer, "2025-01-01T00:00:50.000000Z", "A", true, 1, Float.NaN, Double.NaN);
                appendInfMaster(writer, "2025-01-01T00:05:00.000000Z", "B", true, 1, Float.POSITIVE_INFINITY, Double.POSITIVE_INFINITY);
                writer.commit();
            }
            execute("""
                    CREATE TABLE s_inf (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        fv FLOAT,
                        dv DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try (TableWriter writer = getWriter("s_inf")) {
                for (int sec = 0; sec <= 50; sec += 10) {
                    final long baseTs = MicrosFormatUtils.parseTimestamp("2025-01-01T00:00:00.000000Z") + sec * 1_000_000L;
                    appendInfSlave(writer, baseTs + 1_000_000L, "A", -4.0f, -4.0);
                    appendInfSlave(writer, baseTs + 2_000_000L, "A", 8.0f, 8.0);
                }
                writer.commit();
            }

            // HIGH #4: Pure-master FIRST / LAST keep +/-Infinity, while FIRST_NOT_NULL / LAST_NOT_NULL yield NULL!
            final String firstLastInfSql = """
                    SELECT
                        t.ts,
                        first(t.dv) AS fd,
                        last(t.dv) AS ld,
                        first_not_null(t.dv) AS fnnd,
                        last_not_null(t.dv) AS lnnd,
                        first(t.fv) AS ff,
                        last(t.fv) AS lf,
                        first_not_null(t.fv) AS fnnf,
                        last_not_null(t.fv) AS lnnf
                    FROM m_inf t
                    WINDOW JOIN s_inf p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(firstLastInfSql, true, "Projection", "Window Join", "values: [count()]");
            assertOracle4Way(firstLastInfSql);

            // HIGH #5: Constant +/-Infinity (1e308 * 10.0) in CASE / SWITCH / division must NOT be misclassified as SQL NULL!
            final String constInfBranchesSql = """
                    SELECT
                        t.ts,
                        sum(CASE WHEN t.flag THEN (1e308 * 10.0) ELSE p.dv END) AS s_ci,
                        avg(CASE WHEN t.flag THEN (1e308 * 10.0) ELSE p.dv END) AS a_ci,
                        min(CASE WHEN t.flag THEN (1e308 * 10.0) ELSE p.dv END) AS mn_ci,
                        sum(CASE t.code WHEN 1 THEN (1e308 * 10.0) WHEN 2 THEN (-1e308 * 10.0) ELSE p.dv END) AS s_sw_ci,
                        min((p.dv - t.dv) / (1e308 * 10.0)) AS mn_div_ci
                    FROM m_inf t
                    WINDOW JOIN s_inf p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(constInfBranchesSql, true, "Projection", "Window Join");
            assertOracle4Way(constInfBranchesSql);

            // MEDIUM #9 (b): SUM/AVG on +/-Inf, -0.0, +/-1e-12 (0.0 numeric tolerance permits +0.0 vs -0.0
            // when mixed-sign values multiply -0.0 or divide by -Infinity).
            final String sumAvgInfSql = """
                    SELECT
                        t.ts,
                        sum(p.dv + t.dv) AS s_da,
                        avg(p.dv + t.dv) AS a_da,
                        sum(p.dv * t.dv) AS s_dm,
                        avg(p.dv * t.dv) AS a_dm,
                        sum(p.dv / t.dv) AS s_dd,
                        avg(p.dv / t.dv) AS a_dd
                    FROM m_inf t
                    WINDOW JOIN s_inf p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(sumAvgInfSql, true, "Projection", "Window Join");
            assertOracle4WayTolerance(sumAvgInfSql, 0.0);

            // MEDIUM #9 (c, d): MIN/MAX with constant 0.0/-0.0/-1e-12 and FLOAT min/max/count (bit-exact!).
            final String minMaxConstAndFloatSql = """
                    SELECT
                        t.ts,
                        min((p.dv + t.dv) * 0.0) AS mn_c0,
                        max((p.dv + t.dv) * (-0.0)) AS mx_cn0,
                        min((p.dv - t.dv) * (-1.0e-12)) AS mn_ctiny,
                        min(p.fv + t.fv) AS mn_fa,
                        max(p.fv - t.fv) AS mx_fs,
                        count(p.fv / t.fv) AS c_fd
                    FROM m_inf t
                    WINDOW JOIN s_inf p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(minMaxConstAndFloatSql, true, "Projection", "Window Join");
            assertOracle4Way(minMaxConstAndFloatSql);
        });
    }

    @Test
    public void testSwitchValidationAndEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_sw (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        code INT,
                        alt INT,
                        bad_str STRING
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_sw VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', 1,    1, '1'),
                    ('2025-01-01T00:00:10.000000Z', 'A', 2,    2, '2'),
                    ('2025-01-01T00:00:20.000000Z', 'A', NULL, 1, '3'),
                    ('2025-01-01T00:00:30.000000Z', 'A', 99,   1, '4'),
                    ('2025-01-01T00:05:00.000000Z', 'B', 1,    1, 'not_a_dec')
                    """);
            execute("""
                    CREATE TABLE s_sw (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        v1 DOUBLE,
                        v2 DOUBLE,
                        sym_s SYMBOL,
                        iv INT
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_sw VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 2.0,  20.0, 'X', 1),
                    ('2025-01-01T00:00:02.000000Z', 'A', NULL, 22.0, NULL, 2),
                    ('2025-01-01T00:00:11.000000Z', 'A', 4.0,  24.0, 'Y', 2),
                    ('2025-01-01T00:00:21.000000Z', 'A', 6.0,  26.0, 'Z', 1),
                    ('2025-01-01T00:00:31.000000Z', 'A', 8.0,  28.0, 'W', 3)
                    """);

            // Safe SWITCH edge cases: key IS NULL, explicit WHEN NULL, COUNT & COUNT_DISTINCT without ELSE!
            final String safeSwitchSql = """
                    SELECT
                        t.ts,
                        count(CASE t.code WHEN 1 THEN p.v1 WHEN 2 THEN p.v2 END) AS c_no_else,
                        count_distinct(CASE t.code WHEN 1 THEN p.sym_s END) AS cd_no_else,
                        sum(CASE t.code WHEN NULL THEN p.v1 WHEN 1 THEN p.v2 ELSE 0.0 END) AS s_when_null,
                        avg(CASE t.code WHEN 1 THEN p.v1 WHEN 2 THEN p.v2 END) AS a_no_else
                    FROM m_sw t
                    WINDOW JOIN s_sw p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertDecomposedPlans(safeSwitchSql, false, "Projection", "Window Join");
            assertOracle4Way(safeSwitchSql);

            // Unsafe SWITCH key expressions and unsafe searched CASE predicates MUST NOT be hoisted:
            // 1. Slave read inside SWITCH key or CASE predicate
            final String slaveSwitchKeySql = """
                    SELECT t.ts, sum(CASE p.iv WHEN 1 THEN p.v1 + t.code ELSE p.v2 END) AS s
                    FROM m_sw t
                    WINDOW JOIN s_sw p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(slaveSwitchKeySql, true);
            assertOracle4Way(slaveSwitchKeySql);

            final String slaveWhenSql = """
                    SELECT t.ts, sum(CASE WHEN t.code = p.iv THEN p.v1 ELSE p.v2 END) AS s
                    FROM m_sw t
                    WINDOW JOIN s_sw p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(slaveWhenSql, true);
            assertOracle4Way(slaveWhenSql);

            // 2. Fallible SWITCH key / CASE predicate on an empty window (row B has bad_str='not_a_dec' -> MUST NOT throw!)
            final String fallibleSwitchKeySql = """
                    SELECT t.ts, sum(CASE t.bad_str::DECIMAL(10, 2) WHEN 1.00m THEN p.v1 ELSE p.v2 END) AS s
                    FROM m_sw t
                    WINDOW JOIN s_sw p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(fallibleSwitchKeySql, true);
            assertOracle4Way(fallibleSwitchKeySql);

            final String fallibleWhenSql = """
                    SELECT t.ts, sum(CASE WHEN t.code::DECIMAL(10, 2) = t.bad_str::DECIMAL(10, 2) THEN p.v1 ELSE p.v2 END) AS s
                    FROM m_sw t
                    WINDOW JOIN s_sw p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(fallibleWhenSql, true);
            assertOracle4Way(fallibleWhenSql);

            // 3. Volatile SWITCH key / CASE predicate
            final String volatileSwitchKeySql = """
                    SELECT t.ts, sum(CASE t.code + rnd_int(1, 2, 0) WHEN 2 THEN p.v1 ELSE p.v2 END) AS s
                    FROM m_sw t
                    WINDOW JOIN s_sw p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(volatileSwitchKeySql, true);

            final String volatileWhenSql = """
                    SELECT t.ts, sum(CASE WHEN t.code = rnd_int(1, 2, 0) THEN p.v1 ELSE p.v2 END) AS s
                    FROM m_sw t
                    WINDOW JOIN s_sw p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(volatileWhenSql, true);
        });
    }

    @Test
    public void testDeepNestingAstAndAggregateBudgets() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m_deep (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        a DOUBLE, b DOUBLE, c DOUBLE, d DOUBLE, e DOUBLE, f DOUBLE,
                        k1 INT, k2 INT, k3 INT
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO m_deep VALUES
                    ('2025-01-01T00:00:00.000000Z', 'A', 2.0, -1.5, 0.5, -2.0, 1.0, -0.5, 1, 2, 1),
                    ('2025-01-01T00:00:10.000000Z', 'A', -1.0, 2.0, -0.5, 1.5, -1.0, 2.0, 2, 1, 2)
                    """);
            execute("""
                    CREATE TABLE s_deep (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        v DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO s_deep VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', -3.0),
                    ('2025-01-01T00:00:02.000000Z', 'A', 5.0),
                    ('2025-01-01T00:00:11.000000Z', 'A', -2.0),
                    ('2025-01-01T00:00:12.000000Z', 'A', 4.0)
                    """);

            // 1. 6-deep multiplicative MIN: each level duplicates both MIN & MAX branches (2^6 AST blowup).
            // Node budget MUST reject decomposition cleanly while staying fast and matching the 4-way oracle!
            final String deepMinMul = """
                    SELECT t.ts, min((((((p.v * t.a) * t.b) * t.c) * t.d) * t.e) * t.f) AS m
                    FROM m_deep t
                    WINDOW JOIN s_deep p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(deepMinMul, true);
            assertOracle4Way(deepMinMul);

            // 1b. 6-deep multiplicative MIN with compound master factors aborts eagerly inside bindMultiplicativeOrDivMinMax!
            final String deepCompoundMinMul = """
                    SELECT t.ts, min((((((p.v * (t.a + t.b + t.c)) * (t.b + t.c + t.d)) * (t.c + t.d + t.e)) * (t.d + t.e + t.f)) * (t.e + t.f + t.a)) * (t.f + t.a + t.b)) AS m
                    FROM m_deep t
                    WINDOW JOIN s_deep p ON t.sym = p.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING
                    EXCLUDE PREVAILING
                    """;
            assertNotDecomposed(deepCompoundMinMul, true);
            assertOracle4Way(deepCompoundMinMul);

            // 2. Nested 3-level CASE with 4 branches each generating 64 distinct slave expressions (p.v + 1..64)
            // exceeds maxStagedAggregates (= 32 for 1 aggregate) and declines cleanly without O(K^2) blowup!
            final StringBuilder nestedCase = new StringBuilder();
            nestedCase.append("SELECT t.ts, sum(CASE ");
            int offset = 1;
            for (int i = 1; i <= 4; i++) {
                nestedCase.append("WHEN t.k1 = ").append(i).append(" THEN CASE ");
                for (int j = 1; j <= 4; j++) {
                    nestedCase.append("WHEN t.k2 = ").append(j).append(" THEN CASE ");
                    for (int k = 1; k <= 3; k++) {
                        nestedCase.append("WHEN t.k3 = ").append(k).append(" THEN p.v + ").append(offset++).append(".0 ");
                    }
                    nestedCase.append("ELSE p.v + ").append(offset++).append(".0 END ");
                }
                nestedCase.append("ELSE p.v + ").append(offset++).append(".0 END ");
            }
            nestedCase.append("ELSE p.v END) AS s FROM m_deep t WINDOW JOIN s_deep p ON t.sym = p.sym ")
                    .append("RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING");
            final String deepCaseSql = nestedCase.toString();
            assertNotDecomposed(deepCaseSql, true);
            assertOracle4Way(deepCaseSql);
        });
    }

    @Test
    public void testTrueMultiStepWindowJoinPartialAndProjectedMaster() throws Exception {
        assertMemoryLeak(() -> {
            createFinanceTables();
            execute("""
                    CREATE TABLE prices2 (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        px DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO prices2 VALUES
                    ('2025-01-01T00:00:01.000000Z', 'A', 101.0),
                    ('2025-01-01T00:00:03.000000Z', 'A', 105.0),
                    ('2025-01-01T00:00:11.000000Z', 'A', 199.0)
                    """);

            // 1. True single 2-step WindowJoinPlan with partial per-step decomposition:
            // Step 0 has stddev_samp (stays un-decomposed), Step 1 has avg(p2.px - t.price) (DOES decompose!).
            final String step1OnlySql = """
                    SELECT
                        t.ts,
                        stddev_samp(p1.mid - t.price) AS sd1,
                        avg(p2.px - t.price) AS d2
                    FROM trades t
                    WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    WINDOW JOIN prices2 p2 ON t.sym = p2.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String step1OnlyPlan = explain(step1OnlySql, QueryEngine.BATCH);
            TestUtils.assertContains(step1OnlyPlan, "values: [stddev_samp(mid - price) AS sd1]");
            TestUtils.assertContains(step1OnlyPlan, "values: [avg(px)]");
            assertOracle4Way(step1OnlySql);

            // 2. Reverse partial per-step decomposition:
            // Step 0 has avg(p1.mid - t.price) (DOES decompose!), Step 1 has stddev_samp (stays un-decomposed!).
            final String step0OnlySql = """
                    SELECT
                        t.ts,
                        avg(p1.mid - t.price) AS d1,
                        stddev_samp(p2.px - t.price) AS sd2
                    FROM trades t
                    WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    WINDOW JOIN prices2 p2 ON t.sym = p2.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String step0OnlyPlan = explain(step0OnlySql, QueryEngine.BATCH);
            TestUtils.assertContains(step0OnlyPlan, "values: [avg(mid)]");
            TestUtils.assertContains(step0OnlyPlan, "values: [stddev_samp(px - price) AS sd2]");
            assertOracle4Way(step0OnlySql);

            // 3. True 2-step WindowJoinPlan over a ProjectPlan master (both steps decompose cleanly!):
            final String projectedMaster2Step = """
                    SELECT
                        t.ts,
                        avg(p1.mid - t.adj_price) AS d1,
                        avg(p2.px - t.adj_price) AS d2
                    FROM (SELECT ts, sym, price + 1.0 AS adj_price FROM trades) t
                    WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    WINDOW JOIN prices2 p2 ON t.sym = p2.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String proj2StepPlan = explain(projectedMaster2Step, QueryEngine.BATCH);
            TestUtils.assertContains(proj2StepPlan, "values: [avg(mid)]");
            TestUtils.assertContains(proj2StepPlan, "values: [avg(px) AS avg1]");
            assertOracle4Way(projectedMaster2Step);

            // 4. Nested WindowJoin over ProjectPlan master:
            // 4a. Outer step references master's projected column (adj_price): outer step decomposes cleanly!
            final String nestedOverProjectedAdj = """
                    SELECT
                        s0.ts,
                        s0.d1,
                        avg(p2.px - s0.adj_price) AS d2
                    FROM (
                        SELECT t.ts, t.sym, t.adj_price, avg(p1.mid) AS raw_mid, avg(p1.mid - t.adj_price) AS d1
                        FROM (SELECT ts, sym, price + 1.0 AS adj_price FROM trades) t
                        WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    ) s0
                    WINDOW JOIN prices2 p2 ON s0.sym = p2.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String nestedAdjPlan = explain(nestedOverProjectedAdj, QueryEngine.BATCH);
            TestUtils.assertContains(nestedAdjPlan, "values: [avg(px)]");
            assertOracle4Way(nestedOverProjectedAdj);

            // 4b. Outer step references inner WindowJoin's infallible aggregate column (s0.raw_mid) AND
            // projected master column (s0.adj_price): BOTH inner and outer WindowJoin decompose cleanly!
            final String nestedOverProjectedAgg = """
                    SELECT
                        s0.ts,
                        s0.d1,
                        avg(p2.px - (s0.raw_mid + s0.adj_price)) AS d2
                    FROM (
                        SELECT t.ts, t.sym, t.adj_price, avg(p1.mid) AS raw_mid, avg(p1.mid - t.adj_price) AS d1
                        FROM (SELECT ts, sym, price + 1.0 AS adj_price FROM trades) t
                        WINDOW JOIN prices p1 ON t.sym = p1.sym
                        RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    ) s0
                    WINDOW JOIN prices2 p2 ON s0.sym = p2.sym
                    RANGE BETWEEN 0 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING
                    """;
            final String nestedAggPlan = explain(nestedOverProjectedAgg, QueryEngine.BATCH);
            TestUtils.assertContains(nestedAggPlan, "values: [avg(px)]");
            assertOracle4Way(nestedOverProjectedAgg);
        });
    }

    private static void appendCharMaster(TableWriter writer, String ts, String sym, boolean flag, char ch) {
        final TableWriter.Row row = writer.newRow(MicrosFormatUtils.parseTimestamp(ts));
        row.putSym(1, sym);
        row.putBool(2, flag);
        row.putChar(3, ch);
        row.append();
    }

    private static void appendCharSlave(TableWriter writer, String ts, String sym, char ch1, char ch2) {
        final TableWriter.Row row = writer.newRow(MicrosFormatUtils.parseTimestamp(ts));
        row.putSym(1, sym);
        row.putChar(2, ch1);
        row.putChar(3, ch2);
        row.append();
    }

    private static void appendInfMaster(TableWriter writer, String ts, String sym, boolean flag, int code, float fv, double dv) {
        final TableWriter.Row row = writer.newRow(MicrosFormatUtils.parseTimestamp(ts));
        row.putSym(1, sym);
        row.putBool(2, flag);
        row.putInt(3, code);
        row.putFloat(4, fv);
        row.putDouble(5, dv);
        row.append();
    }

    private static void appendInfSlave(TableWriter writer, long ts, String sym, float fv, double dv) {
        final TableWriter.Row row = writer.newRow(ts);
        row.putSym(1, sym);
        row.putFloat(2, fv);
        row.putDouble(3, dv);
        row.append();
    }

    private static void appendWideSlave(TableWriter writer, String ts, String sym, long li, long li2, float fi, float fi2, double di) {
        final TableWriter.Row row = writer.newRow(MicrosFormatUtils.parseTimestamp(ts));
        row.putSym(1, sym);
        row.putLong(2, li);
        row.putLong(3, li2);
        row.putFloat(4, fi);
        row.putFloat(5, fi2);
        row.putDouble(6, di);
        row.append();
    }

    private static void appendExtMaster(TableWriter writer, String ts, String sym, int iv, long lv, float fv, double dv) {
        final TableWriter.Row row = writer.newRow(MicrosFormatUtils.parseTimestamp(ts));
        row.putSym(1, sym);
        row.putInt(2, iv);
        row.putLong(3, lv);
        row.putFloat(4, fv);
        row.putDouble(5, dv);
        row.append();
    }

    private static void appendExtSlave(TableWriter writer, long ts, String sym, int iv, long lv, float fv, double dv) {
        final TableWriter.Row row = writer.newRow(ts);
        row.putSym(1, sym);
        row.putInt(2, iv);
        row.putLong(3, lv);
        row.putFloat(4, fv);
        row.putDouble(5, dv);
        row.append();
    }

    private static String metadataSignature(RecordMetadata meta) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(meta.getColumnName(i)).append(':').append(ColumnType.nameOf(meta.getColumnType(i)));
        }
        return sb.toString();
    }

    private void assertDecomposedPlans(String sql, boolean isLegacyVectorizedChecked, String... expectedBatchTokens) throws SqlException {
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
        final String batchOn = explain(sql, QueryEngine.BATCH);
        for (String token : expectedBatchTokens) {
            TestUtils.assertContains(batchOn, token);
        }
        if (isLegacyVectorizedChecked) {
            final String legacyOn = explain(sql, QueryEngine.LEGACY);
            TestUtils.assertContains(legacyOn, "vectorized: false");
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
            try {
                final String legacyOff = explain(sql, QueryEngine.LEGACY);
                TestUtils.assertEquals("LEGACY plan must not be rewritten by WindowJoinDecomposition", legacyOff, legacyOn);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
            }
        }
    }

    private void assertNotDecomposed(String sql, boolean isLegacyNonVectorizedChecked) throws SqlException {
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
        final String batchOn = explain(sql, QueryEngine.BATCH);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
        final String batchOff;
        try {
            batchOff = explain(sql, QueryEngine.BATCH);
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
        }
        TestUtils.assertEquals("Expected BATCH plan to be unchanged (not decomposed) for:\n" + sql, batchOff, batchOn);
        if (isLegacyNonVectorizedChecked) {
            final String legacyOn = explain(sql, QueryEngine.LEGACY);
            TestUtils.assertContains(legacyOn, "vectorized: false");
        }
    }

    /**
     * Runs {@code sql} across all 4 (engine x decompose) combinations, asserting identical schema
     * (column names and types), identical rows, and idempotent {@code cursor.toTop()} re-reads.
     */
    private void assertOracle4Way(String sql) throws SqlException {
        final String legacyOffMeta;
        final String legacyOffRows;
        final String batchOffMeta;
        final String batchOffRows;
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory f = select(sql)) {
                legacyOffMeta = metadataSignature(f.getMetadata());
                legacyOffRows = printCursor(f);
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select(sql)) {
                batchOffMeta = metadataSignature(f.getMetadata());
                batchOffRows = printCursor(f);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
        }

        final String batchOnMeta;
        final String batchOnPass1;
        final String batchOnPass2;
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = select(sql)) {
            batchOnMeta = metadataSignature(f.getMetadata());
            try (RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
                batchOnPass1 = printCursorOnce(cursor, f.getMetadata());
                cursor.toTop();
                batchOnPass2 = printCursorOnce(cursor, f.getMetadata());
            }
        }

        final String legacyOnMeta;
        final String legacyOnPass1;
        final String legacyOnPass2;
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory f = select(sql)) {
            legacyOnMeta = metadataSignature(f.getMetadata());
            try (RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
                legacyOnPass1 = printCursorOnce(cursor, f.getMetadata());
                cursor.toTop();
                legacyOnPass2 = printCursorOnce(cursor, f.getMetadata());
            }
        }

        TestUtils.assertEquals("Schema mismatch (BATCH off vs LEGACY off) for:\n" + sql, legacyOffMeta, batchOffMeta);
        TestUtils.assertEquals("Schema mismatch (BATCH on vs LEGACY off) for:\n" + sql, legacyOffMeta, batchOnMeta);
        TestUtils.assertEquals("Schema mismatch (LEGACY on vs LEGACY off) for:\n" + sql, legacyOffMeta, legacyOnMeta);

        TestUtils.assertEquals("Row mismatch (BATCH off vs LEGACY off) for:\n" + sql, legacyOffRows, batchOffRows);
        TestUtils.assertEquals("Row mismatch (BATCH on vs LEGACY off) for:\n" + sql, legacyOffRows, batchOnPass1);
        TestUtils.assertEquals("Row mismatch (BATCH on pass 2 vs pass 1) for:\n" + sql, batchOnPass1, batchOnPass2);
        TestUtils.assertEquals("Row mismatch (LEGACY on vs LEGACY off) for:\n" + sql, legacyOffRows, legacyOnPass1);
        TestUtils.assertEquals("Row mismatch (LEGACY on pass 2 vs pass 1) for:\n" + sql, legacyOnPass1, legacyOnPass2);
    }

    /**
     * Variant of {@link #assertOracle4Way(String)} for floating-point queries with non-binary-representable
     * denominators (e.g., 3-row averages) where IEEE-754 reassociation can differ by a few ULPs.
     * Exact equality is still asserted for schema, row count, non-float columns, NULL/NaN/Infinity, and re-read passes.
     */
    private void assertOracle4WayTolerance(String sql, double relTol) throws SqlException {
        final String legacyOffMeta;
        final String legacyOffRows;
        final String batchOffMeta;
        final String batchOffRows;
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "false");
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory f = select(sql)) {
                legacyOffMeta = metadataSignature(f.getMetadata());
                legacyOffRows = printCursor(f);
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select(sql)) {
                batchOffMeta = metadataSignature(f.getMetadata());
                batchOffRows = printCursor(f);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_JOIN_DECOMPOSE_ENABLED, "true");
        }

        final String batchOnMeta;
        final String batchOnPass1;
        final String batchOnPass2;
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = select(sql)) {
            batchOnMeta = metadataSignature(f.getMetadata());
            try (RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
                batchOnPass1 = printCursorOnce(cursor, f.getMetadata());
                cursor.toTop();
                batchOnPass2 = printCursorOnce(cursor, f.getMetadata());
            }
        }

        final String legacyOnMeta;
        final String legacyOnPass1;
        final String legacyOnPass2;
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory f = select(sql)) {
            legacyOnMeta = metadataSignature(f.getMetadata());
            try (RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
                legacyOnPass1 = printCursorOnce(cursor, f.getMetadata());
                cursor.toTop();
                legacyOnPass2 = printCursorOnce(cursor, f.getMetadata());
            }
        }

        TestUtils.assertEquals("Schema mismatch (BATCH off vs LEGACY off) for:\n" + sql, legacyOffMeta, batchOffMeta);
        TestUtils.assertEquals("Schema mismatch (BATCH on vs LEGACY off) for:\n" + sql, legacyOffMeta, batchOnMeta);
        TestUtils.assertEquals("Schema mismatch (LEGACY on vs LEGACY off) for:\n" + sql, legacyOffMeta, legacyOnMeta);

        assertRowsMatchWithFloatTolerance("BATCH off vs LEGACY off", sql, legacyOffRows, batchOffRows, relTol);
        assertRowsMatchWithFloatTolerance("BATCH on vs LEGACY off", sql, legacyOffRows, batchOnPass1, relTol);
        TestUtils.assertEquals("Row mismatch (BATCH on pass 2 vs pass 1) for:\n" + sql, batchOnPass1, batchOnPass2);
        assertRowsMatchWithFloatTolerance("LEGACY on vs LEGACY off", sql, legacyOffRows, legacyOnPass1, relTol);
        TestUtils.assertEquals("Row mismatch (LEGACY on pass 2 vs pass 1) for:\n" + sql, legacyOnPass1, legacyOnPass2);
    }

    private static void assertRowsMatchWithFloatTolerance(String label, String sql, String expected, String actual, double relTol) {
        final String[] expLines = expected.split("\n", -1);
        final String[] actLines = actual.split("\n", -1);
        Assert.assertEquals(label + " line count mismatch for:\n" + sql, expLines.length, actLines.length);
        Assert.assertEquals(label + " header mismatch for:\n" + sql, expLines[0], actLines[0]);
        for (int r = 1; r < expLines.length; r++) {
            if (expLines[r].equals(actLines[r])) {
                continue;
            }
            final String[] expCols = expLines[r].split("\t", -1);
            final String[] actCols = actLines[r].split("\t", -1);
            Assert.assertEquals(label + " col count mismatch at row " + r, expCols.length, actCols.length);
            for (int c = 0; c < expCols.length; c++) {
                if (expCols[c].equals(actCols[c])) {
                    continue;
                }
                final double ev;
                final double av;
                try {
                    ev = Double.parseDouble(expCols[c]);
                    av = Double.parseDouble(actCols[c]);
                } catch (NumberFormatException nfe) {
                    Assert.fail(label + " mismatch at row " + r + " col " + c + ": expected <" + expCols[c] + "> but was <" + actCols[c] + ">");
                    return;
                }
                final double tol = relTol * Math.max(1.0, Math.max(Math.abs(ev), Math.abs(av)));
                Assert.assertTrue(
                        label + " float mismatch at row " + r + " col " + c + ": expected <" + ev + "> but was <" + av + "> (diff=" + Math.abs(ev - av) + ")",
                        Math.abs(ev - av) <= tol
                );
            }
        }
    }

    private void createFinanceTables() throws SqlException {
        execute("""
                CREATE TABLE trades (
                    ts TIMESTAMP,
                    sym SYMBOL,
                    side SYMBOL,
                    price DOUBLE,
                    qty DOUBLE
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("""
                INSERT INTO trades VALUES
                ('2025-01-01T00:00:00.000000Z', 'A', 'B', 100.0, 10.0),
                ('2025-01-01T00:00:10.000000Z', 'A', 'S', 200.0, 5.0),
                ('2025-01-01T00:00:20.000000Z', 'B', 'B', 50.0,  8.0)
                """);
        execute("""
                CREATE TABLE prices (
                    ts TIMESTAMP,
                    sym SYMBOL,
                    mid DOUBLE,
                    bid DOUBLE,
                    ask DOUBLE
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("""
                INSERT INTO prices VALUES
                ('2024-12-31T23:59:58.000000Z', 'A', 98.0,  97.0,  99.0),
                ('2025-01-01T00:00:01.000000Z', 'A', 102.0, 101.0, 103.0),
                ('2025-01-01T00:00:03.000000Z', 'A', 104.0, 103.0, 105.0),
                ('2025-01-01T00:00:11.000000Z', 'A', 196.0, 195.0, 197.0),
                ('2025-01-01T00:00:12.000000Z', 'A', NULL,  NULL,  NULL)
                """);
    }

    private String explain(String sql, QueryEngine engine) throws SqlException {
        sqlExecutionContext.setQueryEngine(engine);
        final StringSink sink = new StringSink();
        printSql("EXPLAIN " + sql, sink);
        return sink.toString();
    }

    private String printCursor(RecordCursorFactory factory) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            return printCursorOnce(cursor, factory.getMetadata());
        }
    }

    private String printCursorOnce(RecordCursor cursor, RecordMetadata metadata) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, metadata, sink, true, false);
        return sink.toString();
    }
}
