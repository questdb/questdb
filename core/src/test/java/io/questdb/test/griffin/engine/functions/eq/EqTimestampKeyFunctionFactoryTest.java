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

package io.questdb.test.griffin.engine.functions.eq;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableReader;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.Files;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import org.junit.Test;

// __timestamp_key_eq(a, b) compares two timestamps as a join key does: a TIMESTAMP and a TIMESTAMP_NS
// compare their exact mathematical instants without wrapping or failing on out-of-range TIMESTAMP
// values (so 2^61 microseconds does not equal 0 nanoseconds, 2^60 microseconds does not equal NULL,
// and 9999-12-31 does not equal its wrapped nanosecond value in 1816). NULL equals NULL.
public class EqTimestampKeyFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT id, __timestamp_key_eq(m, n) mn, __timestamp_key_eq(n, m) nm, __timestamp_key_eq(m, m2) mm, __timestamp_key_eq(n, n2) nn FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tmn\tnm\tmm\tnn
                            1\ttrue\ttrue\ttrue\ttrue
                            2\tfalse\tfalse\tfalse\tfalse
                            3\ttrue\ttrue\ttrue\ttrue
                            4\tfalse\tfalse\tfalse\tfalse
                            5\tfalse\tfalse\tfalse\tfalse
                            6\tfalse\tfalse\ttrue\ttrue
                            7\tfalse\tfalse\ttrue\ttrue
                            8\ttrue\ttrue\ttrue\ttrue
                            9\tfalse\tfalse\tfalse\tfalse
                            10\tfalse\tfalse\ttrue\ttrue
                            11\ttrue\ttrue\ttrue\ttrue
                            12\ttrue\ttrue\ttrue\ttrue
                            13\tfalse\tfalse\ttrue\ttrue
                            14\tfalse\tfalse\ttrue\ttrue
                            """);
        });
    }

    @Test
    public void testConstantsAndBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            // the same pairs as rows 1, 2, 3, 6, 7 and 10 of testColumns(), folded to constants
            assertQuery("""
                    SELECT
                        __timestamp_key_eq(1_000_000::TIMESTAMP, 1_000_000_000::TIMESTAMP_NS) a,
                        __timestamp_key_eq(1_000_000::TIMESTAMP, 1_000_000_001::TIMESTAMP_NS) b,
                        __timestamp_key_eq(NULL::TIMESTAMP, NULL::TIMESTAMP_NS) c,
                        __timestamp_key_eq(2305843009213693952::TIMESTAMP, 0::TIMESTAMP_NS) d,
                        __timestamp_key_eq('9999-12-31T23:59:59.999999Z'::TIMESTAMP, '2262-04-11T23:47:16.854775807Z'::TIMESTAMP_NS) e,
                        __timestamp_key_eq(1152921504606846976::TIMESTAMP, NULL::TIMESTAMP_NS) f
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc\td\te\tf
                            true\tfalse\ttrue\tfalse\tfalse\tfalse
                            """);
            createTable();
            bindVariableService.clear();
            bindVariableService.setTimestamp("micros", 2305843009213693952L);
            bindVariableService.setTimestampNano("nanos", 1_000_000_000L);
            assertQuery("SELECT id, __timestamp_key_eq(:micros, n) mn, __timestamp_key_eq(m, :nanos) nm FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tmn\tnm
                            1\tfalse\ttrue
                            2\tfalse\ttrue
                            3\tfalse\tfalse
                            4\tfalse\tfalse
                            5\tfalse\tfalse
                            6\tfalse\tfalse
                            7\tfalse\tfalse
                            8\tfalse\tfalse
                            9\tfalse\tfalse
                            10\tfalse\tfalse
                            11\tfalse\tfalse
                            12\tfalse\tfalse
                            13\tfalse\tfalse
                            14\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT id FROM t WHERE __timestamp_key_eq(m, n)")
                    .noLeakCheck()
                    .withPlanContaining("Async Filter workers: 1", "filter: __timestamp_key_eq(m,n)")
                    .withBatchPlanContaining("Table Scan", "filter: __timestamp_key_eq(m, n)")
                    .returns("""
                            id
                            1
                            3
                            8
                            11
                            12
                            """);
        });
    }

    @Test
    public void testNonTimestampOperands() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, ts_us TIMESTAMP, ts_ns TIMESTAMP_NS, d DATE, s STRING, v VARCHAR, sym SYMBOL)");
            execute("""
                    INSERT INTO t VALUES
                        -- equal instants (1s = 1_000_000 us = 1_000_000_000 ns)
                        (1, '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z'),
                        -- 1000x mismatch: ts_us & d are 1000s (1e9 us) while s/v/sym are 1s (1e9 ns)
                        (2, '1970-01-01T00:16:40Z', '1970-01-01T00:00:00.001Z', '1970-01-01T00:16:40Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z'),
                        -- 1000x mismatch: d is 1s (1e6 us) while ts_ns is 1ms (1e6 ns)
                        (3, '1970-01-01T00:00:01Z', '1970-01-01T00:00:00.001Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z'),
                        -- sub-microsecond difference in string/varchar/symbol (1ns past 1s)
                        (4, '1970-01-01T00:00:01Z', '1970-01-01T00:00:01.000000001Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01.000000001Z', '1970-01-01T00:00:01.000000001Z', '1970-01-01T00:00:01.000000001Z'),
                        -- epoch
                        (5, '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z'),
                        -- NULLs
                        (6, NULL, NULL, NULL, NULL, NULL, NULL),
                        -- out-of-range TIMESTAMP and DATE (> 2262) vs in-range TIMESTAMP_NS and string/varchar/symbol
                        (7, '2500-01-01T00:00:00Z', '1970-01-01T00:00:01Z', '2500-01-01T00:00:00Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z'),
                        -- 2^61 micros (wraps to 0 ns) vs epoch string/varchar/symbol
                        (8, 2305843009213693952::TIMESTAMP, 0::TIMESTAMP_NS, '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z', '1970-01-01T00:00:00Z'),
                        -- 2^60 micros (wraps to LONG_NULL) vs NULL string/varchar/symbol
                        (9, 1152921504606846976::TIMESTAMP, NULL, NULL, NULL, NULL, NULL)
                    """);

            assertQuery("""
                    SELECT id,
                        __timestamp_key_eq(ts_us, s) us_s,
                        __timestamp_key_eq(s, ts_us) s_us,
                        __timestamp_key_eq(ts_us, v) us_v,
                        __timestamp_key_eq(v, ts_us) v_us,
                        __timestamp_key_eq(ts_us, sym) us_sym,
                        __timestamp_key_eq(sym, ts_us) sym_us,
                        __timestamp_key_eq(d, s) d_s,
                        __timestamp_key_eq(s, d) s_d,
                        __timestamp_key_eq(d, v) d_v,
                        __timestamp_key_eq(d, sym) d_sym,
                        __timestamp_key_eq(ts_ns, d) ns_d,
                        __timestamp_key_eq(d, ts_ns) d_ns,
                        __timestamp_key_eq(ts_us, d) us_d,
                        __timestamp_key_eq(ts_ns, s) ns_s
                    FROM t ORDER BY id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tus_s\ts_us\tus_v\tv_us\tus_sym\tsym_us\td_s\ts_d\td_v\td_sym\tns_d\td_ns\tus_d\tns_s
                            1\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue
                            2\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue\tfalse
                            3\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\ttrue\tfalse
                            4\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue\ttrue
                            5\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue
                            6\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue
                            7\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue\ttrue
                            8\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\tfalse\ttrue
                            9\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\tfalse\ttrue
                            """);

            // Constants: DATE with TIMESTAMP_NS, string literals, untyped NULL, LONG, INT
            assertQuery("""
                    SELECT
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP_NS, '1970-01-01T00:00:01Z'::DATE) ns_date_eq,
                        __timestamp_key_eq('1970-01-01T00:00:00.001Z'::TIMESTAMP_NS, '1970-01-01T00:00:01Z'::DATE) ns_date_1000x,
                        __timestamp_key_eq('2500-01-01T00:00:00Z'::DATE, '1970-01-01T00:00:01Z'::TIMESTAMP_NS) date_oor_ns,
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP, '1970-01-01T00:00:01Z') us_str_lit,
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP, '1970-01-01T00:00:01.000000001Z') us_str_ns_lit,
                        __timestamp_key_eq(NULL, NULL) null_null,
                        __timestamp_key_eq(NULL, NULL::TIMESTAMP_NS) null_ns,
                        __timestamp_key_eq(1152921504606846976::TIMESTAMP, NULL) wrap_null,
                        __timestamp_key_eq(1_000_000L, '1970-01-01T00:00:01Z'::TIMESTAMP) long_us,
                        __timestamp_key_eq(1_000_000_000L, '1970-01-01T00:00:01Z'::TIMESTAMP_NS) long_ns,
                        __timestamp_key_eq(1_000_000, '1970-01-01T00:00:01Z'::TIMESTAMP) int_us,
                        __timestamp_key_eq(NULL::INT, NULL::TIMESTAMP) int_null_us
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ns_date_eq\tns_date_1000x\tdate_oor_ns\tus_str_lit\tus_str_ns_lit\tnull_null\tnull_ns\twrap_null\tlong_us\tlong_ns\tint_us\tint_null_us
                            true\tfalse\tfalse\ttrue\tfalse\ttrue\ttrue\tfalse\ttrue\ttrue\ttrue\ttrue
                            """);

            // Named & indexed bind variables + runtime-const string expression
            bindVariableService.clear();
            bindVariableService.setStr("s_eq", "1970-01-01T00:00:01Z");
            bindVariableService.setVarchar("v_eq", new Utf8String("1970-01-01T00:00:01Z"));
            bindVariableService.setDate("d_eq", 1_000L);
            bindVariableService.setStr("z", "Z");
            bindVariableService.setStr(0, "1970-01-01T00:00:01Z");
            assertQuery("""
                    SELECT
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP, :s_eq) us_bind_s,
                        __timestamp_key_eq('1970-01-01T00:16:40Z'::TIMESTAMP, :s_eq) us_bind_s_1000x,
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP, :v_eq) us_bind_v,
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP_NS, :d_eq) ns_bind_d,
                        __timestamp_key_eq('1970-01-01T00:00:00.001Z'::TIMESTAMP_NS, :d_eq) ns_bind_d_1000x,
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP, concat('1970-01-01T00:00:01', :z)) us_rt_str,
                        __timestamp_key_eq('1970-01-01T00:00:01Z'::TIMESTAMP, $1) us_idx_s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            us_bind_s\tus_bind_s_1000x\tus_bind_v\tns_bind_d\tns_bind_d_1000x\tus_rt_str\tus_idx_s
                            true\tfalse\ttrue\ttrue\tfalse\ttrue\ttrue
                            """);
        });
    }

    @Test
    public void testParallelAsyncFilterWithNonTimestampOperands() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            try (TestWorkerPool pool = new TestWorkerPool(4)) {
                executeWithPool(pool, (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            """
                                    CREATE TABLE p AS (
                                        SELECT
                                            x::INT id,
                                            CASE WHEN x % 2 = 0 THEN '1970-01-01T00:00:01Z'::TIMESTAMP ELSE '1970-01-01T00:16:40Z'::TIMESTAMP END ts_us,
                                            CASE WHEN x % 2 = 0 THEN '1970-01-01T00:00:01Z'::TIMESTAMP_NS ELSE '1970-01-01T00:00:00.001Z'::TIMESTAMP_NS END ts_ns,
                                            '1970-01-01T00:00:01Z'::DATE d,
                                            '1970-01-01T00:00:01Z'::STRING s,
                                            '1970-01-01T00:00:01Z'::VARCHAR v,
                                            '1970-01-01T00:00:01Z'::SYMBOL sym
                                        FROM long_sequence(1000)
                                    )
                                    """,
                            sqlExecutionContext
                    );

                    assertQuery("SELECT count() FROM p WHERE __timestamp_key_eq(ts_us, s)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: __timestamp_key_eq(ts_us, s)")
                            .returns("count\n500\n");
                    assertQuery("SELECT count() FROM p WHERE __timestamp_key_eq(ts_us, v)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: __timestamp_key_eq(ts_us, v)")
                            .returns("count\n500\n");
                    assertQuery("SELECT count() FROM p WHERE __timestamp_key_eq(ts_us, sym)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: __timestamp_key_eq(ts_us, sym)")
                            .returns("count\n500\n");
                    assertQuery("SELECT count() FROM p WHERE __timestamp_key_eq(ts_ns, d)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: __timestamp_key_eq(ts_ns, d)")
                            .returns("count\n500\n");
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setStr("s_bind", "1970-01-01T00:00:01Z");
                    assertQuery("SELECT count() FROM p WHERE __timestamp_key_eq(ts_us, :s_bind)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4")
                            .withBatchPlanContaining("Group By", "Table Scan", "filter: __timestamp_key_eq(ts_us, timestamp_text(:s_bind, TIMESTAMP_NS))")
                            .returns("count\n500\n");
                });
            }
        });
    }

    @Test
    public void testVarcharSliceOperand() throws Exception {
        final String prevInputRoot = inputRoot;
        try {
            assertMemoryLeak(() -> {
                inputRoot = root;
                execute("CREATE TABLE pq_src (id INT, ts_us TIMESTAMP, d DATE, v VARCHAR)");
                execute("""
                        INSERT INTO pq_src VALUES
                            (1, '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z', '1970-01-01T00:00:01Z'),
                            (2, '1970-01-01T00:16:40Z', '1970-01-01T00:16:40Z', '1970-01-01T00:00:01Z')
                        """);

                try (
                        Path path = new Path();
                        PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                        TableReader reader = engine.getReader("pq_src")
                ) {
                    Files.mkdirs(path.of(root).concat("pq_key_eq").slash(), configuration.getMkDirMode());
                    path.of(root).concat("pq_key_eq").concat("input.parquet");
                    PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                    PartitionEncoder.encode(partitionDescriptor, path);
                }

                assertQuery("SELECT id, __timestamp_key_eq(ts_us, v) us_vs, __timestamp_key_eq(d, v) d_vs FROM read_parquet('pq_key_eq/input.parquet') ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tus_vs\td_vs
                                1\ttrue\ttrue
                                2\tfalse\tfalse
                                """);
            });
        } finally {
            inputRoot = prevInputRoot;
        }
    }

    // Rows: equal instants; 1 microsecond or 1 nanosecond apart; NULL next to NULL; NULL next to 1970-01-01
    // and the reverse; 2^61 microseconds next to 0 nanoseconds; 9999-12-31 next to the last TIMESTAMP_NS
    // value; 1 microsecond before 1970 in both units; 9999-12-31 next to -4852116231933723624 nanoseconds
    // (its wrapped 64-bit product); 2^60 microseconds (whose wrapped 64-bit product is LONG_NULL) next
    // to NULL; exact lower and upper TIMESTAMP_NS microsecond boundaries; and 1 microsecond past each
    // boundary paired with its wrapped 64-bit product.
    private static void createTable() throws Exception {
        execute("CREATE TABLE t (id INT, m TIMESTAMP, m2 TIMESTAMP, n TIMESTAMP_NS, n2 TIMESTAMP_NS)");
        execute("""
                INSERT INTO t VALUES
                    (1, 1_000_000::TIMESTAMP, 1_000_000::TIMESTAMP, 1_000_000_000::TIMESTAMP_NS, 1_000_000_000::TIMESTAMP_NS),
                    (2, 1_000_000::TIMESTAMP, 1_000_001::TIMESTAMP, 1_000_000_001::TIMESTAMP_NS, 1_000_000_000::TIMESTAMP_NS),
                    (3, NULL, NULL, NULL, NULL),
                    (4, NULL, 0::TIMESTAMP, 0::TIMESTAMP_NS, NULL),
                    (5, 0::TIMESTAMP, NULL, NULL, 0::TIMESTAMP_NS),
                    (6, 2305843009213693952::TIMESTAMP, 2305843009213693952::TIMESTAMP, 0::TIMESTAMP_NS, 0::TIMESTAMP_NS),
                    (7, '9999-12-31T23:59:59.999999Z', '9999-12-31T23:59:59.999999Z', '2262-04-11T23:47:16.854775807Z', '2262-04-11T23:47:16.854775807Z'),
                    (8, (-1)::TIMESTAMP, (-1)::TIMESTAMP, (-1000)::TIMESTAMP_NS, (-1000)::TIMESTAMP_NS),
                    (9, '9999-12-31T23:59:59.999999Z', 0::TIMESTAMP, (-4852116231933723624)::TIMESTAMP_NS, 1::TIMESTAMP_NS),
                    (10, 1152921504606846976::TIMESTAMP, 1152921504606846976::TIMESTAMP, NULL, NULL),
                    (11, (-9223372036854775)::TIMESTAMP, (-9223372036854775)::TIMESTAMP, (-9223372036854775000)::TIMESTAMP_NS, (-9223372036854775000)::TIMESTAMP_NS),
                    (12, 9223372036854775::TIMESTAMP, 9223372036854775::TIMESTAMP, 9223372036854775000::TIMESTAMP_NS, 9223372036854775000::TIMESTAMP_NS),
                    (13, (-9223372036854776)::TIMESTAMP, (-9223372036854776)::TIMESTAMP, 9223372036854775616::TIMESTAMP_NS, 9223372036854775616::TIMESTAMP_NS),
                    (14, 9223372036854776::TIMESTAMP, 9223372036854776::TIMESTAMP, (-9223372036854775616)::TIMESTAMP_NS, (-9223372036854775616)::TIMESTAMP_NS)
                """);
    }
}
