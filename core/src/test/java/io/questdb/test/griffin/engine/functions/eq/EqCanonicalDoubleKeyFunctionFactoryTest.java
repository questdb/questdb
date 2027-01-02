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

import io.questdb.cairo.TableWriter;
import io.questdb.griffin.QueryEngine;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

// __canonical_double_key_eq(a, b) compares two FLOAT or two DOUBLE values as a batch-engine join key does:
// -0.0 equals +0.0, all NaN bit patterns equal each other (NULL equals NULL), and distinct non-zero finite
// values differ even when within the epsilon tolerance of =.
public class EqCanonicalDoubleKeyFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine engine : QueryEngine.values()) {
                    sqlExecutionContext.setQueryEngine(engine);
                    assertQuery("SELECT id, __canonical_double_key_eq(a, b) dd, __canonical_double_key_eq(b, a) rd, a = b eq, __canonical_double_key_eq(f, g) ff, __canonical_double_key_eq(g, f) rf FROM t")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .expectSize()
                            .returns("""
                                    id\tdd\trd\teq\tff\trf
                                    1\ttrue\ttrue\ttrue\ttrue\ttrue
                                    2\tfalse\tfalse\tfalse\tfalse\tfalse
                                    3\ttrue\ttrue\ttrue\ttrue\ttrue
                                    4\tfalse\tfalse\tfalse\tfalse\tfalse
                                    5\ttrue\ttrue\ttrue\ttrue\ttrue
                                    6\tfalse\tfalse\ttrue\tfalse\tfalse
                                    7\ttrue\ttrue\ttrue\ttrue\ttrue
                                    8\tfalse\tfalse\tfalse\tfalse\tfalse
                                    9\ttrue\ttrue\ttrue\ttrue\ttrue
                                    """);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testConstantsAndBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT
                        __canonical_double_key_eq(1.5, 1.5) a,
                        __canonical_double_key_eq(1.5, -1.5) b,
                        __canonical_double_key_eq(NULL::DOUBLE, NULL::DOUBLE) c,
                        __canonical_double_key_eq(NULL::DOUBLE, 0.0) d,
                        __canonical_double_key_eq(0.0, -0.0) e,
                        __canonical_double_key_eq(0.3, 0.1 + 0.2) f
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc\td\te\tf
                            true\tfalse\ttrue\tfalse\ttrue\tfalse
                            """);
            createTable();
            bindVariableService.clear();
            bindVariableService.setDouble("d", 1.5);
            bindVariableService.setFloat("f", Float.NaN);
            bindVariableService.setDouble("z", -0.0);
            assertQuery("SELECT id, __canonical_double_key_eq(:d, b) d, __canonical_double_key_eq(f, :f) f, __canonical_double_key_eq(a, :z) z FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\td\tf\tz
                            1\ttrue\tfalse\tfalse
                            2\tfalse\tfalse\tfalse
                            3\tfalse\ttrue\tfalse
                            4\tfalse\ttrue\tfalse
                            5\tfalse\tfalse\ttrue
                            6\tfalse\tfalse\tfalse
                            7\tfalse\tfalse\tfalse
                            8\tfalse\tfalse\tfalse
                            9\tfalse\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testFilterAndNegation() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT id FROM t WHERE __canonical_double_key_eq(a, b)")
                    .noLeakCheck()
                    .withBatchPlanContaining("Table Scan", "filter: __canonical_double_key_eq(a, b)")
                    .returns("""
                            id
                            1
                            3
                            5
                            7
                            9
                            """);
            assertQuery("SELECT id FROM t WHERE NOT __canonical_double_key_eq(a, b)")
                    .noLeakCheck()
                    .returns("""
                            id
                            2
                            4
                            6
                            8
                            """);
        });
    }

    @Test
    public void testAllNaNsAndSignedZerosAndInfinities() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (id INT, f FLOAT, g FLOAT, d DOUBLE, e DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            final float fSig = Float.intBitsToFloat(0x7f80_0001);
            final float fQuiet = Float.intBitsToFloat(0x7fc0_0001);
            final float fNegNan = Float.intBitsToFloat(0xffc0_0000);
            final double dSig = Double.longBitsToDouble(0x7ff0_0000_0000_0001L);
            final double dQuiet = Double.longBitsToDouble(0x7ff8_0000_0000_0001L);
            final double dNegNan = Double.longBitsToDouble(0xfff8_0000_0000_0000L);
            final float[][] fRows = {
                    {fSig, fQuiet},
                    {fNegNan, Float.NaN},
                    {0.0f, -0.0f},
                    {Float.POSITIVE_INFINITY, Float.POSITIVE_INFINITY},
                    {Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY},
                    {fNegNan, 0.0f},
            };
            final double[][] dRows = {
                    {dSig, dQuiet},
                    {dNegNan, Double.NaN},
                    {0.0, -0.0},
                    {Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY},
                    {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY},
                    {dNegNan, 0.0},
            };
            try (TableWriter writer = getWriter("n")) {
                for (int i = 0; i < fRows.length; i++) {
                    final TableWriter.Row row = writer.newRow(i);
                    row.putInt(0, i + 1);
                    row.putFloat(1, fRows[i][0]);
                    row.putFloat(2, fRows[i][1]);
                    row.putDouble(3, dRows[i][0]);
                    row.putDouble(4, dRows[i][1]);
                    row.append();
                }
                writer.commit();
            }
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine engine : QueryEngine.values()) {
                    sqlExecutionContext.setQueryEngine(engine);
                    assertQuery("SELECT id, __canonical_double_key_eq(f, g) ff, __canonical_double_key_eq(d, e) dd, __canonical_double_key_eq(f, e) fd FROM n")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .expectSize()
                            .returns("""
                                    id\tff\tdd\tfd
                                    1\ttrue\ttrue\ttrue
                                    2\ttrue\ttrue\ttrue
                                    3\ttrue\ttrue\ttrue
                                    4\ttrue\ttrue\ttrue
                                    5\tfalse\tfalse\tfalse
                                    6\tfalse\tfalse\tfalse
                                    """);
                    assertQuery("SELECT id FROM n WHERE __canonical_double_key_eq(f, g) AND __canonical_double_key_eq(d, e)")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .returns("""
                                    id
                                    1
                                    2
                                    3
                                    4
                                    """);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private void createTable() throws Exception {
        execute("CREATE TABLE t (id INT, a DOUBLE, b DOUBLE, f FLOAT, g FLOAT)");
        execute("""
                INSERT INTO t VALUES
                    (1, 1.5, 1.5, 1.5, 1.5),
                    (2, 1.5, -1.5, 1.5, -1.5),
                    (3, NULL, NULL, NULL, NULL),
                    (4, NULL, 0.0, NULL, 0.0),
                    -- -0.0 equals +0.0 canonically, while values within the tolerance of = still differ
                    (5, 0.0, -0.0, 0.0, -0.0),
                    (6, 0.3, 0.1 + 0.2, 0.0, 1e-12),
                    -- the smallest positive value, the largest one and its neighbour
                    (7, 4.9E-324, 4.9E-324, 1.401298464324817E-45, 1.401298464324817E-45),
                    (8, 1.7976931348623157E308, 1.7976931348623155E308, 3.4028234663852886E38, 3.4028232635611926E38),
                    (9, 1.7976931348623157E308, 1.7976931348623157E308, 3.4028234663852886E38, 3.4028234663852886E38)
                """);
    }
}
