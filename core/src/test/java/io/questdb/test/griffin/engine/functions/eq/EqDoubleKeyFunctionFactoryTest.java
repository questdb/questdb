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

import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableWriter;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

// __double_key_eq(a, b) compares two FLOAT or two DOUBLE values as a join key does, by their bits: NULL equals NULL,
// while 0.0 does not equal -0.0, nor does a value equal one within the tolerance of =.
public class EqDoubleKeyFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT id, __double_key_eq(a, b) dd, __double_key_eq(b, a) rd, a = b eq, __double_key_eq(f, g) ff, __double_key_eq(g, f) rf FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tdd\trd\teq\tff\trf
                            1\ttrue\ttrue\ttrue\ttrue\ttrue
                            2\tfalse\tfalse\tfalse\tfalse\tfalse
                            3\ttrue\ttrue\ttrue\ttrue\ttrue
                            4\tfalse\tfalse\tfalse\tfalse\tfalse
                            5\tfalse\tfalse\ttrue\tfalse\tfalse
                            6\tfalse\tfalse\ttrue\tfalse\tfalse
                            7\ttrue\ttrue\ttrue\ttrue\ttrue
                            8\tfalse\tfalse\tfalse\tfalse\tfalse
                            9\ttrue\ttrue\ttrue\ttrue\ttrue
                            """);
        });
    }

    @Test
    public void testConstantsAndBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            // the pairs of rows 1, 2, 3, 4, 5 and 6 of testColumns(), folded to constants
            assertQuery("""
                    SELECT
                        __double_key_eq(1.5, 1.5) a,
                        __double_key_eq(1.5, -1.5) b,
                        __double_key_eq(NULL::DOUBLE, NULL::DOUBLE) c,
                        __double_key_eq(NULL::DOUBLE, 0.0) d,
                        __double_key_eq(0.0, -0.0) e,
                        __double_key_eq(0.3, 0.1 + 0.2) f
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc\td\te\tf
                            true\tfalse\ttrue\tfalse\tfalse\tfalse
                            """);
            createTable();
            bindVariableService.clear();
            bindVariableService.setDouble("d", 1.5);
            bindVariableService.setFloat("f", Float.NaN);
            assertQuery("SELECT id, __double_key_eq(:d, b) d, __double_key_eq(f, :f) f FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\td\tf
                            1\ttrue\tfalse
                            2\tfalse\tfalse
                            3\tfalse\ttrue
                            4\tfalse\ttrue
                            5\tfalse\tfalse
                            6\tfalse\tfalse
                            7\tfalse\tfalse
                            8\tfalse\tfalse
                            9\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT id FROM t WHERE __double_key_eq(a, b)")
                    .noLeakCheck()
                    .withBatchPlanContaining("Table Scan", "filter: __double_key_eq(a, b)")
                    .withPlanContaining("Async JIT Filter workers: 1", "filter: __double_key_eq(a,b)")
                    .returns("""
                            id
                            1
                            3
                            7
                            9
                            """);
        });
    }

    @Test
    public void testFloatNaNsDifferingInTheQuietBit() throws Exception {
        // A FLOAT join key compares the four bytes of the column, and widening a signaling NaN to DOUBLE sets its
        // quiet bit, so two FLOATs compare by their own bits; a FLOAT and a DOUBLE compare as DOUBLEs.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (id INT, f FLOAT, g FLOAT, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            final float signaling = Float.intBitsToFloat(0x7f80_0001);
            final float quiet = Float.intBitsToFloat(0x7fc0_0001);
            final float[][] rows = {
                    {signaling, quiet},
                    {signaling, signaling},
                    {quiet, quiet},
                    {quiet, Float.NaN},
            };
            try (TableWriter writer = getWriter("n")) {
                for (int i = 0; i < rows.length; i++) {
                    final TableWriter.Row row = writer.newRow(i);
                    row.putInt(0, i + 1);
                    row.putFloat(1, rows[i][0]);
                    row.putFloat(2, rows[i][1]);
                    row.putDouble(3, rows[i][1]);
                    row.append();
                }
                writer.commit();
            }
            final String expected = """
                    id\tff\tgf\tfd
                    1\tfalse\tfalse\ttrue
                    2\ttrue\ttrue\ttrue
                    3\ttrue\ttrue\ttrue
                    4\tfalse\tfalse\tfalse
                    """;
            assertQuery("SELECT id, __double_key_eq(f, g) ff, __double_key_eq(g, f) gf, __double_key_eq(f, d) fd FROM n")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                sqlExecutionContext.setJitMode(mode);
                assertQuery("SELECT id FROM n WHERE __double_key_eq(f, g)")
                        .noLeakCheck()
                        .withBatchPlanContaining("Table Scan", "filter: __double_key_eq(f, g)")
                        .withPlanContaining(mode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter")
                        .returns("""
                                id
                                2
                                3
                                """);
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
                    -- = treats 0.0 and -0.0 as equal, and so it does values 1e-10 apart
                    (5, 0.0, -0.0, 0.0, -0.0),
                    (6, 0.3, 0.1 + 0.2, 0.0, 1e-12),
                    -- the smallest positive value, the largest one and its neighbour
                    (7, 4.9E-324, 4.9E-324, 1.401298464324817E-45, 1.401298464324817E-45),
                    (8, 1.7976931348623157E308, 1.7976931348623155E308, 3.4028234663852886E38, 3.4028232635611926E38),
                    (9, 1.7976931348623157E308, 1.7976931348623157E308, 3.4028234663852886E38, 3.4028234663852886E38)
                """);
    }
}
