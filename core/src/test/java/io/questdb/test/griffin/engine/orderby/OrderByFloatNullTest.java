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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

/**
 * NULL in a DOUBLE or FLOAT column, which is NaN, Infinity or -Infinity, sorts below every value on every sort path:
 * the encoded sort and the generated comparator, full sorts, top-K and window functions. NULL values tie with each
 * other.
 */
@RunWith(Parameterized.class)
public class OrderByFloatNullTest extends AbstractCairoTest {
    private static final String[] COLUMNS = {"d", "f"};
    // The second source has no random access and takes the copying sort.
    private static final String[] SOURCES = {"t", "(SELECT * FROM t UNION ALL SELECT * FROM t WHERE false)"};
    // Row i holds id i + 1. Ids 2, 4, 5 and 7 are NULL; the others ascend as 3, 6, 1.
    private static final String[] VALUES = {"5.0", "'Infinity'", "-5.0", "NULL", "'-Infinity'", "0.0", "'NaN'"};
    private final boolean isEncodedSortEnabled;

    public OrderByFloatNullTest(boolean isEncodedSortEnabled) {
        this.isEncodedSortEnabled = isEncodedSortEnabled;
    }

    @Parameterized.Parameters(name = "encodedSort={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{{true}, {false}});
    }

    @Override
    public void setUp() {
        node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, isEncodedSortEnabled);
        super.setUp();
    }

    @Test
    public void testFullSort() throws Exception {
        assertMemoryLeak(() -> {
            for (int firstRow = 0; firstRow < VALUES.length; firstRow++) {
                createTable(firstRow);
                for (String c : COLUMNS) {
                    for (String source : SOURCES) {
                        assertIds("SELECT id FROM " + source + " ORDER BY " + c + ", id", 2, 4, 5, 7, 3, 6, 1);
                        assertIds("SELECT id FROM " + source + " ORDER BY " + c + ", s", 2, 4, 5, 7, 3, 6, 1);
                        assertIds("SELECT id FROM " + source + " ORDER BY " + c + " DESC, id", 1, 6, 3, 2, 4, 5, 7);
                        assertIds("SELECT id FROM " + source + " ORDER BY " + c + " DESC, s", 1, 6, 3, 2, 4, 5, 7);
                        assertIds("SELECT id FROM " + source + " ORDER BY g, " + c + " DESC, id", 6, 2, 4, 1, 3, 5, 7);
                        assertValues(
                                "SELECT " + c + " FROM " + source + " ORDER BY " + c,
                                c, "null", "null", "null", "null", "-5.0", "0.0", "5.0"
                        );
                        assertValues(
                                "SELECT " + c + " FROM " + source + " ORDER BY " + c + " DESC",
                                c, "5.0", "0.0", "-5.0", "null", "null", "null", "null"
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testNegativeLimitOverTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nl (id INT, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO nl VALUES
                    (1, NULL, NULL, '2024-01-01T00'), (2, 1.0, 1.0, '2024-01-01T00'),
                    (3, '-Infinity', '-Infinity', '2024-01-01T00'), (4, 2.0, 2.0, '2024-01-01T01'),
                    (5, NULL, NULL, '2024-01-01T01'), (6, 3.0, 3.0, '2024-01-01T01'),
                    (7, 'Infinity', 'Infinity', '2024-01-01T01')""");
            // The optimiser reverses this sort only when the designated timestamp comes first.
            for (String c : COLUMNS) {
                assertIds("SELECT id FROM (SELECT * FROM nl ORDER BY ts, " + c + ", id LIMIT -5)", 2, 5, 7, 4, 6);
            }
        });
    }

    @Test
    public void testPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTable(0);
            for (String c : COLUMNS) {
                assertQuery("SELECT id, " + c + " FROM t ORDER BY " + c + " DESC LIMIT 3")
                        .noLeakCheck()
                        .withBatchPlanContaining("Top K", "keys: [" + c + " desc]", "limit: 3")
                        .assertsPlanContaining("Async Top K lo: 3", "keys: [" + c + " desc]");
                assertQuery("SELECT id, " + c + " FROM t ORDER BY " + c)
                        .noLeakCheck()
                        .withBatchPlanContaining("Sort", "keys: [" + c + "]")
                        .assertsPlanContaining(isEncodedSortEnabled ? "Encode sort light" : "Sort light");
            }
        });
    }

    @Test
    public void testTopKOverCastParquetColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pq (id INT, d STRING, f STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO pq VALUES
                    (1, '5.0', '5.0', '2024-01-01T00'), (2, NULL, NULL, '2024-01-01T01'), (3, '-5.0', '-5.0', '2024-01-01T02'),
                    (4, '7.0', '7.0', '2024-01-02T00'), (5, NULL, NULL, '2024-01-02T01'), (6, '-7.0', '-7.0', '2024-01-02T02')""");
            drainWalQueue();
            execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE pq ALTER COLUMN d TYPE DOUBLE");
            execute("ALTER TABLE pq ALTER COLUMN f TYPE FLOAT");
            drainWalQueue();
            // Text in Parquet that became a number is read row by row, the other partition in batches.
            for (String c : COLUMNS) {
                assertTopKIds("pq", c, 3, new int[]{2, 5, 6}, 4, new int[]{1, 3, 4, 6});
            }
        });
    }

    @Test
    public void testTopKOverColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ct (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ct VALUES (1, '2024-01-01'), (2, '2024-01-01T01')");
            // Rows 1 and 2 predate the columns, so their frame has no page for d or f.
            execute("ALTER TABLE ct ADD COLUMN d DOUBLE");
            execute("ALTER TABLE ct ADD COLUMN f FLOAT");
            execute("""
                    INSERT INTO ct VALUES
                    (3, '2024-01-02T00', 5.0, 5.0), (4, '2024-01-02T01', 'Infinity', 'Infinity'),
                    (5, '2024-01-02T02', -5.0, -5.0), (6, '2024-01-02T03', '-Infinity', '-Infinity'),
                    (7, '2024-01-02T04', NULL, NULL), (8, '2024-01-02T05', 0.0, 0.0)""");
            for (String c : COLUMNS) {
                assertQuery("SELECT id, " + c + " FROM ct ORDER BY " + c + " LIMIT 6")
                        .noLeakCheck()
                        .withBatchPlanContaining("Top K", "keys: [" + c + "]", "limit: 6")
                        .assertsPlanContaining("Top K lo: 6");
                assertTopKIds("ct", c, 6, new int[]{1, 2, 4, 5, 6, 7}, 3, new int[]{3, 5, 8});
            }
        });
    }

    @Test
    public void testTopN() throws Exception {
        assertMemoryLeak(() -> {
            for (int firstRow = 0; firstRow < VALUES.length; firstRow++) {
                createTable(firstRow);
                for (boolean isParallelTopKEnabled : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelTopKEnabled(isParallelTopKEnabled);
                    for (String c : COLUMNS) {
                        assertValues(
                                "SELECT " + c + " FROM t ORDER BY " + c + " LIMIT 5",
                                c, "null", "null", "null", "null", "-5.0"
                        );
                        assertValues(
                                "SELECT " + c + " FROM t WHERE id > 0 ORDER BY " + c + " LIMIT 5",
                                c, "null", "null", "null", "null", "-5.0"
                        );
                        assertValues(
                                "SELECT " + c + " FROM t ORDER BY " + c + " DESC LIMIT 4",
                                c, "5.0", "0.0", "-5.0", "null"
                        );
                        assertValues(
                                "SELECT " + c + " FROM t ORDER BY " + c + " LIMIT 4, 6",
                                c, "-5.0", "0.0"
                        );
                        assertValues(
                                "SELECT " + c + " FROM t ORDER BY " + c + " LIMIT -3",
                                c, "-5.0", "0.0", "5.0"
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testWindowFunctions() throws Exception {
        assertMemoryLeak(() -> {
            for (int firstRow = 0; firstRow < VALUES.length; firstRow++) {
                createTable(firstRow);
                for (String c : COLUMNS) {
                    // lead() makes the window take a reversed first pass
                    assertQuery(
                            "SELECT id, " +
                                    "row_number() OVER (ORDER BY " + c + ", id) rn, " +
                                    "rank() OVER (ORDER BY " + c + ") rk, " +
                                    "dense_rank() OVER (ORDER BY " + c + ") drk, " +
                                    "percent_rank() OVER (ORDER BY " + c + ") prk, " +
                                    "cume_dist() OVER (ORDER BY " + c + ") cd, " +
                                    "lead(id) OVER (ORDER BY " + c + ", id) nxt, " +
                                    "row_number() OVER (ORDER BY " + c + " DESC, id) rn_desc, " +
                                    "rank() OVER (ORDER BY " + c + " DESC) rk_desc, " +
                                    "first_value(" + c + ") OVER (ORDER BY " + c + " DESC, id) fv " +
                                    "FROM t ORDER BY id"
                    )
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    id\trn\trk\tdrk\tprk\tcd\tnxt\trn_desc\trk_desc\tfv
                                    1\t7\t7\t4\t1.0\t1.0\tnull\t1\t1\t5.0
                                    2\t1\t1\t1\t0.0\t0.5714285714285714\t4\t4\t4\t5.0
                                    3\t5\t5\t2\t0.6666666666666666\t0.7142857142857143\t6\t3\t3\t5.0
                                    4\t2\t1\t1\t0.0\t0.5714285714285714\t5\t5\t4\t5.0
                                    5\t3\t1\t1\t0.0\t0.5714285714285714\t7\t6\t4\t5.0
                                    6\t6\t6\t3\t0.8333333333333334\t0.8571428571428571\t1\t2\t2\t5.0
                                    7\t4\t1\t1\t0.0\t0.5714285714285714\t3\t7\t4\t5.0
                                    """);
                }
            }
        });
    }

    private void assertIds(String query, int... ids) throws Exception {
        final StringSink expected = new StringSink();
        expected.put("id\n");
        for (int id : ids) {
            expected.put(id).put('\n');
        }
        assertQuery(query).noLeakCheck().inferRandomAccess().sizeMayVary().returns(expected);
    }

    // Runs top-K over the table both without a filter and with one, which takes the filtered batch path. The outer
    // sort hides the order among ties, which parallel top-K does not promise.
    private void assertTopKIds(String table, String c, int ascLimit, int[] ascIds, int descLimit, int[] descIds) throws Exception {
        for (String where : new String[]{"", " WHERE id > 0"}) {
            final String inner = "SELECT id, " + c + " FROM " + table + where + " ORDER BY " + c;
            assertIds("SELECT id FROM (" + inner + " LIMIT " + ascLimit + ") ORDER BY id", ascIds);
            assertIds("SELECT id FROM (" + inner + " DESC LIMIT " + descLimit + ") ORDER BY id", descIds);
        }
    }

    private void assertValues(String query, String column, String... values) throws Exception {
        final StringSink expected = new StringSink();
        expected.put(column).put('\n');
        for (String value : values) {
            expected.put(value).put('\n');
        }
        assertQuery(query).noLeakCheck().inferRandomAccess().sizeMayVary().returns(expected);
    }

    // Starts the insert at a given row, so that NULLs arrive first, last and in between.
    private void createTable(int firstRow) throws Exception {
        execute("DROP TABLE IF EXISTS t");
        execute("CREATE TABLE t (id INT, g INT, s VARCHAR, d DOUBLE, f FLOAT)");
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO t VALUES ");
        for (int i = 0; i < VALUES.length; i++) {
            final int row = (firstRow + i) % VALUES.length;
            final int id = row + 1;
            sql.put(i > 0 ? ", (" : "(").put(id).put(", ").put(id % 2).put(", 's").put(id).put("', ")
                    .put(VALUES[row]).put(", ").put(VALUES[row]).put(')');
        }
        execute(sql);
        // An infinity must be stored as one. 'Infinity'::DOUBLE folds to NaN; the bare string does not.
        assertIds("SELECT id FROM t WHERE d > 100 OR d < -100 ORDER BY id", 2, 5);
        assertIds("SELECT id FROM t WHERE f > 100 OR f < -100 ORDER BY id", 2, 5);
    }
}
