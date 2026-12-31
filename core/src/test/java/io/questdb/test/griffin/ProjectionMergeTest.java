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

import io.questdb.griffin.QueryEngine;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;

/**
 * The batch engine computes the values of projections that follow each other in one projection.
 */
public class ProjectionMergeTest extends AbstractBatchPlanTest {
    private static final Integer[][] DIM = {
            {0, 10}, {1, 20}, {1, 30}, {1, 30}, {2, null}, {3, 4}, {null, 5}, {8, 7}, {9, 1}
    };
    private static final int MAX_TAG_P = 5;
    private static final String SUBQUERY = "(SELECT max(p) FROM tag)";

    @Test
    public void testLimitBetweenProjections() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            for (boolean isComparison : new boolean[]{false, true}) {
                final String value = isComparison ? "v > " + SUBQUERY : "v + 1";
                // Uncorrelated scalar subquery lifting inserts a Cross Join between the inner and outer projections.
                final int expectedProjections = isComparison ? 2 : 1;
                assertProjections(expectedProjections, "SELECT k, " + value + " c FROM (SELECT g k, i v, id FROM fact ORDER BY id LIMIT 5)", expectedSlice(1, 5, isComparison, false));
                assertProjections(expectedProjections, "SELECT k, " + value + " c FROM (SELECT g k, i v FROM fact LIMIT 5)", expectedSlice(1, 5, isComparison, false));
                assertProjections(expectedProjections, "SELECT k, " + value + " c FROM (SELECT * FROM (SELECT g k, i v FROM fact LIMIT 9) LIMIT 2, 6)", expectedSlice(3, 6, isComparison, false));
                assertProjections(expectedProjections, "SELECT k, " + value + " c FROM (SELECT g k, i v FROM fact LIMIT -5)", expectedSlice(296, 300, isComparison, false));
            }
            // the LIMIT decides which rows compute a value that no row after it needs
            assertProjections(2, "SELECT k, v + 1 c FROM (SELECT g k, i * 2 v FROM fact LIMIT 5)", expectedSlice(1, 5, false, true));
        });
    }

    @Test
    public void testSubqueryOverProjection() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // Uncorrelated scalar subquery lifting places a Cross Join between the inner and outer projections.
            assertProjections(2, "SELECT k, v > " + SUBQUERY + " c FROM (SELECT g k, i v FROM fact WHERE id > 7)", expectedProjectionRows(8, 300, false));
            assertProjections(2, "SELECT k, w, v > " + SUBQUERY + " c FROM (SELECT g k, i v, i + 1 w FROM fact)", expectedProjectionRows(1, 300, true));
            assertProjections(0, "SELECT k, max(CASE WHEN v > " + SUBQUERY + " THEN v END) m FROM (SELECT g k, i v FROM fact WHERE id > 7) GROUP BY k", """
                    k\tm
                    0\t16
                    1\t16
                    2\t16
                    """);
            // the other projections compute the join key and bridge the two lifted scalar-subquery Cross Joins
            for (String join : new String[]{"JOIN", "LEFT JOIN", "FULL JOIN"}) {
                assertProjections(
                        3,
                        "SELECT f.id > " + SUBQUERY + " c, d.w FROM fact f " + join + " dim d ON d.k = f.k + 1 WHERE f.i + coalesce(d.w, 0) > " + SUBQUERY,
                        expectedJoinRows(join)
                );
            }
        });
    }

    /**
     * Asserts that the plan computes columns in that many places, and the rows.
     */
    private static void assertProjections(int count, String sql, String expected) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        Assert.assertEquals(sql + '\n' + plan, count, plan.split(" - columns: |\n +columns: ", -1).length - 1);
        TestUtils.assertEquals(sql, sorted(expected), sorted(batchRows(sql)));
    }

    private static String expectedJoinRows(String join) {
        final StringBuilder sb = new StringBuilder("c\tw\n");
        final boolean isLeftPreserved = !"JOIN".equals(join);
        for (int x = 1; x <= 300; x++) {
            final Integer fk = x % 11 == 0 ? null : x % 7;
            final Integer fkPlus1 = fk == null ? null : fk + 1;
            final Integer fi = x % 4 == 0 ? null : x * 7 % 23 - 6;
            boolean matched = false;
            for (Integer[] dimRow : DIM) {
                if (Objects.equals(dimRow[0], fkPlus1)) {
                    matched = true;
                    final int wVal = dimRow[1] == null ? 0 : dimRow[1];
                    if (fi != null && fi + wVal > MAX_TAG_P) {
                        sb.append(x > MAX_TAG_P).append('\t').append(dimRow[1] == null ? "null" : dimRow[1]).append('\n');
                    }
                }
            }
            if (!matched && isLeftPreserved && fi != null && fi > MAX_TAG_P) {
                sb.append(x > MAX_TAG_P).append("\tnull\n");
            }
        }
        return sb.toString();
    }

    private static String expectedProjectionRows(int fromX, int toX, boolean withW) {
        final StringBuilder sb = new StringBuilder(withW ? "k\tw\tc\n" : "k\tc\n");
        for (int x = fromX; x <= toX; x++) {
            final int g = x % 3;
            final Integer v = x % 4 == 0 ? null : x * 7 % 23 - 6;
            sb.append(g).append('\t');
            if (withW) {
                sb.append(v == null ? "null" : v + 1).append('\t');
            }
            sb.append(v != null && v > MAX_TAG_P).append('\n');
        }
        return sb.toString();
    }

    private static String expectedSlice(int fromX, int toX, boolean isComparison, boolean isDoubled) {
        final StringBuilder sb = new StringBuilder("k\tc\n");
        for (int x = fromX; x <= toX; x++) {
            final int g = x % 3;
            final Integer v = x % 4 == 0 ? null : x * 7 % 23 - 6;
            sb.append(g).append('\t');
            if (isComparison) {
                sb.append(v != null && v > MAX_TAG_P);
            } else if (v == null) {
                sb.append("null");
            } else {
                sb.append((isDoubled ? v * 2 : v) + 1);
            }
            sb.append('\n');
        }
        return sb.toString();
    }
}
