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
import org.junit.Assert;
import org.junit.Test;

/**
 * The batch engine computes the values of projections that follow each other in one projection. The LEGACY engine is the
 * reference of the rows.
 */
public class ProjectionMergeTest extends AbstractBatchPlanTest {
    private static final String SUBQUERY = "(SELECT max(p) FROM tag)";

    @Test
    public void testLimitBetweenProjections() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            for (String value : new String[]{"v + 1", "v > " + SUBQUERY}) {
                assertProjections(1, "SELECT k, " + value + " c FROM (SELECT g k, i v, id FROM fact ORDER BY id LIMIT 5)");
                assertProjections(1, "SELECT k, " + value + " c FROM (SELECT g k, i v FROM fact LIMIT 5)");
                assertProjections(1, "SELECT k, " + value + " c FROM (SELECT * FROM (SELECT g k, i v FROM fact LIMIT 9) LIMIT 2, 6)");
                assertProjections(1, "SELECT k, " + value + " c FROM (SELECT g k, i v FROM fact LIMIT -5)");
            }
            // the LIMIT decides which rows compute a value that no row after it needs
            assertProjections(2, "SELECT k, v + 1 c FROM (SELECT g k, i * 2 v FROM fact LIMIT 5)");
        });
    }

    @Test
    public void testSubqueryOverProjection() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            assertProjections(1, "SELECT k, v > " + SUBQUERY + " c FROM (SELECT g k, i v FROM fact WHERE id > 7)");
            assertProjections(1, "SELECT k, w, v > " + SUBQUERY + " c FROM (SELECT g k, i v, i + 1 w FROM fact)");
            assertProjections(0, "SELECT k, max(CASE WHEN v > " + SUBQUERY + " THEN v END) m FROM (SELECT g k, i v FROM fact WHERE id > 7) GROUP BY k");
            // the other projection computes the key of the join
            for (String join : new String[]{"JOIN", "LEFT JOIN", "FULL JOIN"}) {
                assertProjections(2, "SELECT f.id > " + SUBQUERY + " c, d.w FROM fact f " + join + " dim d ON d.k = f.k + 1 WHERE f.i + coalesce(d.w, 0) > " + SUBQUERY);
            }
        });
    }

    /**
     * Asserts that the plan computes columns in that many places, and the rows.
     */
    private static void assertProjections(int count, String sql) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        Assert.assertEquals(sql + '\n' + plan, count, plan.split(" - columns: |\n +columns: ", -1).length - 1);
        Assert.assertEquals(sql, sorted(rows(QueryEngine.LEGACY, sql)), sorted(rows(QueryEngine.BATCH, sql)));
    }
}
