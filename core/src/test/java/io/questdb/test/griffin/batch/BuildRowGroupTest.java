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

import io.questdb.Metrics;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * A GROUP BY above a hash join groups by the row of the build where its keys are columns of the build, those of the join
 * among them, or of other builds whose rows that row tells, and no two rows of a build have the same join keys.
 * A same-engine key-grouped baseline and independent plain-Java reference models verify the rows.
 * EXPLAIN tells whether an execution may group by the row, and EXPLAIN ANALYZE whether it did.
 */
public class BuildRowGroupTest extends AbstractCairoTest {
    private static final String BY_KEYS = "grouped by: keys";
    private static final String BY_ROW = "grouped by: build row";
    private static final Pattern GROUP_BY_CLAUSE = Pattern.compile("(GROUP BY\\s+(?!ROLLUP\\b)[^)]+?)(?=\\s+(?:HAVING|ORDER BY|LIMIT)\\b|\\)|$)");
    private static final String PLANNED = "groups: by build row where join keys are unique";
    private static final String PLANNED_FAR_APART = PLANNED + " and far apart";

    @Test
    public void testBuildsThatNumberNoRows() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // two rows of a key
            assertWayWithExpected(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN twice d ON f.did = d.id GROUP BY d.id, d.name",
                    expectedJoinTwice("JOIN"), compiler, context);
            assertWayWithExpected(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f LEFT JOIN twice d ON f.did = d.id GROUP BY d.id, d.name",
                    expectedJoinTwice("LEFT JOIN"), compiler, context);
            assertWayWithExpected(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f RIGHT JOIN twice d ON f.did = d.id GROUP BY d.id, d.name",
                    expectedJoinTwice("RIGHT JOIN"), compiler, context);
            // the row with a NULL key and the rows without a match may have the same values
            assertWayWithExpected(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f LEFT JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name",
                    expectedJoinNulls("LEFT JOIN"), compiler, context);
            assertWayWithExpected(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f FULL JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name",
                    expectedJoinNulls("FULL JOIN"), compiler, context);
            // which an INNER and a RIGHT join do not have
            assertWayWithExpected(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name",
                    expectedJoinNulls("JOIN"), compiler, context);
            assertWayWithExpected(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f RIGHT JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name",
                    expectedJoinNulls("RIGHT JOIN"), compiler, context);
        });
    }

    @Test
    public void testChangedDataChangesTheWay() throws Exception {
        assertOnWorkers((compiler, context) -> {
            assertChangingWay("SELECT d.id, d.name, count(*) c, sum(f.v) s FROM f JOIN g d ON f.did = d.id GROUP BY d.id, d.name", 0, compiler, context);
            assertChangingWay("SELECT d.id, d.name, g.name n, count(*) c, sum(f.v) s FROM f JOIN d ON f.did = d.id LEFT JOIN g ON d.id = g.id GROUP BY d.id, d.name, g.name", 1, compiler, context);
            assertChangingWay("SELECT d.id, e.name, count(*) c, sum(f.v) s FROM f JOIN d ON f.did = d.id LEFT JOIN g ON d.id = g.id LEFT JOIN e ON g.z = e.id GROUP BY d.id, e.name", 2, compiler, context);
        });
    }

    @Test
    public void testComputedKeys() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // the GROUP BY has the value that the join compares
            assertWayWithExpected(BY_ROW, "SELECT d.far * 2 k, sum(f.v) s FROM f JOIN d ON f.far = d.far * 2 GROUP BY k",
                    expectedFarTimes2(), compiler, context);
            assertWay(BY_ROW, "SELECT f.did + 1 k, d.name, sum(f.v) s FROM f JOIN d ON f.did + 1 = d.id GROUP BY k, d.name", compiler, context);
            assertWay(BY_ROW, "SELECT k + 1_000_003 k, sum(x) s FROM (SELECT f.far k, f.v * 2 x FROM f JOIN d ON f.far + 1_000_003 = d.far) GROUP BY 1", compiler, context);
            assertWay(BY_ROW, "SELECT k, n, sum(x) s, max(x) m FROM (SELECT d.id * 2 k, d.name n, f.v + d.id x FROM f JOIN d ON f.did = d.id * 2) GROUP BY k, n", compiler, context);
            // the input computes the same value, another one each time, or one that fails for a divisor 0
            final String step = " k, sum(f.v) s, count(d.r) a, count(d.q::INT) b, count(d.t) c FROM f JOIN (SELECT id, z, p, z % 3 + 1 r, rnd_int(0, 5, 0) < 9 q, p % (z + 1) t FROM d) d ON f.did = d.id GROUP BY d.id, k";
            assertWay(BY_ROW, "SELECT d.id, d.z % 3 + 1" + step, compiler, context);
            assertUnplanned("SELECT d.id, rnd_int(0, 5, 0) < 9" + step, compiler, context);
            assertUnplanned("SELECT d.id, d.p % (d.z + 1)" + step, compiler, context);
            // it has the columns that the value is computed from
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id * 2 GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, d.z, sum(f.v) s FROM f JOIN d ON f.did = d.id + d.z * 1_000 GROUP BY d.id, d.z", compiler, context);
            assertWay(BY_KEYS, "SELECT d.id, sum(f.v) s FROM f JOIN d ON f.did = d.id / 2 GROUP BY d.id", compiler, context);
            // of an input that names its columns itself
            final String named = " s FROM f JOIN (SELECT id x, name y, z FROM d) d ON f.did = d.x * 2 GROUP BY k, d.y";
            assertWay(BY_ROW, "SELECT d.x k, d.y, sum(f.v)" + named, compiler, context);
            assertWay(BY_ROW, "SELECT d.x * 2 k, d.y, sum(f.v)" + named, compiler, context);
            assertUnplanned("SELECT d.z k, d.y, sum(f.v)" + named, compiler, context);
            assertWay(BY_ROW, "SELECT d.i, sum(f.v) s FROM f JOIN (SELECT id i, id * 2 x FROM d) d ON f.did = d.x GROUP BY d.i", compiler, context);
            assertUnplanned("SELECT d.id, sum(f.v) s FROM f JOIN d ON f.did = d.id + d.z * 1_000 GROUP BY d.id", compiler, context);
            // from equal columns it computes another value each time
            assertUnplanned("SELECT d.id, sum(f.v) s FROM f JOIN (SELECT id, CASE WHEN rnd_int(0, 5, 0) < 9 THEN id END k FROM twice) d ON f.did = d.k GROUP BY d.id", compiler, context);
            assertUnplanned("SELECT d.id * 3 k, sum(f.v) s FROM f JOIN d ON f.did = d.id * 2 GROUP BY k", compiler, context);
            // the input and the GROUP BY compute a SYMBOL with a dictionary each
            for (String symbol : new String[]{"d.name::SYMBOL", "(d.name || 'x')::SYMBOL"}) {
                final String input = "f JOIN (SELECT id, name, " + symbol + " q FROM d) d ON f.did = d.id";
                assertUnplanned("SELECT d.id, " + symbol + " k, sum(f.v) s, count(d.q) c FROM " + input + " GROUP BY d.id, k", compiler, context);
                assertUnplanned("SELECT k, i, sum(v) s, count(q) c FROM (SELECT d.id i, " + symbol + " k, f.v, d.q FROM " + input + ") GROUP BY i, k", compiler, context);
                assertWay(BY_ROW, "SELECT d.id, d.q, sum(f.v) s FROM " + input + " GROUP BY d.id, d.q", compiler, context);
            }
            // the value is not NULL where the column is, so a row may have the keys of those without a match
            for (String join : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                assertUnplanned("SELECT d.id, sum(f.v) s FROM f " + join + " nulls d ON f.did = coalesce(d.id, 5) GROUP BY d.id", compiler, context);
                assertUnplanned("SELECT coalesce(d.id, 5) k, sum(f.v) s FROM f " + join + " nulls d ON f.did = coalesce(d.id, 5) GROUP BY k", compiler, context);
            }
            for (String join : new String[]{"RIGHT JOIN", "FULL JOIN"}) {
                assertUnplanned("SELECT d.id, sum(f.v) s FROM nulls d " + join + " f ON f.did = coalesce(d.id, 5) GROUP BY d.id", compiler, context);
                assertUnplanned("SELECT coalesce(d.id, 5) k, sum(f.v) s FROM nulls d " + join + " f ON f.did = coalesce(d.id, 5) GROUP BY k", compiler, context);
            }
            assertWayWithExpected(BY_ROW, "SELECT d.id, sum(f.v) s FROM f JOIN nulls d ON f.did = coalesce(d.id, 5) GROUP BY d.id",
                    expectedCoalesceNulls(false), compiler, context);
            assertWayWithExpected(BY_ROW, "SELECT d.id, sum(f.v) s FROM f RIGHT JOIN nulls d ON f.did = coalesce(d.id, 5) GROUP BY d.id",
                    expectedCoalesceNulls(true), compiler, context);
        });
    }

    @Test
    public void testEveryJoinKind() throws Exception {
        assertOnWorkers((compiler, context) -> {
            for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                final String from = " FROM f " + join + " d ON f.did = d.id ";
                assertWayWithExpected(BY_ROW, "SELECT d.id, d.name, count(*) c, count(f.v) n, sum(f.v) s, min(f.v) lo, max(f.w) hi" + from + "GROUP BY d.id, d.name",
                        expectedEveryJoinStats(join), compiler, context);
                assertWay(BY_ROW, "SELECT d.name, d.id, d.s, d.p, d.e, count_distinct(f.z) n, avg(f.w) a" + from + "GROUP BY d.name, d.id, d.s, d.p, d.e", compiler, context);
                // the aggregates read keys and other columns of the build too
                assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v + d.id) s, max(d.name) m, sum(d.z) z" + from + "GROUP BY d.id, d.name", compiler, context);
                // rows of the build without a match, and an input without rows
                assertWay(BY_ROW, "SELECT d.id, d.name, count(f.v) c FROM (SELECT * FROM f WHERE v < 40) f " + join + " d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
                assertExpectedRows("SELECT d.id, d.name, count(f.v) c FROM f " + join + " (SELECT * FROM d WHERE id < 0) d ON f.did = d.id GROUP BY d.id, d.name",
                        expectedEmptyD(join), compiler, context);
                assertExpectedRows("SELECT d.id, d.name, count(f.v) c FROM (SELECT * FROM f WHERE v < 0) f " + join + " d ON f.did = d.id GROUP BY d.id, d.name",
                        expectedEmptyF(join), compiler, context);
            }
            // the join chooses the input that it builds
            assertExpectedRows("SELECT d.id, d.name, count(f.v) c FROM d LEFT JOIN f ON f.did = d.id GROUP BY d.id, d.name",
                    expectedDLeftJoinF(false), compiler, context);
            assertExpectedRows("SELECT d.id, d.name, count(f.v) c FROM (SELECT * FROM d WHERE z = 1) d LEFT JOIN f ON f.did = d.id GROUP BY d.id, d.name",
                    expectedDLeftJoinF(true), compiler, context);
        });
    }

    @Test
    public void testKeysThatAreNoRow() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // without the key of the join, or with a column of the probing input
            assertUnplanned("SELECT d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.name", compiler, context);
            assertUnplanned("SELECT d.id, f.z, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, f.z", compiler, context);
            // the rows of a LEFT join have the key of the probing input where nothing matches
            assertUnplannedWithExpected("SELECT f.did, sum(f.v) s FROM f LEFT JOIN d ON f.did = d.id GROUP BY f.did",
                    expectedFDidLeftJoinD(), compiler, context);
            // a computed key
            assertUnplanned("SELECT d.id, upper(d.name) n, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, n", compiler, context);
            // the probing side has equal values of another type, and other symbol keys
            assertUnplanned("SELECT f.name, sum(f.v) s FROM f JOIN texts d ON f.name = d.t GROUP BY f.name", compiler, context);
            assertUnplanned("SELECT f.s, sum(f.v) t FROM f JOIN syms d ON f.s = d.s GROUP BY f.s", compiler, context);
            // values that compare equal and group apart
            assertExpectedRows("SELECT f.w, sum(f.v) t FROM f JOIN zeros d ON f.w = d.w GROUP BY f.w",
                    expectedZeros(), compiler, context);
            assertExpectedRows("SELECT d.w, sum(f.v) t FROM f JOIN zeros d ON f.w = d.w GROUP BY d.w",
                    expectedZeros(), compiler, context);
            // sets of keys
            assertUnplannedWithExpected("SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY ROLLUP(d.id, d.name)",
                    expectedRollupD(), compiler, context);
        });
    }

    @Test
    public void testKeyOfTheJoinAlone() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // integers that lie near each other find their groups as fast as the numbers of the rows do
            for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                assertWayWithExpected(BY_KEYS, PLANNED_FAR_APART, "SELECT d.id, count(*) c FROM f " + join + " d ON f.did = d.id GROUP BY d.id",
                        expectedJoinDCount(join, false), compiler, context);
                assertWayWithExpected(BY_ROW, PLANNED_FAR_APART, "SELECT d.far, count(*) c FROM f " + join + " d ON f.far = d.far GROUP BY d.far",
                        expectedJoinDCount(join, true), compiler, context);
            }
            assertWay(BY_KEYS, PLANNED_FAR_APART, "SELECT f.did, sum(d.z) s FROM f JOIN d ON f.did = d.id GROUP BY f.did", compiler, context);
            assertWay(BY_KEYS, PLANNED_FAR_APART, "SELECT d.id * 2 k, sum(f.v) s FROM f JOIN d ON f.did = d.id * 2 GROUP BY k", compiler, context);
            assertWay(BY_KEYS, PLANNED_FAR_APART, "SELECT d.s, sum(f.v) t FROM f JOIN syms d ON f.s = d.s GROUP BY d.s", compiler, context);
            assertWay(BY_ROW, PLANNED_FAR_APART, "SELECT d.t, sum(f.v) s FROM f JOIN texts d ON f.name = d.t GROUP BY d.t", compiler, context);
        });
    }

    @Test
    public void testKeyTypes() throws Exception {
        assertOnWorkers((compiler, context) -> {
            assertWayWithExpected(BY_ROW, "SELECT f.did, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY f.did, d.name",
                    expectedJoinDSum(), compiler, context);
            assertWay(BY_ROW, "SELECT d.t, d.n, sum(f.v) s FROM f JOIN texts d ON f.name = d.t GROUP BY d.t, d.n", compiler, context);
            assertWay(BY_ROW, "SELECT d.s, d.n, sum(f.v) t FROM f JOIN syms d ON f.s = d.s GROUP BY d.s, d.n", compiler, context);
            assertWay(BY_ROW, "SELECT d.name, d.id, sum(f.v) t FROM f JOIN d ON f.name = d.name GROUP BY d.name, d.id", compiler, context);
            // the key of the join has two columns
            assertWay(BY_ROW, "SELECT d.id, d.z, d.e, sum(f.v) t FROM f JOIN d ON f.did = d.id AND f.z = d.z GROUP BY d.id, d.z, d.e", compiler, context);
            assertUnplanned("SELECT d.id, sum(f.v) t FROM f JOIN d ON f.did = d.id AND f.z = d.z GROUP BY d.id", compiler, context);
        });
    }

    @Test
    public void testStagesBetweenJoinAndGroups() throws Exception {
        assertOnWorkers((compiler, context) -> {
            assertWay(BY_ROW, "SELECT k, sum(x) s FROM (SELECT d.far k, f.v + 1 x FROM f JOIN d ON f.far = d.far) GROUP BY k", compiler, context);
            // the projection reads the keys too
            assertWay(BY_ROW, "SELECT k, n, sum(x) s, max(x) m FROM (SELECT d.id k, d.name n, f.v + length(d.name) + d.id x FROM f JOIN d ON f.did = d.id) GROUP BY k, n", compiler, context);
            assertWay(BY_ROW, "SELECT k, n, sum(x) s, max(x) m FROM (SELECT d.id k, d.name n, f.v * f.w x FROM f JOIN d ON f.did = d.id WHERE f.v + d.z > 300) GROUP BY k, n", compiler, context);
            assertWay(BY_ROW, "SELECT k, n, sum(x) s FROM (SELECT k, n, x FROM (SELECT d.id k, d.name n, f.v * f.w x FROM f LEFT JOIN d ON f.did = d.id) WHERE x % 3 = 1) GROUP BY n, k", compiler, context);
            // a filter that reads a key alone
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f LEFT JOIN d ON f.did = d.id WHERE coalesce(d.name, 'x') != 'n7' GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id WHERE rnd_double() > 2 OR d.name != 'n7' GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_ROW, "SELECT k, n, sum(x) s FROM (SELECT d.id k, d.name n, f.v + 1 x FROM f JOIN d ON f.did = d.id) WHERE rnd_double() > 2 OR n != 'n7' GROUP BY k, n", compiler, context);
            // a stage draws random numbers, so a projection above it computes its values row by row
            assertUnplanned("SELECT k, n, max(y) m FROM (SELECT k, n, x + 1 y FROM (SELECT d.id k, d.name n, f.z * 2 x FROM f JOIN d ON f.did = d.id) WHERE rnd_double() > 2 OR x > 0) GROUP BY k, n", compiler, context);
            assertUnplanned("SELECT k, n, max(y) m FROM (SELECT k, n, x * 2 y FROM (SELECT d.id k, d.name n, f.z + rnd_int(0, 1, 0) * 0 x FROM f JOIN d ON f.did = d.id) WHERE x > 0) GROUP BY k, n", compiler, context);
            // over the groups
            assertWayWithExpected(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, d.name HAVING sum(f.v) > 50_000",
                    expectedJoinDHaving(), compiler, context);
            assertWayWithExpected(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, d.name ORDER BY s DESC, d.id LIMIT 10",
                    expectedJoinDTop10(), compiler, context);
            assertWay(BY_ROW, "SELECT c, count(*) n FROM (SELECT d.far, count(f.v) c FROM f RIGHT JOIN d ON f.far = d.far GROUP BY d.far) GROUP BY c", compiler, context);
        });
    }

    @Test
    public void testStepsAfterTheBuild() throws Exception {
        assertOnWorkers((compiler, context) -> {
            for (String sql : new String[]{
                    "SELECT d.id, d.name, sum(f.v) s, count(c.n) n FROM f JOIN d ON f.did = d.id JOIN syms c ON f.s = c.s GROUP BY d.id, d.name",
                    "SELECT d.id, d.name, sum(f.v) s, count(c.n) n FROM f JOIN d ON f.did = d.id LEFT JOIN syms c ON f.s = c.s GROUP BY d.id, d.name",
                    "SELECT d.id, d.name, sum(f.v) s, count(c.n) n FROM f JOIN d ON f.did = d.id LEFT JOIN syms c ON d.s = c.s GROUP BY d.id, d.name",
                    // each row has some others
                    "SELECT d.id, d.name, sum(f.v) s, count(c.id) n FROM f JOIN d ON f.did = d.id JOIN twice c ON f.z = c.z GROUP BY d.id, d.name",
                    "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id WHERE f.s IN (SELECT s FROM syms WHERE n > 2) GROUP BY d.id, d.name",
                    // the key is a column of the build of a step before
                    "SELECT d.id, d.name, c.s, c.n, sum(f.v) t FROM f JOIN d ON f.did = d.id JOIN syms c ON d.s = c.s GROUP BY d.id, d.name, c.s, c.n",
                    // rows without a row of the steps before
                    "SELECT d.id, d.name, sum(f.v) s, count(c.n) n FROM f JOIN d ON f.did = d.id RIGHT JOIN syms c ON f.s = c.s GROUP BY d.id, d.name",
                    "SELECT d.id, d.name, sum(f.v) s, count(c.n) n FROM f JOIN d ON f.did = d.id FULL JOIN syms c ON f.s = c.s GROUP BY d.id, d.name",
            }) {
                assertRows(sql, compiler, context);
            }
            // the key of a later INNER step equals one of the build
            assertWay(BY_ROW, "SELECT c.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id JOIN twice c ON d.id = c.id GROUP BY c.id, d.name", compiler, context);
            assertWay(BY_ROW, "SELECT e.id, d.name, sum(f.v + c.z) s FROM f JOIN d ON f.did = d.id JOIN twice c ON d.id = c.id JOIN nulls e ON c.id = e.id GROUP BY e.id, d.name", compiler, context);
            assertUnplanned("SELECT c.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id LEFT JOIN twice c ON d.id = c.id GROUP BY c.id, d.name", compiler, context);
            // a later step reads the keys
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s, count(c.n) n FROM f JOIN d ON f.did = d.id LEFT JOIN texts c ON d.name = c.t GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s, count(c.id) n FROM f JOIN d ON f.did = d.id JOIN twice c ON d.id = c.id AND f.v > c.z GROUP BY d.id, d.name", compiler, context);
            final String from = "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id ";
            final String notExistsSql = from + "WHERE NOT EXISTS (SELECT 1 FROM syms c WHERE c.s = d.s AND c.n > 2) GROUP BY d.id, d.name";
            final String notInSql = from + "WHERE d.s NOT IN ('s3', 's4', 's5', 's6') GROUP BY d.id, d.name";
            final String expectedNotExists = expectedNotExistsSyms();
            assertExpectedRows(notExistsSql, expectedNotExists, compiler, context);
            assertExpectedRows(notInSql, expectedNotExists, compiler, context);
        });
    }

    @Test
    public void testStepsThatTheBuildTells() throws Exception {
        assertOnWorkers((compiler, context) -> {
            for (String join : new String[]{"JOIN", "LEFT JOIN"}) {
                // each row of d has one of c, which has one of e, and that one of r
                final String c = join + " syms c ON d.s = c.s ";
                final String e = join + " e ON c.n = e.id ";
                final String r = join + " r ON e.rid = r.id ";
                for (String first : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                    final String d = " FROM f " + first + " d ON f.did = d.id ";
                    assertWay(BY_ROW, "SELECT d.id, d.name, c.s, c.n, count(*) a, sum(f.v) t" + d + c + "GROUP BY d.id, d.name, c.s, c.n", compiler, context);
                    // the keys of the plan come in any order, and the aggregates read the builds too
                    assertWay(BY_ROW, "SELECT r.name, c.n, d.name, e.name, d.id, d.e, sum(f.v) t, max(c.n + d.id) m, count(e.rid) n" + d + c + e + r + "GROUP BY r.name, c.n, d.name, e.name, d.id, d.e", compiler, context);
                    // a build that leads to one with a key has none
                    assertWay(BY_ROW, "SELECT d.id, r.name, sum(f.v) t" + d + c + e + r + "GROUP BY d.id, r.name", compiler, context);
                    // two builds that the row tells, in keys that lie far apart, texts and symbols
                    assertWay(BY_ROW, "SELECT a.name, d.id, b.n, c.n, sum(f.v) t" + d + join + " far a ON d.far = a.id " + join + " texts b ON d.name = b.t " + c + "GROUP BY a.name, d.id, b.n, c.n", compiler, context);
                    // a build without rows
                    assertRows("SELECT d.id, e.name, sum(f.v) t" + d + join + " (SELECT * FROM e WHERE id < 0) e ON d.z = e.id GROUP BY d.id, e.name", compiler, context);
                    // two rows of a key: in a build that has keys, and in one that leads to one
                    assertWay(BY_KEYS, "SELECT d.id, c.name, sum(f.v) t" + d + join + " twice c ON d.id = c.id GROUP BY d.id, c.name", compiler, context);
                    assertWay(BY_KEYS, "SELECT d.id, e.name, sum(f.v) t" + d + join + " twice c ON d.id = c.id " + join + " e ON c.z = e.id GROUP BY d.id, e.name", compiler, context);
                }
                final String d = " FROM f JOIN d ON f.did = d.id ";
                assertWay(BY_KEYS, "SELECT d.id, e.name, sum(f.v) t FROM f JOIN twice d ON f.did = d.id " + join + " e ON d.z = e.id GROUP BY d.id, e.name", compiler, context);
                // the step compares the column of the probing input that the first build has too
                assertWay(BY_ROW, "SELECT d.id, a.name, sum(f.v) t FROM f JOIN d ON f.far = d.far " + join + " far a ON f.far = a.id GROUP BY d.far, d.id, a.name", compiler, context);
                assertUnplanned("SELECT d.id, a.name, sum(f.v) t FROM f LEFT JOIN d ON f.far = d.far " + join + " far a ON f.far = a.id GROUP BY d.far, d.id, a.name", compiler, context);
                // another column of the probing input
                assertUnplanned("SELECT d.id, e.name, sum(f.v) t" + d + join + " e ON f.z = e.id GROUP BY d.id, e.name", compiler, context);
                assertUnplanned("SELECT d.id, e.name, sum(f.v) t" + d + join + " syms c ON f.s = c.s " + join + " e ON c.n = e.id GROUP BY d.id, e.name", compiler, context);
                // the key of the later step alone tells no row of the first build
                assertUnplanned("SELECT d.name, c.n, sum(f.v) t" + d + c + "GROUP BY d.name, c.n", compiler, context);
                // an input that computes its columns
                assertWay(BY_ROW, "SELECT d.id, a.name, sum(f.v) t" + d + join + " (SELECT id - 3 k, name FROM e) a ON d.z = a.k GROUP BY d.id, a.name", compiler, context);
                // the first build is the only one with keys, and the row tells nothing about the others
                assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) t" + d + join + " twice c ON f.z = c.z GROUP BY d.id, d.name", compiler, context);
            }
            final String d = "FROM f JOIN d ON f.did = d.id ";
            // the key of a later INNER step is that of the build where the values are the same, or its own
            assertWay(BY_ROW, "SELECT c.s, d.id, sum(f.v) t " + d + "JOIN syms c ON d.s = c.s GROUP BY c.s, d.id", compiler, context);
            // what the step tests besides drops the row, or the match of some rows of a group
            assertWay(BY_ROW, "SELECT d.id, c.n, sum(f.v) t " + d + "JOIN syms c ON d.s = c.s AND f.v > c.n * 1_000 GROUP BY d.id, c.n", compiler, context);
            assertUnplanned("SELECT d.id, c.n, sum(f.v) t " + d + "LEFT JOIN syms c ON d.s = c.s AND f.v > c.n * 1_000 GROUP BY d.id, c.n", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, c.n, sum(f.v) t " + d + "LEFT JOIN syms c ON d.s = c.s AND c.n > 3 GROUP BY d.id, c.n", compiler, context);
            // rows without a row of the steps before
            assertUnplanned("SELECT d.id, c.n, sum(f.v) t " + d + "RIGHT JOIN syms c ON d.s = c.s GROUP BY d.id, c.n", compiler, context);
            assertUnplanned("SELECT d.id, c.n, sum(f.v) t " + d + "FULL JOIN syms c ON d.s = c.s GROUP BY d.id, c.n", compiler, context);
            // stages below and above the groups
            assertWay(BY_ROW, "SELECT n, k, sum(x) t FROM (SELECT d.id k, c.n, f.v + length(d.name) x " + d + "LEFT JOIN syms c ON d.s = c.s WHERE f.v % 3 != d.z) WHERE x % 5 != 1 GROUP BY n, k", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, c.n, sum(f.v) t " + d + "LEFT JOIN syms c ON d.s = c.s WHERE rnd_double() > 2 OR coalesce(c.n, 4) != 2 GROUP BY d.id, c.n", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, c.n, sum(f.v) t " + d + "LEFT JOIN syms c ON d.s = c.s GROUP BY d.id, c.n HAVING sum(f.v) > 50_000", compiler, context);
            // a sort reads the columns it compares first, of any of the builds, and the others for the rows that it returns
            final String sorted = "SELECT d.id k, c.n, e.name en, d.name, sum(f.v) t, count(*) a, c.s " + d + "LEFT JOIN syms c ON d.s = c.s LEFT JOIN e ON c.n = e.id "
                    + "GROUP BY d.id, c.n, e.name, d.name, c.s";
            for (String order : new String[]{"t DESC, k LIMIT 10", "k DESC LIMIT 3, 40", "en, k DESC LIMIT -10", "n DESC, en, t, k", "s, name LIMIT 5"}) {
                assertWay(BY_ROW, sorted + " ORDER BY " + order, compiler, context);
                assertWay(BY_ROW, "SELECT en, t FROM (" + sorted + " ORDER BY " + order + ")", compiler, context);
            }
            assertWay(BY_ROW, "SELECT n, count(*) a FROM (SELECT d.id, c.n, count(*) t " + d + "LEFT JOIN syms c ON d.s = c.s GROUP BY d.id, c.n) GROUP BY n", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, c.n, sum(f.v) t " + d + "LEFT JOIN syms c ON d.s = c.s WHERE f.s IN (SELECT s FROM syms WHERE n > 2) GROUP BY d.id, c.n", compiler, context);
            assertUnplannedWithExpected("SELECT d.id, c.n, sum(f.v) t " + d + "LEFT JOIN syms c ON d.s = c.s GROUP BY ROLLUP(d.id, c.n)",
                    expectedRollupDC(), compiler, context);
            // step 1 uses BuildSide.SMALLER where only the larger master carries the join column for step 2;
            // the smaller slave is built without row numbers, so step 2 must also drop row numbers and not defer NULLs
            engine(context).execute("CREATE TABLE big_z AS (SELECT x::INT id, ((x % 20) + 1)::INT z FROM long_sequence(1_000))", context);
            engine(context).execute("CREATE TABLE small_v AS (SELECT x::INT id, (x * 10)::LONG v FROM long_sequence(100))", context);
            try {
                assertWayWithExpected(BY_KEYS, "SELECT big_z.id, e.name, sum(small_v.v) t FROM big_z FULL JOIN small_v ON big_z.id = small_v.id LEFT JOIN e ON big_z.z = e.id GROUP BY big_z.id, e.name",
                        expectedBigZSmallVE(), compiler, context);
            } finally {
                engine(context).execute("DROP TABLE big_z", context);
                engine(context).execute("DROP TABLE small_v", context);
            }
        });
    }

    /**
     * Expects executions of one factory that group by the build row where table g has one row of each key, and by the keys
     * where it has two of some.
     */
    private static void assertChangingWay(String sql, int queryKind, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        engine(context).execute("CREATE TABLE g AS (SELECT * FROM d WHERE id <= 300)", context);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursorFactory analysis = compiler.compile("EXPLAIN ANALYZE " + sql, context).getRecordCursorFactory()
        ) {
            final String expectedOnce = expectedChangingWay(queryKind, false);
            final String expectedTwice = expectedChangingWay(queryKind, true);
            for (int i = 0; i < 4; i++) {
                // the second execution finds two rows of some keys, the third has the first ones again
                final boolean isTwice = i % 2 == 1;
                if (i > 0) {
                    engine(context).execute("TRUNCATE TABLE g", context);
                    engine(context).execute("INSERT INTO g SELECT * FROM d WHERE id <= 300", context);
                    if (isTwice) {
                        engine(context).execute("INSERT INTO g SELECT id, 'other', s, z, p, e, far FROM d WHERE id <= 20", context);
                    }
                }
                final String expected = isTwice ? expectedTwice : expectedOnce;
                TestUtils.assertEquals(expected, rows(factory, context));
                TestUtils.assertEquals(expected, batchRows(forceByKeys(sql), compiler, context));
                TestUtils.assertContains(rows(analysis, context), isTwice ? BY_KEYS : BY_ROW);
            }
        } finally {
            context.setQueryEngine(previousEngine);
            engine(context).execute("DROP TABLE g", context);
        }
    }

    private static void assertExpectedRows(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        TestUtils.assertEquals(sql, expected, batchRows(sql, compiler, context));
    }

    private static void assertOnWorkers(WorkerTest test) throws Exception {
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> {
                TestUtils.execute(
                        new TestWorkerPool("build-row-groups", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                        (engine, compiler, context) -> {
                            // the drivers of an execution share few rows too
                            engine.getBatchTestHooks().setSmallDataShared(workers > 1);
                            createTables(engine, context);
                            test.run(compiler, context);
                            engine.execute("DROP ALL", context);
                        },
                        configuration,
                        LOG
                );
            });
        }
    }

    private static void assertRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String byKeysSql = forceByKeys(sql);
        TestUtils.assertNotContains(batchRows("EXPLAIN " + byKeysSql, compiler, context), PLANNED);
        TestUtils.assertEquals(sql, batchRows(byKeysSql, compiler, context), batchRows(sql, compiler, context));
    }

    /**
     * Expects a plan that groups by the keys alone, and verifies results against the key-grouped baseline.
     */
    private static void assertUnplanned(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertRows(sql, compiler, context);
        TestUtils.assertNotContains(batchRows("EXPLAIN " + sql, compiler, context), PLANNED);
    }

    private static void assertUnplannedWithExpected(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        TestUtils.assertEquals(sql, expected, batchRows(sql, compiler, context));
        TestUtils.assertNotContains(batchRows("EXPLAIN " + sql, compiler, context), PLANNED);
    }

    /**
     * Expects an execution that groups as {@code way} says, matching the key-grouped baseline.
     */
    private static void assertWay(String way, String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertWay(way, PLANNED, sql, compiler, context);
    }

    private static void assertWay(String way, String planned, String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertRows(sql, compiler, context);
        TestUtils.assertContains(batchRows("EXPLAIN " + sql, compiler, context), planned);
        final String analysis = batchRows("EXPLAIN ANALYZE " + sql, compiler, context);
        if (!analysis.contains(way)) {
            throw new AssertionError(sql + "\n" + analysis);
        }
    }

    private static void assertWayWithExpected(String way, String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertWayWithExpected(way, PLANNED, sql, expected, compiler, context);
    }

    private static void assertWayWithExpected(String way, String planned, String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertWay(way, planned, sql, compiler, context);
        TestUtils.assertEquals(sql, expected, batchRows(sql, compiler, context));
    }

    private static String batchRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute(
                """
                        CREATE TABLE f AS (
                            SELECT (CASE WHEN x % 50 = 0 THEN NULL ELSE x % 1_500 END)::LONG did, x v, (x % 97)::DOUBLE w, (x % 5)::INT z,
                                ('s' || x % 9)::SYMBOL s, ('n' || x % 1_300)::VARCHAR name, x % 1_500 * 1_000_003 far
                            FROM long_sequence(20_000)
                        )""",
                context
        );
        engine.execute(
                """
                        CREATE TABLE d AS (
                            SELECT x id, ('n' || x)::VARCHAR name, ('s' || x % 7)::SYMBOL s, (x % 5)::INT z, (x * 1.5)::DECIMAL(18, 2) p, 'a longer text ' || x e,
                                x * 1_000_003 far
                            FROM long_sequence(1_000)
                        )""",
                context
        );
        engine.execute("CREATE TABLE nulls AS (SELECT (CASE WHEN x = 5 THEN NULL ELSE x END)::LONG id, (CASE WHEN x = 5 THEN NULL ELSE 'n' || x END)::VARCHAR name FROM long_sequence(1_000))", context);
        engine.execute("CREATE TABLE twice AS (SELECT x % 700 id, ('n' || x % 3)::VARCHAR name, (x % 40)::INT z FROM long_sequence(1_000))", context);
        engine.execute("CREATE TABLE syms AS (SELECT ('s' || x)::SYMBOL s, x::INT n FROM long_sequence(12))", context);
        engine.execute("CREATE TABLE e AS (SELECT x::INT id, ('e' || x)::VARCHAR name, (x % 5)::INT rid FROM long_sequence(12))", context);
        engine.execute("CREATE TABLE r AS (SELECT x::INT id, ('r' || x)::VARCHAR name FROM long_sequence(4))", context);
        engine.execute("CREATE TABLE far AS (SELECT x * 1_000_003 id, ('f' || x)::VARCHAR name FROM long_sequence(800))", context);
        engine.execute("CREATE TABLE texts AS (SELECT ('n' || x)::STRING t, x::INT n FROM long_sequence(900))", context);
        engine.execute("CREATE TABLE zeros AS (SELECT (CASE WHEN x = 1 THEN 0.0 WHEN x = 2 THEN -0.0 WHEN x = 3 THEN NULL ELSE x END)::DOUBLE w FROM long_sequence(50))", context);
    }

    private static CairoEngine engine(SqlExecutionContext context) {
        return context.getCairoEngine();
    }

    private static String expectedBigZSmallVE() {
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            final int z = (id % 20) + 1;
            final String eName = z <= 12 ? ("e" + z) : "";
            final String sumV = id <= 100 ? Long.toString(id * 10L) : "null";
            lines.add(id + "\t" + eName + "\t" + sumV);
        }
        return sortLines(lines);
    }

    private static String expectedChangingWay(int queryKind, boolean isTwice) {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final List<String> lines = new ArrayList<>();
        if (queryKind == 0) {
            // SELECT d.id, d.name, count(*) c, sum(f.v) s FROM f JOIN g d ON f.did = d.id GROUP BY d.id, d.name
            for (int id = 1; id <= 300; id++) {
                if (fCount[id] > 0) {
                    lines.add(id + "\tn" + id + "\t" + fCount[id] + "\t" + fSum[id]);
                    if (isTwice && id <= 20) {
                        lines.add(id + "\tother\t" + fCount[id] + "\t" + fSum[id]);
                    }
                }
            }
        } else if (queryKind == 1) {
            // SELECT d.id, d.name, g.name n, count(*) c, sum(f.v) s FROM f JOIN d ON f.did = d.id LEFT JOIN g ON d.id = g.id GROUP BY d.id, d.name, g.name
            for (int id = 1; id <= 1_000; id++) {
                if (fCount[id] == 0) {
                    continue;
                }
                if (id <= 300) {
                    lines.add(id + "\tn" + id + "\tn" + id + "\t" + fCount[id] + "\t" + fSum[id]);
                    if (isTwice && id <= 20) {
                        lines.add(id + "\tn" + id + "\tother\t" + fCount[id] + "\t" + fSum[id]);
                    }
                } else {
                    lines.add(id + "\tn" + id + "\t\t" + fCount[id] + "\t" + fSum[id]);
                }
            }
        } else {
            // SELECT d.id, e.name, count(*) c, sum(f.v) s FROM f JOIN d ON f.did = d.id LEFT JOIN g ON d.id = g.id LEFT JOIN e ON g.z = e.id GROUP BY d.id, e.name
            for (int id = 1; id <= 1_000; id++) {
                if (fCount[id] == 0) {
                    continue;
                }
                final long mult = (isTwice && id <= 20) ? 2L : 1L;
                final int z = id % 5;
                final String eName = (id <= 300 && z >= 1) ? ("e" + z) : "";
                lines.add(id + "\t" + eName + "\t" + (fCount[id] * mult) + "\t" + (fSum[id] * mult));
            }
        }
        return sortLines(lines);
    }

    private static String expectedCoalesceNulls(boolean isRight) {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final List<String> lines = new ArrayList<>();
        // nulls row x=5 has id=NULL, coalesce(id, 5) = 5, so it matches f.did = 5!
        for (int x = 1; x <= 1_000; x++) {
            final int key = x == 5 ? 5 : x;
            final String idStr = x == 5 ? "null" : Integer.toString(x);
            if (fCount[key] > 0) {
                lines.add(idStr + "\t" + fSum[key]);
            } else if (isRight) {
                lines.add(idStr + "\tnull");
            }
        }
        return sortLines(lines);
    }

    private static String expectedDLeftJoinF(boolean zEq1) {
        final long[] fCount = fCountByDid();
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            if (zEq1 && id % 5 != 1) {
                continue;
            }
            lines.add(id + "\tn" + id + "\t" + fCount[id]);
        }
        return sortLines(lines);
    }

    private static String expectedEmptyD(String join) {
        if ("LEFT JOIN".equals(join) || "FULL JOIN".equals(join)) {
            return "null\t\t20000";
        }
        return "";
    }

    private static String expectedEmptyF(String join) {
        if ("RIGHT JOIN".equals(join) || "FULL JOIN".equals(join)) {
            final List<String> lines = new ArrayList<>(1_000);
            for (int id = 1; id <= 1_000; id++) {
                lines.add(id + "\tn" + id + "\t0");
            }
            return sortLines(lines);
        }
        return "";
    }

    private static String expectedEveryJoinStats(String join) {
        final long[] cnt = new long[1_001];
        final long[] sum = new long[1_001];
        final long[] minV = new long[1_001];
        final double[] maxW = new double[1_001];
        Arrays.fill(minV, Long.MAX_VALUE);
        Arrays.fill(maxW, Double.NEGATIVE_INFINITY);
        long unmCnt = 0;
        long unmSum = 0;
        long unmMinV = Long.MAX_VALUE;
        double unmMaxW = Double.NEGATIVE_INFINITY;
        for (int x = 1; x <= 20_000; x++) {
            final long did = x % 50 == 0 ? Numbers.LONG_NULL : x % 1_500;
            final double w = x % 97;
            if (did >= 1 && did <= 1_000) {
                final int id = (int) did;
                cnt[id]++;
                sum[id] += x;
                if (x < minV[id]) {
                    minV[id] = x;
                }
                if (w > maxW[id]) {
                    maxW[id] = w;
                }
            } else {
                unmCnt++;
                unmSum += x;
                if (x < unmMinV) {
                    unmMinV = x;
                }
                if (w > unmMaxW) {
                    unmMaxW = w;
                }
            }
        }
        final boolean keepLeft = "LEFT JOIN".equals(join) || "FULL JOIN".equals(join);
        final boolean keepRight = "RIGHT JOIN".equals(join) || "FULL JOIN".equals(join);
        final List<String> lines = new ArrayList<>();
        final StringSink sink = new StringSink();
        for (int id = 1; id <= 1_000; id++) {
            if (cnt[id] > 0) {
                sink.clear();
                sink.put(id).put("\tn").put(id).put('\t').put(cnt[id]).put('\t').put(cnt[id])
                        .put('\t').put(sum[id]).put('\t').put(minV[id]).put('\t').put(maxW[id]);
                lines.add(sink.toString());
            } else if (keepRight) {
                lines.add(id + "\tn" + id + "\t1\t0\tnull\tnull\tnull");
            }
        }
        if (keepLeft && unmCnt > 0) {
            sink.clear();
            sink.put("null\t\t").put(unmCnt).put('\t').put(unmCnt)
                    .put('\t').put(unmSum).put('\t').put(unmMinV).put('\t').put(unmMaxW);
            lines.add(sink.toString());
        }
        return sortLines(lines);
    }

    private static String expectedFarTimes2() {
        final long[] fSumByRem = new long[1_500];
        for (int x = 1; x <= 20_000; x++) {
            fSumByRem[x % 1_500] += x;
        }
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            final int twoId = id * 2;
            if (twoId < 1_500 && fSumByRem[twoId] > 0) {
                lines.add((id * 1_000_003L * 2L) + "\t" + fSumByRem[twoId]);
            }
        }
        return sortLines(lines);
    }

    private static String expectedFDidLeftJoinD() {
        final long[] sumByDid = new long[1_500];
        final long[] cntByDid = new long[1_500];
        long nullSum = 0;
        long nullCnt = 0;
        for (int x = 1; x <= 20_000; x++) {
            if (x % 50 == 0) {
                nullSum += x;
                nullCnt++;
            } else {
                final int did = x % 1_500;
                sumByDid[did] += x;
                cntByDid[did]++;
            }
        }
        final List<String> lines = new ArrayList<>();
        if (nullCnt > 0) {
            lines.add("null\t" + nullSum);
        }
        for (int did = 0; did < 1_500; did++) {
            if (cntByDid[did] > 0) {
                lines.add(did + "\t" + sumByDid[did]);
            }
        }
        return sortLines(lines);
    }

    private static String expectedJoinDCount(String join, boolean isFar) {
        final long[] cnt = new long[1_001];
        long unm = 0;
        for (int x = 1; x <= 20_000; x++) {
            final long key = isFar ? (x % 1_500) : (x % 50 == 0 ? -1 : x % 1_500);
            if (key >= 1 && key <= 1_000) {
                cnt[(int) key]++;
            } else {
                unm++;
            }
        }
        final boolean keepLeft = "LEFT JOIN".equals(join) || "FULL JOIN".equals(join);
        final boolean keepRight = "RIGHT JOIN".equals(join) || "FULL JOIN".equals(join);
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            final long kVal = isFar ? id * 1_000_003L : id;
            if (cnt[id] > 0) {
                lines.add(kVal + "\t" + cnt[id]);
            } else if (keepRight) {
                lines.add(kVal + "\t1");
            }
        }
        if (keepLeft && unm > 0) {
            lines.add("null\t" + unm);
        }
        return sortLines(lines);
    }

    private static String expectedJoinDHaving() {
        final long[] fSum = fSumByDid();
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            if (fSum[id] > 50_000) {
                lines.add(id + "\tn" + id + "\t" + fSum[id]);
            }
        }
        return sortLines(lines);
    }

    private static String expectedJoinDSum() {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            if (fCount[id] > 0) {
                lines.add(id + "\tn" + id + "\t" + fSum[id]);
            }
        }
        return sortLines(lines);
    }

    private static String expectedJoinDTop10() {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final List<int[]> entries = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            if (fCount[id] > 0) {
                entries.add(new int[]{id});
            }
        }
        entries.sort((a, b) -> {
            final int c = Long.compare(fSum[b[0]], fSum[a[0]]);
            return c != 0 ? c : Integer.compare(a[0], b[0]);
        });
        final List<String> lines = new ArrayList<>(10);
        for (int i = 0; i < 10; i++) {
            final int id = entries.get(i)[0];
            lines.add(id + "\tn" + id + "\t" + fSum[id]);
        }
        return sortLines(lines);
    }

    private static String expectedJoinNulls(String join) {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        long nullMatchSum = 0;
        long unmLeftSum = 0;
        long unmLeftCnt = 0;
        for (int x = 1; x <= 20_000; x++) {
            if (x % 50 == 0) {
                // QuestDB JOIN ON f.did = d.id matches NULL = NULL against nulls row x = 5 (id=NULL, name=NULL).
                nullMatchSum += x;
            } else {
                final long did = x % 1_500;
                if (did < 1 || did > 1_000 || did == 5) {
                    unmLeftSum += x;
                    unmLeftCnt++;
                }
            }
        }
        final boolean keepLeft = "LEFT JOIN".equals(join) || "FULL JOIN".equals(join);
        final boolean keepRight = "RIGHT JOIN".equals(join) || "FULL JOIN".equals(join);
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            if (id == 5) {
                continue; // nulls row x = 5 has id=NULL, handled as the NULL group below
            }
            if (fCount[id] > 0) {
                lines.add(id + "\tn" + id + "\t" + fSum[id]);
            } else if (keepRight) {
                lines.add(id + "\tn" + id + "\tnull");
            }
        }
        // NULL group: matched f.did IS NULL rows (all join kinds) + unmatched left rows (LEFT / FULL)
        final long nullGroupSum = nullMatchSum + (keepLeft && unmLeftCnt > 0 ? unmLeftSum : 0);
        lines.add("null\t\t" + nullGroupSum);
        return sortLines(lines);
    }

    private static String expectedJoinTwice(String join) {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final Map<String, long[]> groups = new HashMap<>(); // key "id\tname" -> [sum, hasNonNull]
        final boolean keepLeft = "LEFT JOIN".equals(join);
        final boolean keepRight = "RIGHT JOIN".equals(join);
        for (int x = 1; x <= 1_000; x++) {
            final int id = x % 700;
            final String name = "n" + (x % 3);
            final String key = id + "\t" + name;
            if (fCount[id] > 0) {
                final long[] acc = groups.computeIfAbsent(key, k -> new long[2]);
                acc[0] += fSum[id];
                acc[1] = 1;
            } else if (keepRight) {
                groups.computeIfAbsent(key, k -> new long[2]);
            }
        }
        if (keepLeft) {
            long unmSum = 0;
            long unmCnt = 0;
            for (int x = 1; x <= 20_000; x++) {
                final long did = x % 50 == 0 ? -1 : x % 1_500;
                if (did < 0 || did >= 700) {
                    unmSum += x;
                    unmCnt++;
                }
            }
            if (unmCnt > 0) {
                groups.put("null\t", new long[]{unmSum, 1});
            }
        }
        final List<String> lines = new ArrayList<>(groups.size());
        for (Map.Entry<String, long[]> entry : groups.entrySet()) {
            final long[] acc = entry.getValue();
            lines.add(entry.getKey() + "\t" + (acc[1] == 1 ? Long.toString(acc[0]) : "null"));
        }
        return sortLines(lines);
    }

    private static String expectedNotExistsSyms() {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final List<String> lines = new ArrayList<>();
        for (int id = 1; id <= 1_000; id++) {
            final int sm = id % 7;
            // syms has n=1..12 for 's1'..'s12'; n > 2 excludes 's3'..'s6', keeping 's0', 's1', 's2'
            if (fCount[id] > 0 && sm <= 2) {
                lines.add(id + "\tn" + id + "\t" + fSum[id]);
            }
        }
        return sortLines(lines);
    }

    private static String expectedRollupD() {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final List<String> lines = new ArrayList<>();
        long grand = 0;
        for (int id = 1; id <= 1_000; id++) {
            if (fCount[id] > 0) {
                lines.add(id + "\tn" + id + "\t" + fSum[id]);
                lines.add(id + "\t\t" + fSum[id]);
                grand += fSum[id];
            }
        }
        lines.add("null\t\t" + grand);
        return sortLines(lines);
    }

    private static String expectedRollupDC() {
        final long[] fCount = fCountByDid();
        final long[] fSum = fSumByDid();
        final List<String> lines = new ArrayList<>();
        long grand = 0;
        for (int id = 1; id <= 1_000; id++) {
            if (fCount[id] > 0) {
                final int sm = id % 7;
                final String cn = sm >= 1 ? Integer.toString(sm) : "null";
                lines.add(id + "\t" + cn + "\t" + fSum[id]);
                lines.add(id + "\tnull\t" + fSum[id]);
                grand += fSum[id];
            }
        }
        lines.add("null\tnull\t" + grand);
        return sortLines(lines);
    }

    private static String expectedZeros() {
        final long[] sumByW = new long[97];
        for (int x = 1; x <= 20_000; x++) {
            sumByW[x % 97] += x;
        }
        final List<String> lines = new ArrayList<>();
        // Batch hash join canonicalizes -0.0 to +0.0, so f.w (0.0) matches both +0.0 and -0.0 rows in zeros.
        lines.add("0.0\t" + (sumByW[0] * 2));
        for (int k = 4; k <= 50; k++) {
            lines.add(k + ".0\t" + sumByW[k]);
        }
        return sortLines(lines);
    }

    private static long[] fCountByDid() {
        final long[] cnt = new long[1_500];
        for (int x = 1; x <= 20_000; x++) {
            if (x % 50 != 0) {
                cnt[x % 1_500]++;
            }
        }
        return cnt;
    }

    private static long[] fSumByDid() {
        final long[] sum = new long[1_500];
        for (int x = 1; x <= 20_000; x++) {
            if (x % 50 != 0) {
                sum[x % 1_500] += x;
            }
        }
        return sum;
    }

    /**
     * Adds a volatile zero expression to every non-ROLLUP GROUP BY clause so the batch planner groups by keys instead
     * of by build row, providing an independent same-engine baseline.
     */
    private static String forceByKeys(String sql) {
        final String rewritten = GROUP_BY_CLAUSE.matcher(sql).replaceAll("$1, rnd_int(0, 1, 0) * 0");
        Assert.assertNotEquals("expected GROUP BY clause in: " + sql, sql, rewritten);
        return rewritten;
    }

    /**
     * The rows, one per line, in the order of the lines: groups come in any order.
     */
    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        }
        final String[] lines = sink.toString().split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }

    private static String sortLines(List<String> lines) {
        Collections.sort(lines);
        return String.join("\n", lines);
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
