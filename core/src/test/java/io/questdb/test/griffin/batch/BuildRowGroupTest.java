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
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import java.util.Arrays;

/**
 * A GROUP BY above a hash join groups by the row of the build where its keys are columns of the build, those of the join
 * among them, or of other builds whose rows that row tells, and no two rows of a build have the same join keys. The LEGACY engine, which groups by the values, is the
 * reference of the rows. EXPLAIN tells whether an execution may group by the row, and EXPLAIN ANALYZE whether it did.
 */
public class BuildRowGroupTest extends AbstractCairoTest {
    private static final String BY_KEYS = "grouped by: keys";
    private static final String BY_ROW = "grouped by: build row";
    private static final String PLANNED = "groups: by build row where join keys are unique";
    private static final String PLANNED_FAR_APART = PLANNED + " and far apart";

    @Test
    public void testBuildsThatNumberNoRows() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // two rows of a key
            assertWay(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN twice d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f LEFT JOIN twice d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f RIGHT JOIN twice d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            // the row with a NULL key and the rows without a match may have the same values
            assertWay(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f LEFT JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_KEYS, "SELECT d.id, d.name, sum(f.v) s FROM f FULL JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            // which an INNER and a RIGHT join do not have
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f RIGHT JOIN nulls d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
        });
    }

    @Test
    public void testChangedDataChangesTheWay() throws Exception {
        assertOnWorkers((compiler, context) -> {
            assertChangingWay("SELECT d.id, d.name, count(*) c, sum(f.v) s FROM f JOIN g d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            assertChangingWay("SELECT d.id, d.name, g.name n, count(*) c, sum(f.v) s FROM f JOIN d ON f.did = d.id LEFT JOIN g ON d.id = g.id GROUP BY d.id, d.name, g.name", compiler, context);
            assertChangingWay("SELECT d.id, e.name, count(*) c, sum(f.v) s FROM f JOIN d ON f.did = d.id LEFT JOIN g ON d.id = g.id LEFT JOIN e ON g.z = e.id GROUP BY d.id, e.name", compiler, context);
        });
    }

    @Test
    public void testComputedKeys() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // the GROUP BY has the value that the join compares
            assertWay(BY_ROW, "SELECT d.far * 2 k, sum(f.v) s FROM f JOIN d ON f.far = d.far * 2 GROUP BY k", compiler, context);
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
            assertWay(BY_ROW, "SELECT d.id, sum(f.v) s FROM f JOIN nulls d ON f.did = coalesce(d.id, 5) GROUP BY d.id", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, sum(f.v) s FROM f RIGHT JOIN nulls d ON f.did = coalesce(d.id, 5) GROUP BY d.id", compiler, context);
        });
    }

    @Test
    public void testEveryJoinKind() throws Exception {
        assertOnWorkers((compiler, context) -> {
            for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                final String from = " FROM f " + join + " d ON f.did = d.id ";
                assertWay(BY_ROW, "SELECT d.id, d.name, count(*) c, count(f.v) n, sum(f.v) s, min(f.v) lo, max(f.w) hi" + from + "GROUP BY d.id, d.name", compiler, context);
                assertWay(BY_ROW, "SELECT d.name, d.id, d.s, d.p, d.e, count_distinct(f.z) n, avg(f.w) a" + from + "GROUP BY d.name, d.id, d.s, d.p, d.e", compiler, context);
                // the aggregates read keys and other columns of the build too
                assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v + d.id) s, max(d.name) m, sum(d.z) z" + from + "GROUP BY d.id, d.name", compiler, context);
                // rows of the build without a match, and an input without rows
                assertWay(BY_ROW, "SELECT d.id, d.name, count(f.v) c FROM (SELECT * FROM f WHERE v < 40) f " + join + " d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
                assertRows("SELECT d.id, d.name, count(f.v) c FROM f " + join + " (SELECT * FROM d WHERE id < 0) d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
                assertRows("SELECT d.id, d.name, count(f.v) c FROM (SELECT * FROM f WHERE v < 0) f " + join + " d ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            }
            // the join chooses the input that it builds
            assertRows("SELECT d.id, d.name, count(f.v) c FROM d LEFT JOIN f ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
            assertRows("SELECT d.id, d.name, count(f.v) c FROM (SELECT * FROM d WHERE z = 1) d LEFT JOIN f ON f.did = d.id GROUP BY d.id, d.name", compiler, context);
        });
    }

    @Test
    public void testKeysThatAreNoRow() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // without the key of the join, or with a column of the probing input
            assertUnplanned("SELECT d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.name", compiler, context);
            assertUnplanned("SELECT d.id, f.z, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, f.z", compiler, context);
            // the rows of a LEFT join have the key of the probing input where nothing matches
            assertUnplanned("SELECT f.did, sum(f.v) s FROM f LEFT JOIN d ON f.did = d.id GROUP BY f.did", compiler, context);
            // a computed key
            assertUnplanned("SELECT d.id, upper(d.name) n, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, n", compiler, context);
            // the probing side has equal values of another type, and other symbol keys
            assertUnplanned("SELECT f.name, sum(f.v) s FROM f JOIN texts d ON f.name = d.t GROUP BY f.name", compiler, context);
            assertUnplanned("SELECT f.s, sum(f.v) t FROM f JOIN syms d ON f.s = d.s GROUP BY f.s", compiler, context);
            // values that compare equal and group apart
            assertRows("SELECT f.w, sum(f.v) t FROM f JOIN zeros d ON f.w = d.w GROUP BY f.w", compiler, context);
            assertRows("SELECT d.w, sum(f.v) t FROM f JOIN zeros d ON f.w = d.w GROUP BY d.w", compiler, context);
            // sets of keys
            assertUnplanned("SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY ROLLUP(d.id, d.name)", compiler, context);
        });
    }

    @Test
    public void testKeyOfTheJoinAlone() throws Exception {
        assertOnWorkers((compiler, context) -> {
            // integers that lie near each other find their groups as fast as the numbers of the rows do
            for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                assertWay(BY_KEYS, PLANNED_FAR_APART, "SELECT d.id, count(*) c FROM f " + join + " d ON f.did = d.id GROUP BY d.id", compiler, context);
                assertWay(BY_ROW, PLANNED_FAR_APART, "SELECT d.far, count(*) c FROM f " + join + " d ON f.far = d.far GROUP BY d.far", compiler, context);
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
            assertWay(BY_ROW, "SELECT f.did, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY f.did, d.name", compiler, context);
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
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, d.name HAVING sum(f.v) > 50_000", compiler, context);
            assertWay(BY_ROW, "SELECT d.id, d.name, sum(f.v) s FROM f JOIN d ON f.did = d.id GROUP BY d.id, d.name ORDER BY s DESC, d.id LIMIT 10", compiler, context);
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
            assertRows(
                    from + "WHERE NOT EXISTS (SELECT 1 FROM syms c WHERE c.s = d.s AND c.n > 2) GROUP BY d.id, d.name",
                    from + "WHERE d.s NOT IN ('s3', 's4', 's5', 's6') GROUP BY d.id, d.name",
                    compiler,
                    context
            );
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
            assertUnplanned("SELECT d.id, c.n, sum(f.v) t " + d + "LEFT JOIN syms c ON d.s = c.s GROUP BY ROLLUP(d.id, c.n)", compiler, context);
            // step 1 uses BuildSide.SMALLER where only the larger master carries the join column for step 2;
            // the smaller slave is built without row numbers, so step 2 must also drop row numbers and not defer NULLs
            engine(context).execute("CREATE TABLE big_z AS (SELECT x::INT id, ((x % 20) + 1)::INT z FROM long_sequence(1_000))", context);
            engine(context).execute("CREATE TABLE small_v AS (SELECT x::INT id, (x * 10)::LONG v FROM long_sequence(100))", context);
            try {
                assertWay(BY_KEYS, "SELECT big_z.id, e.name, sum(small_v.v) t FROM big_z FULL JOIN small_v ON big_z.id = small_v.id LEFT JOIN e ON big_z.z = e.id GROUP BY big_z.id, e.name", compiler, context);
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
    private static void assertChangingWay(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        engine(context).execute("CREATE TABLE g AS (SELECT * FROM d WHERE id <= 300)", context);
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursorFactory analysis = compiler.compile("EXPLAIN ANALYZE " + sql, context).getRecordCursorFactory()
        ) {
            for (int i = 0; i < 4; i++) {
                // the second execution finds two rows of some keys, the third has the first ones again
                final boolean isTwice = i % 2 == 1;
                if (i > 0) {
                    context.setQueryEngine(QueryEngine.LEGACY);
                    engine(context).execute("TRUNCATE TABLE g", context);
                    engine(context).execute("INSERT INTO g SELECT * FROM d WHERE id <= 300", context);
                    if (isTwice) {
                        engine(context).execute("INSERT INTO g SELECT id, 'other', s, z, p, e, far FROM d WHERE id <= 20", context);
                    }
                }
                final String expected = rows(QueryEngine.LEGACY, sql, compiler, context);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals(expected, rows(factory, context));
                TestUtils.assertContains(rows(analysis, context), isTwice ? BY_KEYS : BY_ROW);
            }
        }
        context.setQueryEngine(QueryEngine.LEGACY);
        engine(context).execute("DROP TABLE g", context);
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
        assertRows(sql, sql, compiler, context);
    }

    /**
     * Expects the rows that LEGACY returns for {@code reference}.
     */
    private static void assertRows(String sql, String reference, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        TestUtils.assertEquals(sql, rows(QueryEngine.LEGACY, reference, compiler, context), rows(QueryEngine.BATCH, sql, compiler, context));
    }

    /**
     * Expects a plan that groups by the keys alone, and the rows of LEGACY.
     */
    private static void assertUnplanned(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertRows(sql, compiler, context);
        TestUtils.assertNotContains(rows(QueryEngine.BATCH, "EXPLAIN " + sql, compiler, context), PLANNED);
    }

    /**
     * Expects an execution that groups as {@code way} says, and the rows of LEGACY.
     */
    private static void assertWay(String way, String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertWay(way, PLANNED, sql, compiler, context);
    }

    private static void assertWay(String way, String planned, String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        assertRows(sql, compiler, context);
        TestUtils.assertContains(rows(QueryEngine.BATCH, "EXPLAIN " + sql, compiler, context), planned);
        final String analysis = rows(QueryEngine.BATCH, "EXPLAIN ANALYZE " + sql, compiler, context);
        if (!analysis.contains(way)) {
            throw new AssertionError(sql + "\n" + analysis);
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

    private static String rows(QueryEngine queryEngine, String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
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

    @FunctionalInterface
    private interface WorkerTest {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
