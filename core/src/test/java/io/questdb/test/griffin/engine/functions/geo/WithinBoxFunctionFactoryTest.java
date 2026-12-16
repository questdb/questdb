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

package io.questdb.test.griffin.engine.functions.geo;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestTimestampDriftFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.engine.functions.test.SubQueryWorkerCloneAssert;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import java.util.Arrays;

public class WithinBoxFunctionFactoryTest extends AbstractSpatialFilterTest {
    // the box of the bind-variable tests, ($1, $2) to ($3, $4), as plain comparisons over p.x and p.y
    private static final String BOUND_BOX = "p.x >= -10.0 AND p.x <= 30.0 AND p.y >= -20.0 AND p.y <= 40.0";
    // geo_within_radius_latlon(p.lat, p.lon, $1, $2, $5), the circle of 3_000_000 meters around (-10, -20), as the
    // equirectangular distance its javadoc defines
    private static final String LATLON_CIRCLE = "((p.lon + 20.0) * (111320.0 * cos(radians(-10.0)))) * ((p.lon + 20.0) * (111320.0 * cos(radians(-10.0))))"
            + " + ((p.lat + 10.0) * 111320.0) * ((p.lat + 10.0) * 111320.0) <= 3000000.0 * 3000000.0";
    private static final String SPATIAL_BOX = "within_box(p.x, p.y, $1, $2, $3, $4)";

    @Test
    public void testInWhereClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (5.0, 5.0)");
            execute("insert into points values (-1.0, 5.0)");
            execute("insert into points values (5.0, 11.0)");
            execute("insert into points values (0.0, 0.0)");

            assertQuery("select x, y from points where within_box(x, y, 0.0, 0.0, 10.0, 10.0)")
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            5.0\t5.0
                            0.0\t0.0
                            """);
        });
    }

    @Test
    public void testInfinity() throws Exception {
        // Note: QuestDB's division converts Infinity to NaN (see DivDoubleFunctionFactory),
        // so 1.0/0.0 produces NaN, not Infinity. These tests verify NaN handling.
        assertQuery("select within_box(1.0/0.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
        assertQuery("select within_box(-1.0/0.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testInvertedBoxX() throws Exception {
        // min_x > max_x should return false
        assertQuery("select within_box(5.0, 5.0, 10.0, 0.0, 0.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testInvertedBoxY() throws Exception {
        // min_y > max_y should return false
        assertQuery("select within_box(5.0, 5.0, 0.0, 10.0, 10.0, 0.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testNaNMaxX() throws Exception {
        assertQuery("select within_box(5.0, 5.0, 0.0, 0.0, NaN, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testNaNMaxY() throws Exception {
        assertQuery("select within_box(5.0, 5.0, 0.0, 0.0, 10.0, NaN)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testNaNMinX() throws Exception {
        assertQuery("select within_box(5.0, 5.0, NaN, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testNaNMinY() throws Exception {
        assertQuery("select within_box(5.0, 5.0, 0.0, NaN, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testNaNX() throws Exception {
        assertQuery("select within_box(NaN, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testNaNY() throws Exception {
        assertQuery("select within_box(5.0, NaN, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testNegativeCoordinates() throws Exception {
        assertQuery("select within_box(-5.0, -5.0, -10.0, -10.0, 0.0, 0.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
        assertQuery("select within_box(-15.0, -5.0, -10.0, -10.0, 0.0, 0.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testConstantBoxInvertedReturnsEmpty() throws Exception {
        // Inverted box (minX > maxX) should be optimized to constant false
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (5.0, 5.0)");

            // Query plan should show constant false (the function is optimized away)
            assertQuery("select * from points where within_box(x, y, 10.0, 0.0, 0.0, 10.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Empty table
                            """);
        });
    }

    @Test
    public void testPointInsideBox() throws Exception {
        assertQuery("select within_box(5.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
    }

    @Test
    public void testPointOnCorner() throws Exception {
        assertQuery("select within_box(0.0, 0.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
        assertQuery("select within_box(10.0, 10.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
        assertQuery("select within_box(0.0, 10.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
        assertQuery("select within_box(10.0, 0.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
    }

    @Test
    public void testPointOnMaxXBoundary() throws Exception {
        assertQuery("select within_box(10.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
    }

    @Test
    public void testPointOnMaxYBoundary() throws Exception {
        assertQuery("select within_box(5.0, 10.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
    }

    @Test
    public void testPointOnMinXBoundary() throws Exception {
        assertQuery("select within_box(0.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
    }

    @Test
    public void testPointOnMinYBoundary() throws Exception {
        assertQuery("select within_box(5.0, 0.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
    }

    @Test
    public void testPointOutsideBoxAbove() throws Exception {
        assertQuery("select within_box(5.0, 11.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testPointOutsideBoxBelow() throws Exception {
        assertQuery("select within_box(5.0, -1.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testPointOutsideBoxLeft() throws Exception {
        assertQuery("select within_box(-1.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testPointOutsideBoxRight() throws Exception {
        assertQuery("select within_box(11.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testVerySmallDifferences() throws Exception {
        assertQuery("select within_box(1.0000000001, 1.0, 1.0, 1.0, 2.0, 2.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
        assertQuery("select within_box(0.9999999999, 1.0, 1.0, 1.0, 2.0, 2.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testWithNullValuesInTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (5.0, 5.0)");
            execute("insert into points values (null, 5.0)");
            execute("insert into points values (5.0, null)");

            assertQuery("select x, y, within_box(x, y, 0.0, 0.0, 10.0, 10.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tinside
                            5.0\t5.0\ttrue
                            null\t5.0\tfalse
                            5.0\tnull\tfalse
                            """);
        });
    }

    @Test
    public void testWithTableData() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (5.0, 5.0)");
            execute("insert into points values (-1.0, 5.0)");
            execute("insert into points values (5.0, 11.0)");
            execute("insert into points values (0.0, 0.0)");

            assertQuery("select x, y, within_box(x, y, 0.0, 0.0, 10.0, 10.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tinside
                            5.0\t5.0\ttrue
                            -1.0\t5.0\tfalse
                            5.0\t11.0\tfalse
                            0.0\t0.0\ttrue
                            """);
        });
    }

    @Test
    public void testZeroSizedBox() throws Exception {
        // Point exactly at zero-sized box location
        assertQuery("select within_box(5.0, 5.0, 5.0, 5.0, 5.0, 5.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
        // Point not at zero-sized box location
        assertQuery("select within_box(5.0, 5.0, 6.0, 6.0, 6.0, 6.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
    }

    @Test
    public void testConstantBoxNaNMinX() throws Exception {
        // Constant box with NaN should be optimized to constant false
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (5.0, 5.0)");

            // Query plan should show constant false (the function is optimized away)
            assertQuery("select * from points where within_box(x, y, NaN, 0.0, 10.0, 10.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Empty table
                            """);

            // Should return no rows
            assertQuery("select * from points where within_box(x, y, NaN, 0.0, 10.0, 10.0)")
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            """);
        });
    }

    @Test
    public void testConstantBoxOptimization() throws Exception {
        // Verify that constant box uses optimized function (shows literal values in plan)
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");

            // Plan should show constant box values, not function references
            assertQuery("select * from points where within_box(x, y, 0.0, 0.0, 10.0, 10.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: within_box(x,y,0.0,0.0,10.0,10.0)
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: points
                            """);
        });
    }

    @Test
    public void testDynamicBoxUsesGeneralFunction() throws Exception {
        // When box params come from columns, use general function
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double, minX double, minY double, maxX double, maxY double)");
            execute("insert into points values (5.0, 5.0, 0.0, 0.0, 10.0, 10.0)");
            execute("insert into points values (15.0, 5.0, 0.0, 0.0, 10.0, 10.0)");

            assertQuery("select *, within_box(x, y, minX, minY, maxX, maxY) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tminX\tminY\tmaxX\tmaxY\tinside
                            5.0\t5.0\t0.0\t0.0\t10.0\t10.0\ttrue
                            15.0\t5.0\t0.0\t0.0\t10.0\t10.0\tfalse
                            """);
        });
    }

    // Tests for constant box optimization

    @Test
    public void testNegativeZero() throws Exception {
        // Edge case: -0.0 on exact boundary returns false due to branchless bit comparison.
        // This is documented behavior - -0.0 has sign bit 1, making (x - minX) = -0.0 appear negative.
        // In practice, this edge case is extremely rare and acceptable for performance.
        assertQuery("select within_box(-0.0, 5.0, 0.0, 0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\nfalse\n");
        // -0.0 in box bounds works correctly when point is clearly inside
        assertQuery("select within_box(5.0, 5.0, -0.0, -0.0, 10.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_box\ntrue\n");
    }

    @Test
    public void testParallelFilter() throws Exception {
        // Create large dataset with random coordinates in range [-100, 100]
        execute("create table points as (" +
                "select " +
                "  (rnd_double() * 200 - 100) x, " +
                "  (rnd_double() * 200 - 100) y " +
                "from long_sequence(1000000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        // Query with within_box filter - box from (0,0) to (50,50)
                        String sql = "select count(*) from points where within_box(x, y, 0.0, 0.0, 50.0, 50.0)";

                        // Verify the query plan shows parallel execution
                        assertQuery(sql)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .assertsPlan("""
                                        Count
                                            Async Filter workers: 4
                                              filter: within_box(x,y,0.0,0.0,50.0,50.0)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: points
                                        """);

                        // Run query and verify results are consistent (run twice, compare)
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                sql,
                                sql,
                                LOG
                        );
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testParallelFilterVerifyCorrectness() throws Exception {
        // Create dataset and verify within_box gives same results as manual bounds check
        execute("create table points as (" +
                "select " +
                "  (rnd_double() * 200 - 100) x, " +
                "  (rnd_double() * 200 - 100) y " +
                "from long_sequence(100000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        // Compare within_box result with equivalent manual bounds check
                        String geoWithinBoxQuery = "select count(*) from points where within_box(x, y, 0.0, 0.0, 50.0, 50.0)";
                        String manualBoundsQuery = "select count(*) from points where x >= 0.0 and x <= 50.0 and y >= 0.0 and y <= 50.0";

                        // Both queries should return the same count
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                geoWithinBoxQuery,
                                manualBoundsQuery,
                                LOG
                        );
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testParallelFilterWithNullValues() throws Exception {
        // Create dataset where some rows have null x or y values
        execute("create table points as (" +
                "select " +
                "  case when x % 10 = 0 then null else (rnd_double() * 200 - 100) end x, " +
                "  case when x % 7 = 0 then null else (rnd_double() * 200 - 100) end y " +
                "from long_sequence(1000000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select count(*) from points where within_box(x, y, 0.0, 0.0, 50.0, 50.0)";

                        // Run query and verify results are consistent
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                sql,
                                sql,
                                LOG
                        );
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testJoinWithZonesTable() throws Exception {
        assertMemoryLeak(() -> {
            // Create zones table with named regions
            execute("create table zones (zone_name symbol, min_x double, min_y double, max_x double, max_y double)");
            execute("insert into zones values ('zone_a', 0.0, 0.0, 10.0, 10.0)");
            execute("insert into zones values ('zone_b', 20.0, 20.0, 30.0, 30.0)");
            execute("insert into zones values ('zone_c', -10.0, -10.0, -5.0, -5.0)");

            // Create points table
            execute("create table points (point_id symbol, x double, y double)");
            execute("insert into points values ('p1', 5.0, 5.0)");     // in zone_a
            execute("insert into points values ('p2', 25.0, 25.0)");   // in zone_b
            execute("insert into points values ('p3', -7.0, -7.0)");   // in zone_c
            execute("insert into points values ('p4', 15.0, 15.0)");   // in no zone
            execute("insert into points values ('p5', 0.0, 0.0)");     // on zone_a boundary

            // Join points with zones using within_box
            assertQuery("select p.point_id, p.x, p.y, z.zone_name " +
                    "from points p " +
                    "join zones z on within_box(p.x, p.y, z.min_x, z.min_y, z.max_x, z.max_y) " +
                    "order by p.point_id")
                    .noLeakCheck()
                    .returns("""
                            point_id\tx\ty\tzone_name
                            p1\t5.0\t5.0\tzone_a
                            p2\t25.0\t25.0\tzone_b
                            p3\t-7.0\t-7.0\tzone_c
                            p5\t0.0\t0.0\tzone_a
                            """);
        });
    }

    @Test
    public void testCrossJoinWithZonesFilter() throws Exception {
        assertMemoryLeak(() -> {
            // Create zones table
            execute("create table zones (zone_name symbol, min_x double, min_y double, max_x double, max_y double)");
            execute("insert into zones values ('north', 0.0, 50.0, 100.0, 100.0)");
            execute("insert into zones values ('south', 0.0, 0.0, 100.0, 50.0)");

            // Create points table
            execute("create table points (point_id symbol, x double, y double)");
            execute("insert into points values ('p1', 25.0, 75.0)");   // in north
            execute("insert into points values ('p2', 25.0, 25.0)");   // in south
            execute("insert into points values ('p3', 50.0, 50.0)");   // on boundary (in both due to inclusive)

            // Cross join with filter - point on boundary should appear in both zones
            assertQuery("select p.point_id, z.zone_name " +
                    "from points p, zones z " +
                    "where within_box(p.x, p.y, z.min_x, z.min_y, z.max_x, z.max_y) " +
                    "order by p.point_id, z.zone_name")
                    .noLeakCheck()
                    .returns("""
                            point_id\tzone_name
                            p1\tnorth
                            p2\tsouth
                            p3\tnorth
                            p3\tsouth
                            """);
        });
    }

    @Test
    public void testLeftJoinWithZones() throws Exception {
        assertMemoryLeak(() -> {
            // Create zones table
            execute("create table zones (zone_name symbol, min_x double, min_y double, max_x double, max_y double)");
            execute("insert into zones values ('zone_a', 0.0, 0.0, 10.0, 10.0)");

            // Create points table with some points outside any zone
            execute("create table points (point_id symbol, x double, y double)");
            execute("insert into points values ('inside', 5.0, 5.0)");
            execute("insert into points values ('outside', 50.0, 50.0)");

            // Left join to see which points have matching zones
            assertQuery("select p.point_id, z.zone_name " +
                    "from points p " +
                    "left join zones z on within_box(p.x, p.y, z.min_x, z.min_y, z.max_x, z.max_y) " +
                    "order by p.point_id")
                    .noLeakCheck()
                    .returns("""
                            point_id\tzone_name
                            inside\tzone_a
                            outside\t
                            """);
        });
    }

    @Test
    public void testBindVariableFilterContexts() throws Exception {
        // A within_box() filter over bind variables runs in parallel in every context that reads a filtered scan, as on
        // the PR base, and the parallel operators above it take it over: GROUP BY, ORDER BY ... LIMIT, WINDOW JOIN,
        // HORIZON JOIN and the slave of a filtered ASOF JOIN. now() in a bound, within_radius() and
        // geo_within_radius_latlon() do the same. SAMPLE BY, DISTINCT, LATEST ON and a GROUP BY over a hash JOIN
        // read the stability within an execution, which the spatial functions do not claim for a bind variable, so they
        // keep the plans of the PR base. Each query returns the rows of the same query with the spatial call written as
        // plain comparisons of the bound values.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            bindBounds(ctx.getBindVariableService());
            // a query over the filter, then the fragments of its plan
            final String[][] contexts = {
                    {"SELECT p.ts, p.k, p.x, p.y FROM points p WHERE %s", "Async Filter workers: 4\n  filter: within_box("},
                    {"SELECT ts, x FROM (SELECT p.ts, p.k, p.x, p.y FROM points p WHERE %s)", "Async Filter workers: 4"},
                    {"WITH w AS (SELECT p.ts, p.k, p.x, p.y FROM points p WHERE %s) SELECT * FROM w", "Async Filter workers: 4"},
                    {"SELECT p.ts, p.k, p.x, d.grp FROM (SELECT * FROM points p WHERE %s) p JOIN dim d ON p.k = d.k", "Hash Join Light", "Async Filter workers: 4"},
                    {"SELECT d.k, d.grp, p.ts, p.x FROM dim d JOIN (SELECT * FROM points p WHERE %s) p ON d.k = p.k", "Hash Join Light", "Async Filter workers: 4"},
                    {"SELECT q.ts, q.k, q.bid, p.x FROM quotes q ASOF JOIN (SELECT * FROM points p WHERE %s) p ON (k)", "Filtered AsOf Join Fast\n      filter: within_box("},
                    {"SELECT p.k, count() c, sum(p.x) s FROM points p WHERE %s GROUP BY p.k ORDER BY 1", "Async Group By workers: 4"},
                    {"SELECT p.ts, p.k, p.x FROM points p WHERE %s ORDER BY p.x DESC, p.ts LIMIT 3", "Async Top K lo: 3 workers: 4"},
                    {"SELECT p.ts, p.k, p.x FROM points p WHERE %s LIMIT -3", "Async Filter workers: 4\n      limit: 3"},
                    {"SELECT p.ts, p.k, row_number() OVER (PARTITION BY p.k ORDER BY p.ts) rn FROM points p WHERE %s", "Window", "Async Filter workers: 4"},
                    {"SELECT p.k, p.x FROM points p WHERE %1$s UNION SELECT p.k, p.x FROM points p WHERE %1$s AND p.y > 0", "Union", "Async Filter workers: 4"},
                    {"SELECT p.k, p.x FROM points p WHERE %1$s EXCEPT SELECT p.k, p.x FROM points p WHERE %1$s AND p.y > 0", "Except", "Async Filter workers: 4"},
                    {"SELECT p.k, p.x FROM points p WHERE %1$s INTERSECT SELECT p.k, p.x FROM points p WHERE %1$s AND p.y > 0", "Intersect", "Async Filter workers: 4"},
                    {
                            "SELECT p.ts, p.k, p.x, sum(q.bid) sb FROM points p WINDOW JOIN quotes q ON (k) "
                                    + "RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING WHERE %s",
                            "Async Window Fast Join workers: 4",
                            "master filter: within_box("
                    },
                    {
                            "SELECT h.offset, p.k, count() c, avg(q.bid) ab FROM points p HORIZON JOIN quotes q ON (p.k = q.k) "
                                    + "LIST (0s, 1s) AS h WHERE %s ORDER BY 1, 2",
                            "Async Horizon Join workers: 4"
                    },
            };
            for (String[] context : contexts) {
                assertSpatialFilter(
                        compiler,
                        ctx,
                        context[0].formatted(SPATIAL_BOX),
                        context[0].formatted(BOUND_BOX),
                        Arrays.copyOfRange(context, 1, context.length)
                );
            }
            assertQuery("SELECT p.ts, p.k, p.x, p.y FROM points p WHERE " + SPATIAL_BOX)
                    .withContext(ctx)
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 4
                              filter: within_box(x,y,$0::double,$1::double,$2::double,$3::double)
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: points
                            """);

            // now() in a bound, within_radius() and geo_within_radius_latlon(), alone and taken over by GROUP BY
            final String[][] filters = {
                    {"within_box(p.x, p.y, now()::LONG * 0.0 - 10.0, -20.0, 30.0, 40.0)", BOUND_BOX},
                    {"within_radius(p.x, p.y, $1, $2, $3)", "(p.x + 10.0) * (p.x + 10.0) + (p.y + 20.0) * (p.y + 20.0) <= 900.0"},
                    {"geo_within_radius_latlon(p.lat, p.lon, $1, $2, $5)", LATLON_CIRCLE},
            };
            for (String[] filter : filters) {
                assertSpatialFilter(
                        compiler,
                        ctx,
                        "SELECT p.ts, p.k, p.lat, p.lon FROM points p WHERE " + filter[0],
                        "SELECT p.ts, p.k, p.lat, p.lon FROM points p WHERE " + filter[1],
                        "Async Filter workers: 4\n"
                );
                assertSpatialFilter(
                        compiler,
                        ctx,
                        "SELECT p.k, count() c FROM points p WHERE " + filter[0] + " GROUP BY p.k ORDER BY 1",
                        "SELECT p.k, count() c FROM points p WHERE " + filter[1] + " GROUP BY p.k ORDER BY 1",
                        "Async Group By workers: 4"
                );
            }

            // a query that reads the stability within an execution, the fragment of its plan, and the fragment the
            // plan shows for the same call over constant bounds, which is stable within an execution
            final String[][] executionStabilityContexts = {
                    {"SELECT p.ts, count() c FROM points p WHERE %s SAMPLE BY 1h", "Async Group By workers: 4", "Stream Group By"},
                    {"SELECT DISTINCT p.ts FROM points p WHERE %s ORDER BY 1 LIMIT 5", "Async Group By workers: 4", "Stream Group By"},
                    {
                            "SELECT d.grp, count() c FROM points p JOIN dim d ON p.k = d.k WHERE %s GROUP BY d.grp ORDER BY 1",
                            "GroupBy vectorized: false",
                            "Hash Join Group By"
                    },
            };
            final StringSink expected = new StringSink();
            for (String[] context : executionStabilityContexts) {
                TestUtils.printSql(compiler, ctx, context[0].formatted(BOUND_BOX), expected);
                assertQuery(context[0].formatted(SPATIAL_BOX))
                        .withContext(ctx)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withPlanContaining(context[1])
                        .withPlanNotContaining(context[2])
                        .returns(expected.toString());
            }
            assertQuery("SELECT d.grp, count() c FROM points p JOIN dim d ON p.k = d.k WHERE " + SPATIAL_BOX + " GROUP BY d.grp ORDER BY 1")
                    .withContext(ctx)
                    .noLeakCheck()
                    .assertsPlanContaining("Hash Join Light", "Async Filter workers: 4");
            // LATEST ON filters each partition key's rows itself, with or without bind variables
            assertSpatialFilter(
                    compiler,
                    ctx,
                    "SELECT p.ts, p.k, p.x FROM points p WHERE " + SPATIAL_BOX + " LATEST ON ts PARTITION BY k",
                    "SELECT p.ts, p.k, p.x FROM points p WHERE " + BOUND_BOX + " LATEST ON ts PARTITION BY k",
                    "LatestByDeferredListValuesFiltered\n      filter: within_box("
            );
            ctx.getBindVariableService().clear();
        });
    }

    @Test
    public void testBindVariableFilterDataShapes() throws Exception {
        // A within_box() filter over bind variables runs in parallel over an empty table, an interval without rows, a
        // single row, all-NULL coordinates, the 2_000 rows of points in page frames of 100 rows, and 100_000 rows in
        // page frames of the default size.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            execute(compiler, "CREATE TABLE empty_points (ts TIMESTAMP, x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", ctx);
            execute(compiler, "CREATE TABLE one_point (ts TIMESTAMP, x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", ctx);
            execute(compiler, "INSERT INTO one_point VALUES ('2024-01-01T00:00:00.000000Z', 5.0, 5.0)", ctx);
            execute(
                    compiler,
                    "CREATE TABLE null_points AS (SELECT ts, NULL::DOUBLE x, NULL::DOUBLE y FROM points) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL",
                    ctx
            );
            bindBounds(ctx.getBindVariableService());
            final String[][] shapes = {
                    {"SELECT * FROM empty_points p WHERE %s", "ts\tx\ty\n"},
                    {"SELECT p.ts, p.x, p.y FROM points p WHERE p.ts IN '2030' AND %s", "ts\tx\ty\n"},
                    {"SELECT * FROM one_point p WHERE %s", "ts\tx\ty\n2024-01-01T00:00:00.000000Z\t5.0\t5.0\n"},
                    {"SELECT * FROM null_points p WHERE %s", "ts\tx\ty\n"},
            };
            for (String[] shape : shapes) {
                assertQuery(shape[0].formatted(SPATIAL_BOX))
                        .withContext(ctx)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Async Filter workers: 4\n")
                        .returns(shape[1]);
            }
            assertSpatialFilter(
                    compiler,
                    ctx,
                    "SELECT * FROM points p WHERE " + SPATIAL_BOX,
                    "SELECT * FROM points p WHERE " + BOUND_BOX,
                    "Async Filter workers: 4\n"
            );
            ctx.getBindVariableService().clear();
        });
        runWithPool(WORKER_COUNT, 1_000_000, (compiler, ctx) -> {
            execute(
                    compiler,
                    """
                            CREATE TABLE big_points AS (
                                SELECT timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                       ((x * 37) % 200) - 100.0 x,
                                       ((x * 53) % 200) - 100.0 y
                                FROM long_sequence(100_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                            """,
                    ctx
            );
            bindBounds(ctx.getBindVariableService());
            assertSpatialFilter(
                    compiler,
                    ctx,
                    "SELECT * FROM big_points p WHERE " + SPATIAL_BOX,
                    "SELECT * FROM big_points p WHERE " + BOUND_BOX,
                    "Async Filter workers: 4\n"
            );
            ctx.getBindVariableService().clear();
        });
    }

    @Test
    public void testBindVariableFilterExecutionModes() throws Exception {
        // A within_box() filter over bind variables runs in parallel with JIT on and off, as the JIT declines the
        // spatial call, with one worker and with four, in page frames of 100 rows and of the default size, over native
        // and Parquet partitions, a table without partitions, a WAL table, and a column added after the table held
        // rows, whose earlier rows read NULL and fail the filter. With parallel filters off it runs serially. Every
        // query returns the rows of the spatial call written as plain comparisons of the bound values.
        for (int workerCount : new int[]{1, WORKER_COUNT}) {
            for (int pageFrameMaxRows : new int[]{100, 1_000_000}) {
                runWithPool(workerCount, pageFrameMaxRows, (compiler, ctx) -> {
                    createPoints(compiler, ctx);
                    execute(compiler, "CREATE TABLE points_np AS (SELECT * FROM points)", ctx);
                    execute(compiler, "CREATE TABLE points_pq AS (SELECT * FROM points) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", ctx);
                    execute(compiler, "ALTER TABLE points_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T04:00:00.000000Z'", ctx);
                    execute(compiler, "CREATE TABLE points_wal AS (SELECT * FROM points) TIMESTAMP(ts) PARTITION BY HOUR WAL", ctx);
                    drainWalQueue();
                    execute(compiler, "CREATE TABLE points_added AS (SELECT * FROM points) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", ctx);
                    execute(compiler, "ALTER TABLE points_added ADD COLUMN x2 DOUBLE", ctx);
                    execute(
                            compiler,
                            "INSERT INTO points_added (ts, k, x, y, lat, lon, s, x2) SELECT dateadd('h', 6, ts), k, x, y, lat, lon, s, x FROM points",
                            ctx
                    );
                    bindBounds(ctx.getBindVariableService());
                    final String asyncFilter = "Async Filter workers: " + workerCount + '\n';
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        ctx.setJitMode(jitMode);
                        for (String table : new String[]{"points", "points_np", "points_pq", "points_wal"}) {
                            assertSpatialFilter(
                                    compiler,
                                    ctx,
                                    "SELECT * FROM " + table + " p WHERE " + SPATIAL_BOX,
                                    "SELECT * FROM " + table + " p WHERE " + BOUND_BOX,
                                    asyncFilter
                            );
                        }
                        assertSpatialFilter(
                                compiler,
                                ctx,
                                "SELECT * FROM points_added p WHERE within_box(p.x2, p.y, $1, $2, $3, $4)",
                                "SELECT * FROM points_added p WHERE p.x2 >= -10.0 AND p.x2 <= 30.0 AND p.y >= -20.0 AND p.y <= 40.0",
                                asyncFilter
                        );
                    }
                    ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    ctx.setParallelFilterEnabled(false);
                    final StringSink expected = new StringSink();
                    TestUtils.printSql(compiler, ctx, "SELECT * FROM points p WHERE " + BOUND_BOX, expected);
                    assertQuery("SELECT * FROM points p WHERE " + SPATIAL_BOX)
                            .withContext(ctx)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Filter filter: within_box(")
                            .withPlanNotContaining("Async")
                            .returns(expected.toString());
                    ctx.setParallelFilterEnabled(true);
                    ctx.getBindVariableService().clear();
                    for (String table : new String[]{"points", "dim", "quotes", "src2", "points_np", "points_pq", "points_wal", "points_added"}) {
                        execute(compiler, "DROP TABLE " + table, ctx);
                    }
                    drainWalQueue();
                });
            }
        }
    }

    @Test
    public void testBindVariableFilterGates() throws Exception {
        // A within_box() filter over bind variables reaches the parallel filter at each of its gates, as on the PR base:
        // the post-join filter over a WINDOW JOIN ... ON false, the residual of a covering index, a symbol pattern over a
        // covering index, and a symbol pattern over a non-covering index, whose factory filters its scan route in
        // parallel when the residual is thread-safe and gives way to a parallel filter over the table when it is not.
        // A SPLICE JOIN side over a covering index keeps that parallel filter, which supplies the random access the
        // join needs, and copies no rows. With parallel filters off each gate runs serially. Every query returns the
        // rows of its spatial call written as plain comparisons of the bound values.
        runWithPool((compiler, ctx) -> {
            createGateTables(compiler, ctx);
            bindBounds(ctx.getBindVariableService());
            // the query, its reference, then the fragments of its plan; b.v runs from 2 to 1_000
            final String[][] gates = {
                    {
                            "SELECT a.id, avg(b.v) FROM a WINDOW JOIN b ON false RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING "
                                    + "WHERE within_box(CASE WHEN 0 < (SELECT v FROM b ORDER BY v DESC LIMIT 1) THEN 1.0 ELSE 0.0 END, 0.5, $1, $2, $3, $4)",
                            "SELECT a.id, avg(b.v) FROM a WINDOW JOIN b ON false RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING",
                            "Async Filter workers: 4\n  filter: within_box(",
                            "ExtraNullColumnRecord"
                    },
                    {
                            "SELECT x, y FROM cov WHERE sym = 'alpha' AND within_box(x, y, $1, $2, $3, $4)",
                            "SELECT x, y FROM cov WHERE sym = 'alpha' AND x >= -10.0 AND x <= 30.0 AND y >= -20.0 AND y <= 40.0",
                            "Async Filter workers: 4\n      filter: within_box(",
                            "CoveringIndex on: sym with: x, y"
                    },
                    {
                            "SELECT x, y FROM cov WHERE sym ~ 'a.*' AND within_box(x, y, $1, $2, $3, $4)",
                            "SELECT x, y FROM cov WHERE sym ~ 'a.*' AND x >= -10.0 AND x <= 30.0 AND y >= -20.0 AND y <= 40.0",
                            "Async Filter workers: 4\n      filter: sym ~ a.* and within_box(",
                            "AdaptiveSymbolPattern"
                    },
                    {
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND within_box(x, y, $1, $2, $3, $4)",
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND x >= -10.0 AND x <= 30.0 AND y >= -20.0 AND y <= 40.0",
                            "indexRouteFilter: sym ~ a.* and within_box(",
                            "Async Filter workers: 4\n          filter: sym ~ a.* and within_box("
                    },
                    {
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND within_box(greatest(x, -1000.0), y, $1, $2, $3, $4)",
                            "SELECT id FROM a WHERE sym ~ 'a.*' AND x >= -10.0 AND x <= 30.0 AND y >= -20.0 AND y <= 40.0",
                            "Async Filter workers: 4\n      filter: (sym ~ a.* and within_box(greatest"
                    },
            };
            final String splice = "SELECT * FROM (SELECT * FROM cov WHERE sym = 'alpha' AND %s) w SPLICE JOIN cq q ON (w.sym = q.sym)";
            final StringSink expected = new StringSink();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                ctx.setJitMode(jitMode);
                for (String[] gate : gates) {
                    assertSpatialFilter(compiler, ctx, gate[0], gate[1], Arrays.copyOfRange(gate, 2, gate.length));
                }
                TestUtils.printSql(compiler, ctx, splice.formatted("x >= -10.0 AND x <= 30.0 AND y >= -20.0 AND y <= 40.0"), expected);
                assertQuery(splice.formatted("within_box(x, y, $1, $2, $3, $4)"))
                        .withContext(ctx)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Splice Join", "Async Filter workers: 4\n", "CoveringIndex on: sym with: ts, x, y")
                        .withPlanNotContaining("Materialize")
                        .returns(expected.toString());
            }
            ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            ctx.setParallelFilterEnabled(false);
            for (String[] gate : gates) {
                assertQuery(gate[0])
                        .withContext(ctx)
                        .noLeakCheck()
                        .assertsPlanContaining("Filter filter: ");
                assertQuery(gate[0])
                        .withContext(ctx)
                        .noLeakCheck()
                        .assertsPlanNotContaining("Async Filter");
                TestUtils.assertSqlCursors(compiler, ctx, gate[1], gate[0], LOG);
            }
            ctx.setParallelFilterEnabled(true);
            ctx.getBindVariableService().clear();
        });
    }

    @Test
    public void testBindVariableValueClasses() throws Exception {
        // Each bound of within_box() takes every class of value as a bind variable in a parallel filter, as a constant,
        // which the factory folds into the function of a constant box or into false, and as a column the function reads
        // per row, and all three return the same points. The box spans -10 to 10 on both axes unless a case says
        // otherwise. The bit-wise checks of the function compare the signs of the differences between a point and the
        // bounds, so -0.0 falls outside a +0.0 minimum, as -0.0 - +0.0 is -0.0, and inside a +0.0 maximum, as +0.0 -
        // -0.0 is +0.0. Infinite bounds, which only a bind variable or a column passes on, and the largest finite ones
        // hold every point without a NULL, and an INT or LONG bind variable reaches the function as the DOUBLE it casts
        // to, NULL as NaN.
        runWithPool((compiler, ctx) -> {
            execute(compiler, "CREATE TABLE pts (id INT, x DOUBLE, y DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            execute(
                    compiler,
                    """
                            INSERT INTO pts VALUES
                                (1, 0.0, 0.0, 0), (2, -0.0, 1.0, 1), (3, 1.0, -0.0, 2), (4, 10.0, 10.0, 3), (5, -10.0, -10.0, 4),
                                (6, 5.0, 5.0, 5), (7, 10.0, 5.0, 6), (8, 11.0, 5.0, 7), (9, NULL, 5.0, 8), (10, 5.0, NULL, 9),
                                (11, -5.0, 3.0, 10), (12, 3.0, -11.0, 11), (13, -1_000_000, 0.0, 12),
                                (14, -3_000_000_000, 0.0, 13), (15, 3_000_000_000, 0.0, 14)
                            """,
                    ctx
            );
            execute(compiler, "CREATE TABLE bnd (b0 DOUBLE, b1 DOUBLE, b2 DOUBLE, b3 DOUBLE)", ctx);
            final String[] point = {"x", "y"};
            final Bound minus10 = Bound.ofDouble(-10.0, "-10.0");
            final Bound plus10 = Bound.ofDouble(10.0, "10.0");
            final Bound zero = Bound.ofDouble(0.0, "0.0");
            final Bound nan = Bound.ofDouble(Double.NaN, "NaN");
            final Bound five = Bound.ofDouble(5.0, "5.0");
            // the base box
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, minus10, plus10, plus10}, 1, 2, 3, 4, 5, 6, 7, 11);
            // NaN in each bound, an inverted box on either axis
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{nan, minus10, plus10, plus10});
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, nan, plus10, plus10});
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, minus10, nan, plus10});
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, minus10, plus10, nan});
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{plus10, minus10, minus10, plus10});
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, plus10, plus10, minus10});
            // a box of a single point
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{five, five, five, five}, 6);
            // +0.0 and -0.0 as bounds
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{zero, zero, plus10, plus10}, 1, 4, 6, 7);
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, minus10, zero, plus10}, 1, 2, 5, 11);
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, minus10, plus10, zero}, 1, 3, 5);
            final Bound negativeZero = Bound.ofDouble(-0.0, "-0.0");
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{negativeZero, negativeZero, plus10, plus10}, 1, 2, 3, 4, 6, 7);
            // the smallest positive DOUBLE as the minimum keeps the points whose x is positive
            assertValueClass(
                    compiler, ctx, "within_box", point,
                    new Bound[]{Bound.ofDouble(Double.MIN_VALUE, "4.9E-324"), minus10, plus10, plus10},
                    3, 4, 6, 7
            );
            // infinite and the largest finite bounds; a constant infinite bound folds the call into false, as
            // Numbers.isNull() takes an infinity for NULL, so only the bind variable and the column read it as a bound
            assertRuntimeValueClass(
                    compiler, ctx, "within_box", point,
                    new Bound[]{
                            Bound.ofDouble(Double.NEGATIVE_INFINITY, "'-Infinity'::DOUBLE"),
                            Bound.ofDouble(Double.NEGATIVE_INFINITY, "'-Infinity'::DOUBLE"),
                            Bound.ofDouble(Double.POSITIVE_INFINITY, "'Infinity'::DOUBLE"),
                            Bound.ofDouble(Double.POSITIVE_INFINITY, "'Infinity'::DOUBLE")
                    },
                    1, 2, 3, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15
            );
            assertValueClass(
                    compiler, ctx, "within_box", point,
                    new Bound[]{
                            Bound.ofDouble(-Double.MAX_VALUE, "-1.7976931348623157E308"),
                            Bound.ofDouble(-Double.MAX_VALUE, "-1.7976931348623157E308"),
                            Bound.ofDouble(Double.MAX_VALUE, "1.7976931348623157E308"),
                            Bound.ofDouble(Double.MAX_VALUE, "1.7976931348623157E308")
                    },
                    1, 2, 3, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15
            );
            // INT and LONG bind variables: NULL, the smallest value and the largest
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{Bound.ofInt(Numbers.INT_NULL, "NULL::INT"), minus10, plus10, plus10});
            assertValueClass(
                    compiler, ctx, "within_box", point,
                    new Bound[]{Bound.ofInt(Integer.MIN_VALUE + 1, "-2_147_483_647"), minus10, plus10, plus10},
                    1, 2, 3, 4, 5, 6, 7, 11, 13
            );
            assertValueClass(
                    compiler, ctx, "within_box", point,
                    new Bound[]{minus10, minus10, Bound.ofInt(Integer.MAX_VALUE, "2_147_483_647"), plus10},
                    1, 2, 3, 4, 5, 6, 7, 8, 11
            );
            assertValueClass(compiler, ctx, "within_box", point, new Bound[]{minus10, minus10, Bound.ofLong(Numbers.LONG_NULL, "NULL::LONG"), plus10});
            assertValueClass(
                    compiler, ctx, "within_box", point,
                    new Bound[]{Bound.ofLong(Long.MIN_VALUE + 1, "-9_223_372_036_854_775_807"), minus10, plus10, plus10},
                    1, 2, 3, 4, 5, 6, 7, 11, 13, 14
            );
            assertValueClass(
                    compiler, ctx, "within_box", point,
                    new Bound[]{minus10, minus10, Bound.ofLong(Long.MAX_VALUE, "9_223_372_036_854_775_807"), plus10},
                    1, 2, 3, 4, 5, 6, 7, 8, 11, 15
            );
        });
    }

    @Test
    public void testIsStableWithinCursor() throws Exception {
        // within_box() reads only its arguments and constants and hands the state of its arguments to the worker
        // clones, so it is as stable within a cursor as its arguments. Bind variables, now(), an expression over them
        // and a CASE over a sub-query keep it stable, and rnd_double(), sysdate(), systimestamp() and
        // timestamp_shuffle() in any argument make it unstable, for the function of a constant box and the general one.
        // A bind variable and now() change between executions, and the function does not combine the stability of
        // its arguments within an execution, so it is unstable within an execution as before.
        assertMemoryLeak(() -> {
            createStabilityTables();
            final String subQuery = "CASE WHEN k IN (SELECT DISTINCT k FROM dim WHERE grp > 0) THEN -100.0 ELSE 0.0 END";
            final String constBox = "$ConstBoxGeoWithinBoxFunction";
            final String generalBox = "$GeoWithinBoxFunction";
            // the filter, the end of the name of the class at its root, then whether it is stable within a cursor and,
            // unless null, within an execution
            final ObjList<Object[]> cases = new ObjList<>();
            cases.add(new Object[]{"within_box(x, y, $1, $2, $3, $4)", generalBox, true, false});
            cases.add(new Object[]{"within_box($1, y, -10.0, -20.0, 30.0, 40.0)", constBox, true, false});
            cases.add(new Object[]{"within_box(x, $2, -10.0, -20.0, 30.0, 40.0)", constBox, true, false});
            cases.add(new Object[]{"within_box($1, y, x, -20.0, 30.0, 40.0)", generalBox, true, false});
            cases.add(new Object[]{"within_box(x, $2, x, -20.0, 30.0, 40.0)", generalBox, true, false});
            cases.add(new Object[]{"within_box(x, y, $1, -20.0, 30.0, 40.0)", generalBox, true, false});
            cases.add(new Object[]{"within_box(x, y, -10.0, $2, 30.0, 40.0)", generalBox, true, false});
            cases.add(new Object[]{"within_box(x, y, -10.0, -20.0, $3, 40.0)", generalBox, true, false});
            cases.add(new Object[]{"within_box(x, y, -10.0, -20.0, 30.0, $4)", generalBox, true, false});
            cases.add(new Object[]{"within_box(x, y, now()::LONG * 0.0 - 10.0, -20.0, 30.0, 40.0)", generalBox, true, false});
            cases.add(new Object[]{"within_box(now()::LONG * 0.0 + x, y, -10.0, -20.0, 30.0, 40.0)", constBox, true, false});
            cases.add(new Object[]{"within_box(x, y, $1 + 0.0, $2, $3, $4)", generalBox, true, false});
            cases.add(new Object[]{"within_box(x, y, " + subQuery + ", -100.0, 100.0, 100.0)", generalBox, true, null});
            cases.add(new Object[]{"within_box(x, " + subQuery + ", -100.0, -100.0, 100.0, 100.0)", constBox, true, null});
            cases.add(new Object[]{"within_box(x, y, -10.0, -20.0, 30.0, 40.0)", constBox, true, true});
            cases.add(new Object[]{"within_box(x, y, x - 1.0, y - 1.0, x + 1.0, y + 1.0)", generalBox, true, true});
            cases.add(new Object[]{"within_box(x, y, $1, $2, $3, $4) AND k = 'A'", "$AndBooleanFunction", true, false});
            // an unstable argument in each position
            cases.add(new Object[]{"within_box(rnd_double(), y, -10.0, -20.0, 30.0, 40.0)", constBox, false, false});
            cases.add(new Object[]{"within_box(x, rnd_double(), -10.0, -20.0, 30.0, 40.0)", constBox, false, false});
            cases.add(new Object[]{"within_box(rnd_double(), y, $1, $2, $3, $4)", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, rnd_double(), $1, $2, $3, $4)", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, y, rnd_double(), $2, $3, $4)", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, y, $1, rnd_double(), $3, $4)", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, y, $1, $2, rnd_double(), $4)", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, y, $1, $2, $3, rnd_double())", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, y, sysdate()::LONG * 0.0 - 10.0, -20.0, 30.0, 40.0)", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, y, systimestamp()::LONG * 0.0 - 10.0, -20.0, 30.0, 40.0)", generalBox, false, false});
            cases.add(new Object[]{
                    "within_box(x, y, timestamp_shuffle('2024-01-01', '2024-01-02')::LONG * 0.0 - 10.0, -20.0, 30.0, 40.0)",
                    generalBox,
                    false,
                    false
            });
            cases.add(new Object[]{"within_box(x, y, CASE WHEN rnd_double() < 0.5 THEN -10.0 ELSE -20.0 END, -20.0, 30.0, 40.0)", generalBox, false, false});
            cases.add(new Object[]{"within_box(x, y, $1, $2, $3, $4) AND rnd_double() < 2", "$AndBooleanFunction", false, false});
            bindBounds(bindVariableService);
            assertFilterStability(cases);
            bindVariableService.clear();
        });
    }

    @Test
    public void testOfferStateToOtherClass() throws Exception {
        // A worker clone is compiled from the expression of its owner, so it is an instance of the owner's class. A
        // within_box() of the other class, the function of a constant box or the general one, takes no state from it
        // and runs its own sub-query when it inits; one of the same class from another compile inherits the result.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createDonationTables();
            bindVariableService.clear();
            bindVariableService.setDouble(0, -100.0);
            final String drifting = "CASE WHEN ts > (SELECT test_timestamp_drift(ts) FROM src2) THEN x ELSE 1000.0 END";
            final String constBox = "SELECT * FROM points WHERE within_box(" + drifting + ", y, -100.0, -100.0, 100.0, 100.0)";
            final String generalBox = "SELECT * FROM points WHERE within_box(" + drifting + ", y, $1, -100.0, 100.0, 100.0)";
            assertOfferStateTo(generalBox, "$GeoWithinBoxFunction", constBox, "$ConstBoxGeoWithinBoxFunction", 2);
            assertOfferStateTo(constBox, "$ConstBoxGeoWithinBoxFunction", generalBox, "$GeoWithinBoxFunction", 2);
            assertOfferStateTo(constBox, "$ConstBoxGeoWithinBoxFunction", constBox, "$ConstBoxGeoWithinBoxFunction", 1);
            assertOfferStateTo(generalBox, "$GeoWithinBoxFunction", generalBox, "$GeoWithinBoxFunction", 1);
            bindVariableService.clear();
        });
    }

    @Test
    public void testParallelFilterWithBindVariables() throws Exception {
        // within_box() takes its bounds as bind variables of each numeric type the parser casts to DOUBLE, and as
        // named bind variables, and its point as FLOAT, INT and LONG columns; each runs in parallel and returns the
        // rows of the plain comparisons. A DECIMAL bind variable has no implicit cast to DOUBLE, so the call does not
        // compile. One compiled factory returns the rows of the moment on each execution: with new bind values, after
        // an INSERT and after a TRUNCATE.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            final BindVariableService bindVariableService = ctx.getBindVariableService();
            final String query = "SELECT * FROM points p WHERE " + SPATIAL_BOX;
            final String reference = "SELECT * FROM points p WHERE " + BOUND_BOX;
            final int[] bounds = {-10, -20, 30, 40};
            for (int type = 0; type < 5; type++) {
                bindVariableService.clear();
                for (int i = 0; i < bounds.length; i++) {
                    switch (type) {
                        case 0 -> bindVariableService.setDouble(i, bounds[i]);
                        case 1 -> bindVariableService.setFloat(i, bounds[i]);
                        case 2 -> bindVariableService.setInt(i, bounds[i]);
                        case 3 -> bindVariableService.setLong(i, bounds[i]);
                        default -> bindVariableService.setShort(i, (short) bounds[i]);
                    }
                }
                assertSpatialFilter(compiler, ctx, query, reference, "Async Filter workers: 4\n");
            }
            bindVariableService.clear();
            bindVariableService.setDouble("minx", -10.0);
            bindVariableService.setDouble("miny", -20.0);
            bindVariableService.setDouble("maxx", 30.0);
            bindVariableService.setDouble("maxy", 40.0);
            assertSpatialFilter(
                    compiler,
                    ctx,
                    "SELECT * FROM points p WHERE within_box(p.x, p.y, :minx, :miny, :maxx, :maxy)",
                    reference,
                    "Async Filter workers: 4\n"
            );

            execute(
                    compiler,
                    "CREATE TABLE typed_points AS (SELECT ts, x::FLOAT xf, y::FLOAT yf, x::INT xi, y::INT yi, x::LONG xl, y::LONG yl FROM points) "
                            + "TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL",
                    ctx
            );
            bindBounds(bindVariableService);
            for (String[] point : new String[][]{{"xf", "yf"}, {"xi", "yi"}, {"xl", "yl"}}) {
                assertSpatialFilter(
                        compiler,
                        ctx,
                        "SELECT * FROM typed_points p WHERE within_box(p.%s, p.%s, $1, $2, $3, $4)".formatted(point[0], point[1]),
                        "SELECT * FROM typed_points p WHERE p.%1$s >= -10.0 AND p.%1$s <= 30.0 AND p.%2$s >= -20.0 AND p.%2$s <= 40.0"
                                .formatted(point[0], point[1]),
                        "Async Filter workers: 4\n"
                );
            }

            bindVariableService.clear();
            bindVariableService.setDouble(0, -10.0);
            bindVariableService.setDouble(1, -20.0);
            // 30.0 as DECIMAL(4, 1)
            bindVariableService.setDecimal(2, 0, 0, 0, 300, ColumnType.getDecimalType(4, 1));
            bindVariableService.setDouble(3, 40.0);
            assertQuery(query)
                    .withContext(ctx)
                    .noLeakCheck()
                    .fails(query.indexOf("$3"), "argument type mismatch for function `within_box` at #5 expected: DOUBLE, actual: DECIMAL(4,1)");

            bindBounds(bindVariableService);
            try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                assertCursorRows(compiler, ctx, factory, reference);
                bindVariableService.setDouble(0, 0.0);
                bindVariableService.setDouble(1, 0.0);
                bindVariableService.setDouble(2, 50.0);
                bindVariableService.setDouble(3, 50.0);
                final String movedReference = "SELECT * FROM points p WHERE p.x >= 0.0 AND p.x <= 50.0 AND p.y >= 0.0 AND p.y <= 50.0";
                assertCursorRows(compiler, ctx, factory, movedReference);
                // the first row falls inside the box, the second outside
                execute(
                        compiler,
                        """
                                INSERT INTO points VALUES
                                    ('2024-01-01T06:00:00.000000Z', 'A', 25.0, 25.0, 0.0, 0.0, 'alpha'),
                                    ('2024-01-01T06:00:01.000000Z', 'B', 60.0, 25.0, 0.0, 0.0, 'beta')
                                """,
                        ctx
                );
                assertCursorRows(compiler, ctx, factory, movedReference);
                execute(compiler, "TRUNCATE TABLE points", ctx);
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    TestUtils.assertCursor("ts\tk\tx\ty\tlat\tlon\ts\n", cursor, factory.getMetadata(), true, sink);
                }
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testWorkerClonesShareSubQueryArgument() throws Exception {
        // A sub-query inside any argument of within_box() runs once per execution, on the query thread, and every
        // worker clone of the filter reads its result, as the function hands the state of each argument to the clone
        // of that argument. test_worker_clone() makes the filter not thread-safe, so each of the four workers filters
        // with a clone, and checks the answer of each clone against the plain comparisons. The drifting sub-query
        // returns a later bound on every run, so a clone that ran it would disagree. Constant bounds give the function
        // of a constant box, and a bound bound to $2 the general one.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            final ObjList<DriftingArgumentCase> cases = new ObjList<>();
            // as x or y, rows up to the bound read 1000.0, outside the box
            cases.add(new DriftingArgumentCase(-100.0, drifting("p.x", "1000.0"), "p.y", "-100.0", "-100.0", "100.0", "100.0"));
            cases.add(new DriftingArgumentCase(-100.0, "p.x", drifting("p.y", "1000.0"), "-100.0", "-100.0", "100.0", "100.0"));
            cases.add(new DriftingArgumentCase(-100.0, drifting("p.x", "1000.0"), "p.y", "-100.0", "$2", "100.0", "100.0"));
            cases.add(new DriftingArgumentCase(-100.0, "p.x", drifting("p.y", "1000.0"), "-100.0", "$2", "100.0", "100.0"));
            // as a bound, rows up to the bound read the bound 0.0, which cuts the box in half
            cases.add(new DriftingArgumentCase(-100.0, "p.x", "p.y", drifting("-100.0", "0.0"), "$2", "100.0", "100.0"));
            cases.add(new DriftingArgumentCase(-100.0, "p.x", "p.y", "$2", drifting("-100.0", "0.0"), "100.0", "100.0"));
            cases.add(new DriftingArgumentCase(-100.0, "p.x", "p.y", "-100.0", "$2", drifting("100.0", "0.0"), "100.0"));
            cases.add(new DriftingArgumentCase(-100.0, "p.x", "p.y", "-100.0", "$2", "100.0", drifting("100.0", "0.0")));
            assertWorkerClonesShareDriftingArgument(compiler, ctx, "within_box", cases, WithinBoxFunctionFactoryTest::boxPredicate);
        });
    }

    @Test
    public void testWorkerClonesShareSubQueryArgumentContexts() throws Exception {
        // A sub-query inside a within_box() argument runs once per execution in every context that clones the spatial
        // function per worker: a parallel filter that GROUP BY, ORDER BY ... LIMIT, WINDOW JOIN, HORIZON JOIN or SAMPLE
        // BY takes over or a hash JOIN reads, and a keyed or unkeyed parallel GROUP BY with the call in its key or in
        // an aggregate argument. greatest() is not thread-safe, so every worker gets a clone of the call. The drifting
        // sub-query returns a later bound on every run, so the rows match the reference of the bound of each execution
        // only when the clones read the result of the owner's run.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            final String[] args = {"greatest(p.x, -1000.0)", "p.y", drifting("-100.0", "0.0"), "-100.0", "100.0", "100.0"};
            final String spatial = spatialCall("within_box", args);
            final String plain = boxPredicate(args).formatted("$1");
            final String[] contexts = {
                    "SELECT p.k, count() c FROM points p WHERE %s GROUP BY p.k ORDER BY 1",
                    "SELECT %s inside, count() c FROM points p GROUP BY inside ORDER BY 1",
                    "SELECT p.k, sum(CASE WHEN %s THEN 1 ELSE 0 END) c FROM points p GROUP BY p.k ORDER BY 1",
                    "SELECT sum(CASE WHEN %s THEN 1 ELSE 0 END) c FROM points p",
                    // the lowest x values are negative, which pass only after the bound
                    "SELECT p.ts, p.k, p.x FROM points p WHERE %s ORDER BY p.x, p.ts LIMIT 7",
                    "SELECT p.ts, p.k, sum(q.bid) sb FROM points p WINDOW JOIN quotes q ON (k) RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING WHERE %s",
                    "SELECT h.offset, p.k, count() c FROM points p HORIZON JOIN quotes q ON (p.k = q.k) LIST (0s, 1s) AS h WHERE %s ORDER BY 1, 2",
                    "SELECT p.ts, count() c FROM points p WHERE %s SAMPLE BY 1h",
                    "SELECT d.grp, count() c FROM points p JOIN dim d ON p.k = d.k WHERE %s GROUP BY d.grp ORDER BY 1",
            };
            for (String context : contexts) {
                assertDriftingArgumentRunsOncePerExecution(compiler, ctx, context.formatted(spatial), context.formatted(plain));
            }
            // a parallel GROUP BY that takes the filter over compiles four clones of its own and frees those of the
            // filter, nine instances
            final BindVariableService bindVariableService = ctx.getBindVariableService();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, DRIFT_BOUND);
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, ctx, "SELECT p.k, count() c FROM points p WHERE " + plain + " GROUP BY p.k ORDER BY 1", expected);
            TestTimestampDriftFactory.STEP.set(Micros.HOUR_MICROS);
            SubQueryWorkerCloneAssert.assertClonesShareSubQueryResult(
                    compiler,
                    ctx,
                    "SELECT p.k, count() c FROM points p WHERE test_worker_clone(" + spatial + ", CASE WHEN " + plain + " THEN 1.0 ELSE 0.0 END)"
                            + " GROUP BY p.k ORDER BY 1",
                    9,
                    0.5,
                    POINT_ROW_COUNT,
                    TestTimestampDriftFactory.OPENS,
                    1,
                    expected.toString()
            );
            bindVariableService.clear();
        });
    }

    // Asserts that a cursor of the factory returns the rows of the reference query.
    private static void assertCursorRows(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            RecordCursorFactory factory,
            String reference
    ) throws SqlException {
        final StringSink expected = new StringSink();
        TestUtils.printSql(compiler, ctx, reference, expected);
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
        }
    }

    // Binds $1 to $5: -10.0, -20.0, 30.0 and 40.0 as the box from (-10, -20) to (30, 40), the center (-10, -20) and
    // radius 30 of within_radius(), and 3_000_000 meters as the radius of geo_within_radius_latlon().
    private static void bindBounds(BindVariableService bindVariableService) throws SqlException {
        bindVariableService.clear();
        bindVariableService.setDouble(0, -10.0);
        bindVariableService.setDouble(1, -20.0);
        bindVariableService.setDouble(2, 30.0);
        bindVariableService.setDouble(3, 40.0);
        bindVariableService.setDouble(4, 3000000.0);
    }

    // within_box(x, y, minX, minY, maxX, maxY) as plain comparisons
    private static String boxPredicate(String[] args) {
        return '(' + args[0] + ") >= (" + args[2] + ") AND (" + args[0] + ") <= (" + args[4] + ") AND ("
                + args[1] + ") >= (" + args[3] + ") AND (" + args[1] + ") <= (" + args[5] + ')';
    }

    // The tables of testBindVariableFilterGates: a, whose sym has a non-covering index, b, whose v runs from 2 to
    // 1_000, cov, whose sym has a covering index over x and y, and cq, the quotes of a SPLICE JOIN with cov.
    private static void createGateTables(SqlCompiler compiler, SqlExecutionContext ctx) throws SqlException {
        execute(
                compiler,
                """
                        CREATE TABLE a AS (
                            SELECT x AS id,
                                   (CASE x % 4 WHEN 0 THEN 'alpha' WHEN 1 THEN 'beta' WHEN 2 THEN 'gamma' ELSE 'delta' END)::SYMBOL AS sym,
                                   ((x * 37) % 200) - 100.0 AS x,
                                   ((x * 53) % 200) - 100.0 AS y,
                                   timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS t
                            FROM long_sequence(500)
                        ) TIMESTAMP(t) PARTITION BY DAY BYPASS WAL
                        """,
                ctx
        );
        execute(compiler, "ALTER TABLE a ALTER COLUMN sym ADD INDEX", ctx);
        execute(
                compiler,
                """
                        CREATE TABLE b AS (
                            SELECT x AS id, x * 2 AS v, timestamp_sequence('2020-01-01T00:00:00.000000Z', 1_000_000L) AS t
                            FROM long_sequence(500)
                        ) TIMESTAMP(t) PARTITION BY DAY BYPASS WAL
                        """,
                ctx
        );
        execute(
                compiler,
                "CREATE TABLE cov (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (x, y), x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                ctx
        );
        execute(
                compiler,
                """
                        INSERT INTO cov VALUES
                            ('2020-01-01T00:00:00.000000Z', 'alpha', 1.0, 1.0),
                            ('2020-01-01T00:01:00.000000Z', 'beta', 2.0, 2.0),
                            ('2020-01-01T00:02:00.000000Z', 'alpha', 50.0, 50.0),
                            ('2020-01-01T00:03:00.000000Z', 'alpha', -5.0, 30.0)
                        """,
                ctx
        );
        execute(compiler, "CREATE TABLE cq (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
        execute(
                compiler,
                """
                        INSERT INTO cq VALUES
                            ('2020-01-01T00:00:30.000000Z', 'alpha', 100.0),
                            ('2020-01-01T00:01:30.000000Z', 'beta', 101.0),
                            ('2020-01-01T00:02:30.000000Z', 'alpha', 102.0)
                        """,
                ctx
        );
    }
}
