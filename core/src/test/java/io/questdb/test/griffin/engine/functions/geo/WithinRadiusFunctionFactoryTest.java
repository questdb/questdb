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
import io.questdb.mp.WorkerPool;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

public class WithinRadiusFunctionFactoryTest extends AbstractSpatialFilterTest {

    @Test
    public void testConstantNegativeRadius() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (0.0, 0.0)");

            // Constant negative radius should be optimized to constant false
            assertQuery("select * from points where within_radius(x, y, 0.0, 0.0, -5.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Empty table
                            """);
        });
    }

    @Test
    public void testConstantRadiusNaN() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (0.0, 0.0)");

            // Constant NaN radius should be optimized to constant false
            assertQuery("select * from points where within_radius(x, y, 0.0, 0.0, NaN)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Empty table
                            """);
        });
    }

    @Test
    public void testConstantRadiusOptimization() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");

            // Plan should show constant center and radius values
            assertQuery("select * from points where within_radius(x, y, 0.0, 0.0, 10.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: within_radius(x,y,0.0,0.0,10.0)
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: points
                            """);
        });
    }

    @Test
    public void testDynamicCenter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double, cx double, cy double)");
            execute("insert into points values (5.0, 5.0, 0.0, 0.0)");   // distance ~7.07, inside radius 10
            execute("insert into points values (5.0, 5.0, 4.0, 4.0)");   // distance ~1.41, inside radius 10
            execute("insert into points values (5.0, 5.0, 20.0, 20.0)"); // distance ~21.2, outside radius 10

            assertQuery("select x, y, cx, cy, within_radius(x, y, cx, cy, 10.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tcx\tcy\tinside
                            5.0\t5.0\t0.0\t0.0\ttrue
                            5.0\t5.0\t4.0\t4.0\ttrue
                            5.0\t5.0\t20.0\t20.0\tfalse
                            """);
        });
    }

    @Test
    public void testDynamicRadius() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double, radius double)");
            execute("insert into points values (3.0, 4.0, 5.0)");   // distance 5, radius 5 -> on boundary
            execute("insert into points values (3.0, 4.0, 4.0)");   // distance 5, radius 4 -> outside
            execute("insert into points values (3.0, 4.0, 10.0)");  // distance 5, radius 10 -> inside

            assertQuery("select x, y, radius, within_radius(x, y, 0.0, 0.0, radius) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tradius\tinside
                            3.0\t4.0\t5.0\ttrue
                            3.0\t4.0\t4.0\tfalse
                            3.0\t4.0\t10.0\ttrue
                            """);
        });
    }

    @Test
    public void testInWhereClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (3.0, 4.0)");   // distance 5, inside
            execute("insert into points values (10.0, 10.0)"); // distance ~14.14, outside
            execute("insert into points values (0.0, 0.0)");   // at center, inside
            execute("insert into points values (6.0, 8.0)");   // distance 10, on boundary

            assertQuery("select x, y from points where within_radius(x, y, 0.0, 0.0, 10.0)")
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            3.0\t4.0
                            0.0\t0.0
                            6.0\t8.0
                            """);
        });
    }

    @Test
    public void testLargeRadius() throws Exception {
        assertQuery("select within_radius(1000000.0, 1000000.0, 0.0, 0.0, 2000000.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
    }

    @Test
    public void testNaNCenterX() throws Exception {
        assertQuery("select within_radius(0.0, 0.0, NaN, 0.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testNaNCenterY() throws Exception {
        assertQuery("select within_radius(0.0, 0.0, 0.0, NaN, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testNaNRadius() throws Exception {
        assertQuery("select within_radius(0.0, 0.0, 0.0, 0.0, NaN)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testNaNX() throws Exception {
        assertQuery("select within_radius(NaN, 0.0, 0.0, 0.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testNaNY() throws Exception {
        assertQuery("select within_radius(0.0, NaN, 0.0, 0.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testNegativeCoordinates() throws Exception {
        // Point (-3, -4) is distance 5 from origin
        assertQuery("select within_radius(-3.0, -4.0, 0.0, 0.0, 5.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
        assertQuery("select within_radius(-3.0, -4.0, 0.0, 0.0, 4.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testNegativeRadius() throws Exception {
        // Negative radius should return false
        assertQuery("select within_radius(0.0, 0.0, 0.0, 0.0, -5.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testNonOriginCenter() throws Exception {
        // Point (13, 14) is distance 5 from center (10, 10)
        assertQuery("select within_radius(13.0, 14.0, 10.0, 10.0, 5.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
        assertQuery("select within_radius(13.0, 14.0, 10.0, 10.0, 4.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testParallelFilter() throws Exception {
        execute("create table points as (" +
                "select " +
                "  (rnd_double() * 200 - 100) x, " +
                "  (rnd_double() * 200 - 100) y " +
                "from long_sequence(1000000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select count(*) from points where within_radius(x, y, 0.0, 0.0, 50.0)";

                        // Verify the query plan shows parallel execution
                        assertQuery(sql)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .assertsPlan("""
                                        Count
                                            Async Filter workers: 4
                                              filter: within_radius(x,y,0.0,0.0,50.0)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: points
                                        """);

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
    public void testParallelFilterVerifyCorrectness() throws Exception {
        execute("create table points as (" +
                "select " +
                "  (rnd_double() * 200 - 100) x, " +
                "  (rnd_double() * 200 - 100) y " +
                "from long_sequence(100000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        // Compare within_radius result with equivalent manual distance check
                        // radius 50, so radius^2 = 2500
                        String geoWithinRadiusQuery = "select count(*) from points where within_radius(x, y, 0.0, 0.0, 50.0)";
                        String manualDistanceQuery = "select count(*) from points where (x * x + y * y) <= 2500.0";

                        // Both queries should return the same count
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                geoWithinRadiusQuery,
                                manualDistanceQuery,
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
        execute("create table points as (" +
                "select " +
                "  case when x % 10 = 0 then null else (rnd_double() * 200 - 100) end x, " +
                "  case when x % 7 = 0 then null else (rnd_double() * 200 - 100) end y " +
                "from long_sequence(1000000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select count(*) from points where within_radius(x, y, 0.0, 0.0, 50.0)";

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
    public void testPointAtCenter() throws Exception {
        assertQuery("select within_radius(5.0, 5.0, 5.0, 5.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
    }

    @Test
    public void testPointExactlyOnBoundary() throws Exception {
        // Point (3, 4) is exactly distance 5 from origin
        assertQuery("select within_radius(3.0, 4.0, 0.0, 0.0, 5.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
    }

    // Tests for constant radius optimization

    @Test
    public void testPointInsideRadius() throws Exception {
        // Point (3, 4) is distance 5 from origin, radius is 10
        assertQuery("select within_radius(3.0, 4.0, 0.0, 0.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
    }

    @Test
    public void testPointOutsideRadius() throws Exception {
        // Point (10, 10) is distance ~14.14 from origin, radius is 10
        assertQuery("select within_radius(10.0, 10.0, 0.0, 0.0, 10.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testVerySmallRadius() throws Exception {
        assertQuery("select within_radius(0.0, 0.0, 0.0, 0.0, 0.0000001)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
        assertQuery("select within_radius(0.0001, 0.0, 0.0, 0.0, 0.0000001)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testWithNullValuesInTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (3.0, 4.0)");
            execute("insert into points values (null, 4.0)");
            execute("insert into points values (3.0, null)");

            assertQuery("select x, y, within_radius(x, y, 0.0, 0.0, 10.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tinside
                            3.0\t4.0\ttrue
                            null\t4.0\tfalse
                            3.0\tnull\tfalse
                            """);
        });
    }

    @Test
    public void testWithTableData() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (x double, y double)");
            execute("insert into points values (3.0, 4.0)");   // distance 5 from origin
            execute("insert into points values (6.0, 8.0)");   // distance 10 from origin
            execute("insert into points values (10.0, 10.0)"); // distance ~14.14 from origin
            execute("insert into points values (0.0, 0.0)");   // at origin

            assertQuery("select x, y, within_radius(x, y, 0.0, 0.0, 10.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty\tinside
                            3.0\t4.0\ttrue
                            6.0\t8.0\ttrue
                            10.0\t10.0\tfalse
                            0.0\t0.0\ttrue
                            """);
        });
    }

    @Test
    public void testZeroRadius() throws Exception {
        // Only the center point should be inside
        assertQuery("select within_radius(5.0, 5.0, 5.0, 5.0, 0.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\ntrue\n");
        assertQuery("select within_radius(5.1, 5.0, 5.0, 5.0, 0.0)")
                .noLeakCheck()
                .expectSize()
                .returns("within_radius\nfalse\n");
    }

    @Test
    public void testJoinWithSensorsTable() throws Exception {
        assertMemoryLeak(() -> {
            // Create sensors table with detection zones (center + radius)
            execute("create table sensors (sensor_id symbol, center_x double, center_y double, range double)");
            execute("insert into sensors values ('s1', 0.0, 0.0, 10.0)");
            execute("insert into sensors values ('s2', 20.0, 20.0, 5.0)");
            execute("insert into sensors values ('s3', 50.0, 50.0, 15.0)");

            // Create detections table with points
            execute("create table detections (detection_id symbol, x double, y double)");
            execute("insert into detections values ('d1', 3.0, 4.0)");    // distance 5 from s1, in range
            execute("insert into detections values ('d2', 22.0, 22.0)");  // distance ~2.83 from s2, in range
            execute("insert into detections values ('d3', 100.0, 100.0)");// far from all sensors
            execute("insert into detections values ('d4', 10.0, 0.0)");   // exactly on s1 boundary

            // Join detections with sensors to find which sensor detected each point
            assertQuery("select d.detection_id, s.sensor_id " +
                    "from detections d " +
                    "join sensors s on within_radius(d.x, d.y, s.center_x, s.center_y, s.range) " +
                    "order by d.detection_id, s.sensor_id")
                    .noLeakCheck()
                    .returns("""
                            detection_id\tsensor_id
                            d1\ts1
                            d2\ts2
                            d4\ts1
                            """);
        });
    }

    @Test
    public void testCrossJoinWithOverlappingSensors() throws Exception {
        assertMemoryLeak(() -> {
            // Create overlapping sensor zones
            execute("create table sensors (sensor_id symbol, center_x double, center_y double, range double)");
            execute("insert into sensors values ('s1', 0.0, 0.0, 15.0)");
            execute("insert into sensors values ('s2', 10.0, 0.0, 15.0)");  // overlaps with s1

            // Point in overlap region
            execute("create table detections (detection_id symbol, x double, y double)");
            execute("insert into detections values ('d1', 5.0, 0.0)");  // distance 5 from both

            // Should match both sensors
            assertQuery("select d.detection_id, s.sensor_id " +
                    "from detections d, sensors s " +
                    "where within_radius(d.x, d.y, s.center_x, s.center_y, s.range) " +
                    "order by d.detection_id, s.sensor_id")
                    .noLeakCheck()
                    .returns("""
                            detection_id\tsensor_id
                            d1\ts1
                            d1\ts2
                            """);
        });
    }

    @Test
    public void testBindVariableValueClasses() throws Exception {
        // Each bound of within_radius() takes every class of value as a bind variable in a parallel filter, as a
        // constant, which the factory folds into the function of a constant circle or into false, and as a column the
        // function reads per row, and all three return the same points. The circle has center (0, 0) and radius 5
        // unless a case says otherwise. A NaN or negative radius and a NaN center hold no point. A radius of 0.0, -0.0
        // or the smallest positive DOUBLE, whose square underflows to 0.0, holds only the points at the center, +0.0
        // and -0.0 alike. An infinite radius, which only a bind variable or a column passes on, and the largest finite
        // one, whose square overflows, hold every point without a NULL, and an INT or LONG bind variable reaches the
        // function as the DOUBLE it casts to, NULL as NaN.
        runWithPool((compiler, ctx) -> {
            execute(compiler, "CREATE TABLE pts (id INT, x DOUBLE, y DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            execute(
                    compiler,
                    """
                            INSERT INTO pts VALUES
                                (1, 0.0, 0.0, 0), (2, -0.0, 0.0, 1), (3, 3.0, 4.0, 2), (4, -3.0, -4.0, 3), (5, 6.0, 8.0, 4),
                                (6, NULL, 0.0, 5), (7, 0.0, NULL, 6), (8, 30.0, 40.0, 7)
                            """,
                    ctx
            );
            execute(compiler, "CREATE TABLE bnd (b0 DOUBLE, b1 DOUBLE, b2 DOUBLE)", ctx);
            final String[] point = {"x", "y"};
            final Bound zero = Bound.ofDouble(0.0, "0.0");
            final Bound nan = Bound.ofDouble(Double.NaN, "NaN");
            final Bound five = Bound.ofDouble(5.0, "5.0");
            // the base circle, and a wider one whose boundary passes through (6, 8)
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, five}, 1, 2, 3, 4);
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, Bound.ofDouble(10.0, "10.0")}, 1, 2, 3, 4, 5);
            // a NaN center or radius and a negative radius
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{nan, zero, five});
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, nan, five});
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, nan});
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, Bound.ofDouble(-1.0, "-1.0")});
            // zero radii
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, zero}, 1, 2);
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, Bound.ofDouble(-0.0, "-0.0")}, 1, 2);
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, Bound.ofDouble(Double.MIN_VALUE, "4.9E-324")}, 1, 2);
            assertValueClass(
                    compiler, ctx, "within_radius", point,
                    new Bound[]{Bound.ofDouble(30.0, "30.0"), Bound.ofDouble(40.0, "40.0"), zero},
                    8
            );
            // infinite and the largest finite radii; a constant infinite radius folds the call into false, as
            // Numbers.isNull() takes an infinity for NULL, so only the bind variable and the column read it as a radius
            assertRuntimeValueClass(
                    compiler, ctx, "within_radius", point,
                    new Bound[]{zero, zero, Bound.ofDouble(Double.POSITIVE_INFINITY, "'Infinity'::DOUBLE")},
                    1, 2, 3, 4, 5, 8
            );
            assertValueClass(
                    compiler, ctx, "within_radius", point,
                    new Bound[]{zero, zero, Bound.ofDouble(Double.MAX_VALUE, "1.7976931348623157E308")},
                    1, 2, 3, 4, 5, 8
            );
            // INT and LONG bind variables: NULL and the largest value
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{Bound.ofInt(Numbers.INT_NULL, "NULL::INT"), zero, five});
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, Bound.ofInt(Integer.MAX_VALUE, "2_147_483_647")}, 1, 2, 3, 4, 5, 8);
            assertValueClass(compiler, ctx, "within_radius", point, new Bound[]{zero, zero, Bound.ofLong(Numbers.LONG_NULL, "NULL::LONG")});
            assertValueClass(
                    compiler, ctx, "within_radius", point,
                    new Bound[]{zero, zero, Bound.ofLong(Long.MAX_VALUE, "9_223_372_036_854_775_807")},
                    1, 2, 3, 4, 5, 8
            );
        });
    }

    @Test
    public void testIsStableWithinCursor() throws Exception {
        // within_radius() reads only its arguments and constants and hands the state of its arguments to the worker
        // clones, so it is as stable within a cursor as its arguments. Bind variables, now(), an expression over them
        // and a CASE over a sub-query keep it stable, and rnd_double(), sysdate(), systimestamp() and
        // timestamp_shuffle() in any argument make it unstable, for the function of a constant circle and the general
        // one. A bind variable and now() change between executions, and the function does not combine the stability
        // of its arguments within an execution, so it is unstable within an execution as before.
        assertMemoryLeak(() -> {
            createStabilityTables();
            final String subQuery = "CASE WHEN k IN (SELECT DISTINCT k FROM dim WHERE grp > 0) THEN 50.0 ELSE 0.0 END";
            final String constRadius = "$ConstRadiusGeoWithinRadiusFunction";
            final String generalRadius = "$GeoWithinRadiusFunction";
            // the filter, the end of the name of the class at its root, then whether it is stable within a cursor and,
            // unless null, within an execution
            final ObjList<Object[]> cases = new ObjList<>();
            cases.add(new Object[]{"within_radius(x, y, $1, $2, $3)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius($1, y, 0.0, 0.0, 50.0)", constRadius, true, false});
            cases.add(new Object[]{"within_radius(x, $2, 0.0, 0.0, 50.0)", constRadius, true, false});
            cases.add(new Object[]{"within_radius($1, y, x, 0.0, 50.0)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius(x, $2, x, 0.0, 50.0)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius(x, y, $1, 0.0, 50.0)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius(x, y, 0.0, $2, 50.0)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius(x, y, 0.0, 0.0, $3)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius(x, y, 0.0, 0.0, now()::LONG * 0.0 + 50.0)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius(now()::LONG * 0.0 + x, y, 0.0, 0.0, 50.0)", constRadius, true, false});
            cases.add(new Object[]{"within_radius(x, y, $1 + 0.0, $2, $3)", generalRadius, true, false});
            cases.add(new Object[]{"within_radius(x, y, 0.0, 0.0, " + subQuery + ')', generalRadius, true, null});
            cases.add(new Object[]{"within_radius(" + subQuery + ", y, 0.0, 0.0, 50.0)", constRadius, true, null});
            cases.add(new Object[]{"within_radius(x, y, 0.0, 0.0, 50.0)", constRadius, true, true});
            cases.add(new Object[]{"within_radius(x, y, x, y, 50.0)", generalRadius, true, true});
            cases.add(new Object[]{"within_radius(x, y, $1, $2, $3) AND k = 'A'", "$AndBooleanFunction", true, false});
            // an unstable argument in each position
            cases.add(new Object[]{"within_radius(rnd_double(), y, 0.0, 0.0, 50.0)", constRadius, false, false});
            cases.add(new Object[]{"within_radius(x, rnd_double(), 0.0, 0.0, 50.0)", constRadius, false, false});
            cases.add(new Object[]{"within_radius(rnd_double(), y, $1, $2, $3)", generalRadius, false, false});
            cases.add(new Object[]{"within_radius(x, rnd_double(), $1, $2, $3)", generalRadius, false, false});
            cases.add(new Object[]{"within_radius(x, y, rnd_double(), $2, $3)", generalRadius, false, false});
            cases.add(new Object[]{"within_radius(x, y, $1, rnd_double(), $3)", generalRadius, false, false});
            cases.add(new Object[]{"within_radius(x, y, $1, $2, rnd_double())", generalRadius, false, false});
            cases.add(new Object[]{"within_radius(x, y, 0.0, 0.0, sysdate()::LONG * 0.0 + 50.0)", generalRadius, false, false});
            cases.add(new Object[]{"within_radius(x, y, 0.0, 0.0, systimestamp()::LONG * 0.0 + 50.0)", generalRadius, false, false});
            cases.add(new Object[]{
                    "within_radius(x, y, 0.0, 0.0, timestamp_shuffle('2024-01-01', '2024-01-02')::LONG * 0.0 + 50.0)",
                    generalRadius,
                    false,
                    false
            });
            cases.add(new Object[]{"within_radius(x, y, CASE WHEN rnd_double() < 0.5 THEN 0.0 ELSE 1.0 END, 0.0, 50.0)", generalRadius, false, false});
            cases.add(new Object[]{"within_radius(x, y, $1, $2, $3) AND rnd_double() < 2", "$AndBooleanFunction", false, false});
            bindVariableService.clear();
            bindVariableService.setDouble(0, -10.0);
            bindVariableService.setDouble(1, -20.0);
            bindVariableService.setDouble(2, 30.0);
            assertFilterStability(cases);
            bindVariableService.clear();
        });
    }

    @Test
    public void testOfferStateToOtherClass() throws Exception {
        // A worker clone is compiled from the expression of its owner, so it is an instance of the owner's class. A
        // within_radius() of the other class, the function of a constant circle or the general one, takes no state
        // from it and runs its own sub-query when it inits; one of the same class from another compile inherits the
        // result.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createDonationTables();
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.0);
            final String drifting = "CASE WHEN ts > (SELECT test_timestamp_drift(ts) FROM src2) THEN x ELSE 1000.0 END";
            final String constRadius = "SELECT * FROM points WHERE within_radius(" + drifting + ", y, 0.0, 0.0, 50.0)";
            final String generalRadius = "SELECT * FROM points WHERE within_radius(" + drifting + ", y, $1, 0.0, 50.0)";
            final String constClass = "$ConstRadiusGeoWithinRadiusFunction";
            final String generalClass = "$GeoWithinRadiusFunction";
            assertOfferStateTo(generalRadius, generalClass, constRadius, constClass, 2);
            assertOfferStateTo(constRadius, constClass, generalRadius, generalClass, 2);
            assertOfferStateTo(constRadius, constClass, constRadius, constClass, 1);
            assertOfferStateTo(generalRadius, generalClass, generalRadius, generalClass, 1);
            bindVariableService.clear();
        });
    }

    @Test
    public void testWorkerClonesShareSubQueryArgument() throws Exception {
        // A sub-query inside any argument of within_radius() runs once per execution, on the query thread, and every
        // worker clone of the filter reads its result, as the function hands the state of each argument to the clone
        // of that argument. test_worker_clone() makes the filter not thread-safe, so each of the four workers filters
        // with a clone, and checks the answer of each clone against the plain comparisons. The drifting sub-query
        // returns a later bound on every run, so a clone that ran it would disagree. A constant center and radius give
        // the function of a constant circle, and a center bound to $2 the general one.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            final ObjList<DriftingArgumentCase> cases = new ObjList<>();
            // as x or y, rows up to the bound read 1000.0, outside the circle
            cases.add(new DriftingArgumentCase(0.0, drifting("p.x", "1000.0"), "p.y", "0.0", "0.0", "50.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.x", drifting("p.y", "1000.0"), "0.0", "0.0", "50.0"));
            cases.add(new DriftingArgumentCase(0.0, drifting("p.x", "1000.0"), "p.y", "0.0", "$2", "50.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.x", drifting("p.y", "1000.0"), "0.0", "$2", "50.0"));
            // as the center, rows up to the bound read a center far from every point; as the radius, a negative one
            cases.add(new DriftingArgumentCase(0.0, "p.x", "p.y", drifting("0.0", "1000.0"), "$2", "50.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.x", "p.y", "$2", drifting("0.0", "1000.0"), "50.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.x", "p.y", "0.0", "$2", drifting("50.0", "-1.0")));
            assertWorkerClonesShareDriftingArgument(compiler, ctx, "within_radius", cases, WithinRadiusFunctionFactoryTest::circlePredicate);
        });
    }

    // within_radius(x, y, centerX, centerY, radius) as plain comparisons: a radius that is not negative, and a squared
    // distance from the center within its square
    private static String circlePredicate(String[] args) {
        final String dx = "((" + args[0] + ") - (" + args[2] + "))";
        final String dy = "((" + args[1] + ") - (" + args[3] + "))";
        return '(' + args[4] + ") >= 0 AND " + dx + " * " + dx + " + " + dy + " * " + dy + " <= (" + args[4] + ") * (" + args[4] + ')';
    }
}
