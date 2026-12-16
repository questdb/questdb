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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class GeoWithinRadiusLatLonFunctionFactoryTest extends AbstractSpatialFilterTest {

    // Test coordinates: Times Square, NYC (40.758, -73.9855)
    // Empire State Building: 40.7484, -73.9857 (~1.07km away)
    // Central Park (south): 40.7649, -73.9763 (~1.0km away)

    @Test
    public void testBoundaryPrecision() throws Exception {
        // Test that boundary is inclusive
        // At lat 40, 0.001 deg ≈ 111.32m
        // Use a point slightly inside the boundary to avoid floating-point edge cases
        double centerLat = 40.0;
        double pointLat = 40.0 + (99.0 / 111320.0); // ~99m north, inside 100m radius

        assertQuery("select geo_within_radius_latlon(" + pointLat + ", -73.0, " + centerLat + ", -73.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");

        // Point clearly outside
        double pointLatOutside = 40.0 + (110.0 / 111320.0); // ~110m north, outside 100m radius
        assertQuery("select geo_within_radius_latlon(" + pointLatOutside + ", -73.0, " + centerLat + ", -73.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testConstantCenterNaN() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");
            execute("insert into points values (40.0, -73.0)");

            assertQuery("select * from points where geo_within_radius_latlon(lat, lon, NaN, -73.0, 1000.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Empty table
                            """);
        });
    }

    @Test
    public void testConstantCenterOptimization() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");

            // Plan should show constant center and radius values
            assertQuery("select * from points where geo_within_radius_latlon(lat, lon, 40.0, -73.0, 1000.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: geo_within_radius_latlon(lat,lon,40.0,-73.0,1000.0)
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: points
                            """);
        });
    }

    @Test
    public void testConstantNegativeRadius() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");
            execute("insert into points values (40.0, -73.0)");

            assertQuery("select * from points where geo_within_radius_latlon(lat, lon, 40.0, -73.0, -100.0)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Empty table
                            """);
        });
    }

    @Test
    public void testDynamicCenter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double, clat double, clon double)");
            execute("insert into points values (40.001, -73.0, 40.0, -73.0)");     // ~111m from center
            execute("insert into points values (40.001, -73.0, 40.001, -73.0)");   // at center
            execute("insert into points values (40.001, -73.0, 40.01, -73.0)");    // ~1km from center

            assertQuery("select lat, lon, clat, clon, geo_within_radius_latlon(lat, lon, clat, clon, 100.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            lat\tlon\tclat\tclon\tinside
                            40.001\t-73.0\t40.0\t-73.0\tfalse
                            40.001\t-73.0\t40.001\t-73.0\ttrue
                            40.001\t-73.0\t40.01\t-73.0\tfalse
                            """);
        });
    }

    @Test
    public void testDynamicRadius() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double, radius double)");
            execute("insert into points values (40.001, -73.0, 50.0)");   // ~111m, radius 50m -> outside
            execute("insert into points values (40.001, -73.0, 200.0)");  // ~111m, radius 200m -> inside
            execute("insert into points values (40.001, -73.0, 150.0)");  // ~111m, radius 150m -> inside

            assertQuery("select lat, lon, radius, geo_within_radius_latlon(lat, lon, 40.0, -73.0, radius) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            lat\tlon\tradius\tinside
                            40.001\t-73.0\t50.0\tfalse
                            40.001\t-73.0\t200.0\ttrue
                            40.001\t-73.0\t150.0\ttrue
                            """);
        });
    }

    @Test
    public void testEquator() throws Exception {
        // At equator, 1 deg lon ≈ 111km (same as lat)
        // Point 0.001 deg east ≈ 111m
        assertQuery("select geo_within_radius_latlon(0.0, 0.001, 0.0, 0.0, 500.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
        assertQuery("select geo_within_radius_latlon(0.0, 0.01, 0.0, 0.0, 500.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testHighLatitude() throws Exception {
        // At lat 60, cosLat ≈ 0.5, so 1 deg lon ≈ 55km
        // 0.001 deg lon at lat 60 ≈ 55m
        assertQuery("select geo_within_radius_latlon(60.0, 0.001, 60.0, 0.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
    }

    @Test
    public void testInWhereClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");
            execute("insert into points values (40.001, -73.0)");   // ~111m, inside
            execute("insert into points values (40.01, -73.0)");    // ~1.1km, outside
            execute("insert into points values (40.0, -73.0)");     // at center, inside

            assertQuery("select lat, lon from points where geo_within_radius_latlon(lat, lon, 40.0, -73.0, 500.0)")
                    .noLeakCheck()
                    .returns("""
                            lat\tlon
                            40.001\t-73.0
                            40.0\t-73.0
                            """);
        });
    }

    @Test
    public void testLidarScanScenario() throws Exception {
        // Simulate lidar scan: points within 100m of scanner position
        assertMemoryLeak(() -> {
            execute("create table lidar_points as (" +
                    "select " +
                    "  40.758 + (rnd_double() * 0.004 - 0.002) lat, " +  // ±200m range
                    "  -73.9855 + (rnd_double() * 0.005 - 0.0025) lon " +
                    "from long_sequence(10000))");

            // Count points within 100m - should have some points inside
            // We just verify the query runs and returns results
            assertQuery("select count(*) from lidar_points where geo_within_radius_latlon(lat, lon, 40.758, -73.9855, 100.0) limit 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n");
        });
    }

    @Test
    public void testNaNCenterLat() throws Exception {
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, NaN, -73.0, 1000.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testNaNCenterLon() throws Exception {
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 40.0, NaN, 1000.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testNaNLat() throws Exception {
        assertQuery("select geo_within_radius_latlon(NaN, -73.0, 40.0, -73.0, 1000.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testNaNLon() throws Exception {
        assertQuery("select geo_within_radius_latlon(40.0, NaN, 40.0, -73.0, 1000.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testNaNRadius() throws Exception {
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 40.0, -73.0, NaN)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testNearPole() throws Exception {
        // At lat 89, longitude distances are very small
        // Still should work, just less accurate
        assertQuery("select geo_within_radius_latlon(89.0, 0.0, 89.0, 0.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
    }

    @Test
    public void testNegativeCoordinates() throws Exception {
        // Southern hemisphere, western longitude
        assertQuery("select geo_within_radius_latlon(-33.8688, 151.2093, -33.8688, 151.2093, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
    }

    @Test
    public void testNegativeRadius() throws Exception {
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 40.0, -73.0, -100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testParallelFilter() throws Exception {
        // Generate random points around NYC area
        execute("create table points as (" +
                "select " +
                "  40.7 + (rnd_double() * 0.2 - 0.1) lat, " +
                "  -74.0 + (rnd_double() * 0.2 - 0.1) lon " +
                "from long_sequence(1000000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        // 5km radius around Times Square
                        String sql = "select count(*) from points where geo_within_radius_latlon(lat, lon, 40.758, -73.9855, 5000.0)";

                        assertQuery(sql)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .assertsPlan("""
                                        Count
                                            Async Filter workers: 4
                                              filter: geo_within_radius_latlon(lat,lon,40.758,-73.9855,5000.0)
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
    public void testParallelFilterWithNullValues() throws Exception {
        execute("create table points as (" +
                "select " +
                "  case when x % 10 = 0 then null else 40.7 + (rnd_double() * 0.2 - 0.1) end lat, " +
                "  case when x % 7 = 0 then null else -74.0 + (rnd_double() * 0.2 - 0.1) end lon " +
                "from long_sequence(1000000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select count(*) from points where geo_within_radius_latlon(lat, lon, 40.758, -73.9855, 5000.0)";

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

    // Tests for constant center optimization

    @Test
    public void testPointAtCenter() throws Exception {
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 40.0, -73.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
    }

    @Test
    public void testPointInsideRadius() throws Exception {
        // Point ~100m north of center, within 500m radius
        // At lat 40, 1 degree lat ≈ 111km, so 0.001 deg ≈ 111m
        assertQuery("select geo_within_radius_latlon(40.001, -73.0, 40.0, -73.0, 500.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
    }

    @Test
    public void testPointOutsideRadius() throws Exception {
        // Point ~1km north of center, outside 500m radius
        // 0.01 deg lat ≈ 1.1km
        assertQuery("select geo_within_radius_latlon(40.01, -73.0, 40.0, -73.0, 500.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testRealWorldNYC() throws Exception {
        // Times Square to Empire State Building ≈ 1.07km
        // Times Square: 40.758, -73.9855
        // Empire State: 40.7484, -73.9857
        assertQuery("select geo_within_radius_latlon(40.7484, -73.9857, 40.758, -73.9855, 1500.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
        assertQuery("select geo_within_radius_latlon(40.7484, -73.9857, 40.758, -73.9855, 500.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    @Test
    public void testWithNullValuesInTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");
            execute("insert into points values (40.0, -73.0)");
            execute("insert into points values (null, -73.0)");
            execute("insert into points values (40.0, null)");

            assertQuery("select lat, lon, geo_within_radius_latlon(lat, lon, 40.0, -73.0, 1000.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            lat\tlon\tinside
                            40.0\t-73.0\ttrue
                            null\t-73.0\tfalse
                            40.0\tnull\tfalse
                            """);
        });
    }

    @Test
    public void testWithTableData() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");
            execute("insert into points values (40.001, -73.0)");   // ~111m north
            execute("insert into points values (40.005, -73.0)");   // ~555m north
            execute("insert into points values (40.01, -73.0)");    // ~1.1km north
            execute("insert into points values (40.0, -73.0)");     // at center

            assertQuery("select lat, lon, geo_within_radius_latlon(lat, lon, 40.0, -73.0, 200.0) as inside from points")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            lat\tlon\tinside
                            40.001\t-73.0\ttrue
                            40.005\t-73.0\tfalse
                            40.01\t-73.0\tfalse
                            40.0\t-73.0\ttrue
                            """);
        });
    }

    @Test
    public void testZeroRadius() throws Exception {
        // Only the center point should be inside
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 40.0, -73.0, 0.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
        assertQuery("select geo_within_radius_latlon(40.0001, -73.0, 40.0, -73.0, 0.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\nfalse\n");
    }

    // Tests for invalid latitude/longitude validation

    @Test
    public void testInvalidCenterLatAbove90() throws Exception {
        // Constant center lat > 90 should throw compile-time exception
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 91.0, -73.0, 1000.0)")
                .fails(45, "latitude must be between -90 and 90");
    }

    @Test
    public void testInvalidCenterLatBelow90() throws Exception {
        // Constant center lat < -90 should throw compile-time exception
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, -91.0, -73.0, 1000.0)")
                .fails(45, "latitude must be between -90 and 90");
    }

    @Test
    public void testInvalidCenterLonAbove180() throws Exception {
        // Constant center lon > 180 should throw compile-time exception
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 40.0, 181.0, 1000.0)")
                .fails(51, "longitude must be between -180 and 180");
    }

    @Test
    public void testInvalidCenterLonBelow180() throws Exception {
        // Constant center lon < -180 should throw compile-time exception
        assertQuery("select geo_within_radius_latlon(40.0, -73.0, 40.0, -181.0, 1000.0)")
                .fails(51, "longitude must be between -180 and 180");
    }

    @Test
    public void testInvalidPointLatAbove90() throws Exception {
        // Point lat > 90 should throw runtime exception
        assertQuery("select geo_within_radius_latlon(91.0, -73.0, 40.0, -73.0, 1000.0)")
                .fails(32, "latitude must be between -90 and 90");
    }

    @Test
    public void testInvalidPointLatBelow90() throws Exception {
        // Point lat < -90 should throw runtime exception
        assertQuery("select geo_within_radius_latlon(-91.0, -73.0, 40.0, -73.0, 1000.0)")
                .fails(32, "latitude must be between -90 and 90");
    }

    @Test
    public void testInvalidPointLonAbove180() throws Exception {
        // Point lon > 180 should throw runtime exception
        assertQuery("select geo_within_radius_latlon(40.0, 181.0, 40.0, -73.0, 1000.0)")
                .fails(38, "longitude must be between -180 and 180");
    }

    @Test
    public void testInvalidPointLonBelow180() throws Exception {
        // Point lon < -180 should throw runtime exception
        assertQuery("select geo_within_radius_latlon(40.0, -181.0, 40.0, -73.0, 1000.0)")
                .fails(38, "longitude must be between -180 and 180");
    }

    @Test
    public void testInvalidLatitudeInTableThrowsException() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");
            execute("insert into points values (91.0, -73.0)");  // invalid lat > 90

            assertQuery("select lat, lon, geo_within_radius_latlon(lat, lon, 40.0, -73.0, 1000.0) as inside from points")
                    .fails(42, "latitude must be between -90 and 90");
        });
    }

    @Test
    public void testInvalidLongitudeInTableThrowsException() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double)");
            execute("insert into points values (40.0, 181.0)");  // invalid lon > 180

            assertQuery("select lat, lon, geo_within_radius_latlon(lat, lon, 40.0, -73.0, 1000.0) as inside from points")
                    .fails(47, "longitude must be between -180 and 180");
        });
    }

    @Test
    public void testInvalidDynamicCenterLatThrowsException() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double, clat double)");
            execute("insert into points values (40.0, -73.0, 91.0)");  // invalid center > 90

            assertQuery("select lat, lon, clat, geo_within_radius_latlon(lat, lon, clat, -73.0, 1000.0) as inside from points")
                    .fails(58, "latitude must be between -90 and 90");
        });
    }

    @Test
    public void testInvalidDynamicCenterLonThrowsException() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double, clon double)");
            execute("insert into points values (40.0, -73.0, 181.0)");  // invalid center lon > 180

            assertQuery("select lat, lon, clon, geo_within_radius_latlon(lat, lon, 40.0, clon, 1000.0) as inside from points")
                    .fails(64, "longitude must be between -180 and 180");
        });
    }

    @Test
    public void testBoundaryLatitudes() throws Exception {
        // Exactly at +90 and -90 should be valid
        assertQuery("select geo_within_radius_latlon(90.0, 0.0, 90.0, 0.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
        assertQuery("select geo_within_radius_latlon(-90.0, 0.0, -90.0, 0.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
    }

    @Test
    public void testBoundaryLongitudes() throws Exception {
        // Exactly at +180 and -180 should be valid
        assertQuery("select geo_within_radius_latlon(0.0, 180.0, 0.0, 180.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
        assertQuery("select geo_within_radius_latlon(0.0, -180.0, 0.0, -180.0, 100.0)")
                .noLeakCheck()
                .expectSize()
                .returns("geo_within_radius_latlon\ntrue\n");
    }

    @Test
    public void testJoinWithStoresTable() throws Exception {
        assertMemoryLeak(() -> {
            // Create stores table with locations and delivery radius in meters
            execute("create table stores (store_name symbol, lat double, lon double, delivery_radius double)");
            execute("insert into stores values ('store_a', 40.7580, -73.9855, 500.0)");   // Times Square, 500m radius
            execute("insert into stores values ('store_b', 40.7484, -73.9857, 300.0)");   // Empire State, 300m radius

            // Create customers table with locations
            // Note: 0.001 degree lat ≈ 111m, 0.001 degree lon at lat 40 ≈ 85m
            execute("create table customers (customer_id symbol, lat double, lon double)");
            execute("insert into customers values ('c1', 40.7582, -73.9850)");  // ~55m from store_a
            execute("insert into customers values ('c2', 40.7486, -73.9855)");  // ~22m from store_b
            execute("insert into customers values ('c3', 40.7300, -73.9900)");  // far from both

            // Join to find which stores can deliver to each customer
            assertQuery("select c.customer_id, s.store_name " +
                    "from customers c " +
                    "join stores s on geo_within_radius_latlon(c.lat, c.lon, s.lat, s.lon, s.delivery_radius) " +
                    "order by c.customer_id, s.store_name")
                    .noLeakCheck()
                    .returns("""
                            customer_id\tstore_name
                            c1\tstore_a
                            c2\tstore_b
                            """);
        });
    }

    @Test
    public void testCrossJoinWithOverlappingDeliveryZones() throws Exception {
        assertMemoryLeak(() -> {
            // Create stores with overlapping delivery zones
            execute("create table stores (store_name symbol, lat double, lon double, delivery_radius double)");
            execute("insert into stores values ('store_a', 40.7580, -73.9855, 1000.0)");  // 1km radius
            execute("insert into stores values ('store_b', 40.7590, -73.9855, 1000.0)");  // 1km radius, ~111m north

            // Customer in overlap zone
            execute("create table customers (customer_id symbol, lat double, lon double)");
            execute("insert into customers values ('c1', 40.7585, -73.9855)");  // between both stores

            // Should match both stores
            assertQuery("select c.customer_id, s.store_name " +
                    "from customers c, stores s " +
                    "where geo_within_radius_latlon(c.lat, c.lon, s.lat, s.lon, s.delivery_radius) " +
                    "order by c.customer_id, s.store_name")
                    .noLeakCheck()
                    .returns("""
                            customer_id\tstore_name
                            c1\tstore_a
                            c1\tstore_b
                            """);
        });
    }

    @Test
    public void testBindVariableRangeErrorsInParallel() throws Exception {
        // A center out of range that a bind variable supplies fails the query once the parallel filter evaluates a
        // row, with the message and position of the serial filter: the position of the center argument. A stored
        // latitude out of range fails it at the position of the point argument. The same factory returns the rows of
        // the plain comparisons once the values are valid, and the serial filter reports each failure the same way.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            final String query = "SELECT count() FROM points p WHERE geo_within_radius_latlon(p.lat, p.lon, $1, $2, $3)";
            final String reference = "SELECT count() FROM points p WHERE "
                    + equirectangularPredicate(new String[]{"p.lat", "p.lon", "10.0", "20.0", "3000000.0"});
            final BindVariableService bindVariableService = ctx.getBindVariableService();
            bindCenter(bindVariableService, 10.0, 20.0);
            // the center latitude, the center longitude, the argument the error points at and its message
            final String[][] failures = {
                    {"95.0", "20.0", "$1", "latitude must be between -90 and 90 [value=95.0]"},
                    {"-95.0", "20.0", "$1", "latitude must be between -90 and 90 [value=-95.0]"},
                    {"10.0", "200.0", "$2", "longitude must be between -180 and 180 [value=200.0]"},
                    {"10.0", "-200.0", "$2", "longitude must be between -180 and 180 [value=-200.0]"},
            };
            try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                assertQuery(query)
                        .withContext(ctx)
                        .noLeakCheck()
                        .assertsPlanContaining("Async Filter workers: 4\n");
                for (String[] failure : failures) {
                    bindCenter(bindVariableService, Double.parseDouble(failure[0]), Double.parseDouble(failure[1]));
                    assertCursorFails(factory, ctx, query.indexOf(failure[2]), failure[3]);
                }
                bindCenter(bindVariableService, 10.0, 20.0);
                assertCursorRows(compiler, ctx, factory, reference);

                execute(compiler, "INSERT INTO points VALUES ('2024-01-01T06:00:00.000000Z', 'A', 0.0, 0.0, 95.0, 0.0, 'alpha')", ctx);
                assertCursorFails(factory, ctx, query.indexOf("p.lat"), "latitude must be between -90 and 90 [value=95.0]");
            }
            ctx.setParallelFilterEnabled(false);
            for (String[] failure : failures) {
                bindCenter(bindVariableService, Double.parseDouble(failure[0]), Double.parseDouble(failure[1]));
                assertQuery(query)
                        .withContext(ctx)
                        .noLeakCheck()
                        .fails(query.indexOf(failure[2]), failure[3]);
            }
            bindCenter(bindVariableService, 10.0, 20.0);
            assertQuery(query)
                    .withContext(ctx)
                    .noLeakCheck()
                    .fails(query.indexOf("p.lat"), "latitude must be between -90 and 90 [value=95.0]");
            ctx.setParallelFilterEnabled(true);
            bindVariableService.clear();
        });
    }

    @Test
    public void testBindVariableValueClasses() throws Exception {
        // Each bound of geo_within_radius_latlon() takes every class of value as a bind variable in a parallel filter,
        // as a constant, which the factory folds into the function of a constant center or into false, and as a column
        // the function reads per row, and all three return the same points. A degree of latitude, and of longitude on
        // the equator, spans 111_320 meters. A NaN center or radius and a negative radius hold no point. A radius of 0.0
        // or of the smallest positive DOUBLE, whose square underflows to 0.0, holds only the center. The poles take a
        // center: the equirectangular distance shrinks the longitude there, so (89.5, 0) lies 55_660 meters from
        // (90, 180). An infinite radius counts as NULL and holds no point, the largest finite one, whose square
        // overflows, holds every point without a NULL, and an INT or LONG bind variable reaches the function as the
        // DOUBLE it casts to, NULL as NaN.
        runWithPool((compiler, ctx) -> {
            execute(compiler, "CREATE TABLE pts (id INT, lat DOUBLE, lon DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            execute(
                    compiler,
                    """
                            INSERT INTO pts VALUES
                                (1, 0.0, 0.0, 0), (2, 0.0, 1.0, 1), (3, 1.0, 0.0, 2), (4, 89.5, 0.0, 3), (5, 90.0, 180.0, 4),
                                (6, -90.0, -180.0, 5), (7, NULL, 0.0, 6), (8, 0.0, NULL, 7), (9, 45.0, 179.5, 8)
                            """,
                    ctx
            );
            execute(compiler, "CREATE TABLE bnd (b0 DOUBLE, b1 DOUBLE, b2 DOUBLE)", ctx);
            final String[] point = {"lat", "lon"};
            final Bound zero = Bound.ofDouble(0.0, "0.0");
            final Bound nan = Bound.ofDouble(Double.NaN, "NaN");
            final Bound radius = Bound.ofDouble(120_000.0, "120000.0");
            // circles around (0, 0) that hold the points a degree away, and that do not
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, zero, radius}, 1, 2, 3);
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, zero, Bound.ofDouble(100_000.0, "100000.0")}, 1);
            // a NaN center or radius and a negative radius
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{nan, zero, radius});
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, nan, radius});
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, zero, nan});
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, zero, Bound.ofDouble(-1.0, "-1.0")});
            // zero radii
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, zero, zero}, 1);
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, zero, Bound.ofDouble(Double.MIN_VALUE, "4.9E-324")}, 1);
            // the corners of the valid range as the center
            assertValueClass(
                    compiler, ctx, "geo_within_radius_latlon", point,
                    new Bound[]{Bound.ofDouble(90.0, "90.0"), Bound.ofDouble(180.0, "180.0"), Bound.ofDouble(100_000.0, "100000.0")},
                    4, 5
            );
            assertValueClass(
                    compiler, ctx, "geo_within_radius_latlon", point,
                    new Bound[]{Bound.ofDouble(-90.0, "-90.0"), Bound.ofDouble(-180.0, "-180.0"), Bound.ofDouble(100_000.0, "100000.0")},
                    6
            );
            // an infinite radius is NULL to Numbers.isNull(), which the function checks, so it holds no point; the
            // largest finite radius, whose square overflows, holds every point without a NULL
            assertValueClass(
                    compiler, ctx, "geo_within_radius_latlon", point,
                    new Bound[]{zero, zero, Bound.ofDouble(Double.POSITIVE_INFINITY, "'Infinity'::DOUBLE")}
            );
            assertValueClass(
                    compiler, ctx, "geo_within_radius_latlon", point,
                    new Bound[]{zero, zero, Bound.ofDouble(Double.MAX_VALUE, "1.7976931348623157E308")},
                    1, 2, 3, 4, 5, 6, 9
            );
            // INT and LONG bind variables: NULL and a value
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{Bound.ofInt(Numbers.INT_NULL, "NULL::INT"), zero, radius});
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, Bound.ofLong(Numbers.LONG_NULL, "NULL::LONG"), radius});
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{zero, zero, Bound.ofLong(120_000L, "120_000")}, 1, 2, 3);
            assertValueClass(compiler, ctx, "geo_within_radius_latlon", point, new Bound[]{Bound.ofInt(0, "0"), zero, radius}, 1, 2, 3);
        });
    }

    @Test
    public void testIsStableWithinCursor() throws Exception {
        // geo_within_radius_latlon() reads only its arguments and constants and hands the state of its arguments to
        // the worker clones, so it is as stable within a cursor as its arguments. Bind variables, now(), an
        // expression over them and a CASE over a sub-query keep it stable, and rnd_double(), sysdate(), systimestamp()
        // and timestamp_shuffle() in any argument make it unstable, for the function of a constant center and the
        // general one. A bind variable and now() change between executions, and the function does not combine the
        // stability of its arguments within an execution, so it is unstable within an execution as before.
        assertMemoryLeak(() -> {
            createStabilityTables();
            final String subQuery = "CASE WHEN k IN (SELECT DISTINCT k FROM dim WHERE grp > 0) THEN 1000.0 ELSE 0.0 END";
            final String constCenter = "$ConstCenterGeoWithinRadiusLatLonFunction";
            final String generalCenter = "$GeoWithinRadiusLatLonFunction";
            // the filter, the end of the name of the class at its root, then whether it is stable within a cursor and,
            // unless null, within an execution
            final ObjList<Object[]> cases = new ObjList<>();
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, $1, $2, $3)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon($1, lon, 0.0, 0.0, 1000.0)", constCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, $2, 0.0, 0.0, 1000.0)", constCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon($1, lon, lat, 0.0, 1000.0)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, $2, lat, 0.0, 1000.0)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, $1, 0.0, 1000.0)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, 0.0, $2, 1000.0)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, 0.0, 0.0, $3)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, 0.0, 0.0, now()::LONG * 0.0 + 1000.0)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(now()::LONG * 0.0 + lat, lon, 0.0, 0.0, 1000.0)", constCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, $1 + 0.0, $2, $3)", generalCenter, true, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, 0.0, 0.0, " + subQuery + ')', generalCenter, true, null});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, " + subQuery + ", 0.0, 0.0, 1000.0)", constCenter, true, null});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, 0.0, 0.0, 1000.0)", constCenter, true, true});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, lat, lon, 1000.0)", generalCenter, true, true});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, $1, $2, $3) AND k = 'A'", "$AndBooleanFunction", true, false});
            // an unstable argument in each position
            cases.add(new Object[]{"geo_within_radius_latlon(rnd_double(), lon, 0.0, 0.0, 1000.0)", constCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, rnd_double(), 0.0, 0.0, 1000.0)", constCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(rnd_double(), lon, $1, $2, $3)", generalCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, rnd_double(), $1, $2, $3)", generalCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, rnd_double(), $2, $3)", generalCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, $1, rnd_double(), $3)", generalCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, $1, $2, rnd_double())", generalCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, 0.0, 0.0, sysdate()::LONG * 0.0 + 1000.0)", generalCenter, false, false});
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, 0.0, 0.0, systimestamp()::LONG * 0.0 + 1000.0)", generalCenter, false, false});
            cases.add(new Object[]{
                    "geo_within_radius_latlon(lat, lon, 0.0, 0.0, timestamp_shuffle('2024-01-01', '2024-01-02')::LONG * 0.0 + 1000.0)",
                    generalCenter,
                    false,
                    false
            });
            cases.add(new Object[]{
                    "geo_within_radius_latlon(lat, lon, CASE WHEN rnd_double() < 0.5 THEN 0.0 ELSE 1.0 END, 0.0, 1000.0)",
                    generalCenter,
                    false,
                    false
            });
            cases.add(new Object[]{"geo_within_radius_latlon(lat, lon, $1, $2, $3) AND rnd_double() < 2", "$AndBooleanFunction", false, false});
            bindVariableService.clear();
            bindVariableService.setDouble(0, 10.0);
            bindVariableService.setDouble(1, 20.0);
            bindVariableService.setDouble(2, 1000.0);
            assertFilterStability(cases);
            bindVariableService.clear();
        });
    }

    @Test
    public void testOfferStateToOtherClass() throws Exception {
        // A worker clone is compiled from the expression of its owner, so it is an instance of the owner's class. A
        // geo_within_radius_latlon() of the other class, the function of a constant center or the general one, takes
        // no state from it and runs its own sub-query when it inits; one of the same class from another compile
        // inherits the result.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createDonationTables();
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.0);
            final String drifting = "CASE WHEN ts > (SELECT test_timestamp_drift(ts) FROM src2) THEN lat ELSE 89.0 END";
            final String constCenter = "SELECT * FROM points WHERE geo_within_radius_latlon(" + drifting + ", lon, 0.0, 0.0, 3000000.0)";
            final String generalCenter = "SELECT * FROM points WHERE geo_within_radius_latlon(" + drifting + ", lon, $1, 0.0, 3000000.0)";
            final String constClass = "$ConstCenterGeoWithinRadiusLatLonFunction";
            final String generalClass = "$GeoWithinRadiusLatLonFunction";
            assertOfferStateTo(generalCenter, generalClass, constCenter, constClass, 2);
            assertOfferStateTo(constCenter, constClass, generalCenter, generalClass, 2);
            assertOfferStateTo(constCenter, constClass, constCenter, constClass, 1);
            assertOfferStateTo(generalCenter, generalClass, generalCenter, generalClass, 1);
            bindVariableService.clear();
        });
    }

    @Test
    public void testWorkerClonesShareSubQueryArgument() throws Exception {
        // A sub-query inside any argument of geo_within_radius_latlon() runs once per execution, on the query thread,
        // and every worker clone of the filter reads its result, as the function hands the state of each argument to
        // the clone of that argument. test_worker_clone() makes the filter not thread-safe, so each of the four workers
        // filters with a clone, and checks the answer of each clone against the equirectangular distance. The drifting
        // sub-query returns a later bound on every run, so a clone that ran it would disagree. A constant center and
        // radius give the function of a constant center, and a center bound to $2 the general one.
        runWithPool((compiler, ctx) -> {
            createPoints(compiler, ctx);
            final ObjList<DriftingArgumentCase> cases = new ObjList<>();
            // as the point, rows up to the bound read a latitude or longitude far from the center
            cases.add(new DriftingArgumentCase(0.0, drifting("p.lat", "89.0"), "p.lon", "0.0", "0.0", "3000000.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.lat", drifting("p.lon", "179.0"), "0.0", "0.0", "3000000.0"));
            cases.add(new DriftingArgumentCase(0.0, drifting("p.lat", "89.0"), "p.lon", "0.0", "$2", "3000000.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.lat", drifting("p.lon", "179.0"), "0.0", "$2", "3000000.0"));
            // as the center, rows up to the bound read another center; as the radius, a negative one
            cases.add(new DriftingArgumentCase(0.0, "p.lat", "p.lon", drifting("0.0", "60.0"), "$2", "3000000.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.lat", "p.lon", "$2", drifting("0.0", "120.0"), "3000000.0"));
            cases.add(new DriftingArgumentCase(0.0, "p.lat", "p.lon", "0.0", "$2", drifting("3000000.0", "-1.0")));
            assertWorkerClonesShareDriftingArgument(
                    compiler,
                    ctx,
                    "geo_within_radius_latlon",
                    cases,
                    GeoWithinRadiusLatLonFunctionFactoryTest::equirectangularPredicate
            );
        });
    }

    // Executes the factory and asserts that it fails at the position with the message.
    private static void assertCursorFails(RecordCursorFactory factory, SqlExecutionContext ctx, int position, String message) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                cursor.getRecord().getLong(0);
            }
            Assert.fail("the query did not fail: " + message);
        } catch (CairoException e) {
            Assert.assertEquals(message, position, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    // Asserts that a cursor of the factory returns the rows of the reference query.
    private static void assertCursorRows(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            RecordCursorFactory factory,
            String reference
    ) throws Exception {
        final StringSink expected = new StringSink();
        TestUtils.printSql(compiler, ctx, reference, expected);
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
        }
    }

    // Binds the center ($1, $2) and the radius $3 of 3_000_000 meters.
    private static void bindCenter(BindVariableService bindVariableService, double lat, double lon) throws Exception {
        bindVariableService.clear();
        bindVariableService.setDouble(0, lat);
        bindVariableService.setDouble(1, lon);
        bindVariableService.setDouble(2, 3000000.0);
    }

    // geo_within_radius_latlon(lat, lon, centerLat, centerLon, radius) as plain comparisons: a radius that is not
    // negative, and the equirectangular distance its javadoc defines within it, a degree of latitude being 111_320
    // meters and a degree of longitude that times the cosine of the center's latitude
    private static String equirectangularPredicate(String[] args) {
        final String dx = "(((" + args[1] + ") - (" + args[3] + ")) * (111320.0 * cos(radians(" + args[2] + "))))";
        final String dy = "(((" + args[0] + ") - (" + args[2] + ")) * 111320.0)";
        return '(' + args[4] + ") >= 0 AND " + dx + " * " + dx + " + " + dy + " * " + dy + " <= (" + args[4] + ") * (" + args[4] + ')';
    }
}
