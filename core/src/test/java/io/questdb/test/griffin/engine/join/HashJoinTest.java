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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

public class HashJoinTest extends AbstractCairoTest {

    @Test
    public void testHashFullJoinFilteredSwappedEmitsMatchedLeftRowOnce() throws Exception {
        assertMemoryLeak(() -> {
            createSwappedFullJoinTables("INT");
            // l has fewer rows than r, so the cursor swaps sides; the filter is true on a NULL r side
            assertQuery("SELECT * FROM l FULL JOIN r ON r.k = l.k AND (l.v > 1 OR r.v IS NULL) ORDER BY l.k, l.v, r.k, r.v")
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join Light", "filter:")
                    .withBatchPlanContaining("Hash Full Join", "condition: l.k = r.k", "filter: l.v > 1 OR r.v IS NULL")
                    .returns("""
                            k\tv\tk1\tv1
                            null\tnull\tnull\t2
                            null\tnull\tnull\t3
                            null\tnull\tnull\t3
                            null\tnull\t3\t1
                            1\t1\tnull\tnull
                            1\t1\tnull\tnull
                            1\t3\t1\t5
                            2\t2\t2\t3
                            2\t2\t2\t3
                            2\t2\t2\t3
                            2\t2\t2\t3
                            """);
        });
    }

    @Test
    public void testHashFullJoinFilteredSwappedKeepsUnmatchedLeftRows() throws Exception {
        assertMemoryLeak(() -> {
            createSwappedFullJoinTables("INT");
            // l has fewer rows than r, so the cursor swaps sides; the filter is false on a NULL r side
            assertQuery("SELECT * FROM l FULL JOIN r ON r.k = l.k AND r.v > 5 ORDER BY l.k, l.v, r.k, r.v")
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join Light", "filter:")
                    .withBatchPlanContaining("Hash Full Join", "condition: l.k = r.k", "filter: r.v > 5")
                    .returns("""
                            k\tv\tk1\tv1
                            null\tnull\tnull\t2
                            null\tnull\tnull\t3
                            null\tnull\tnull\t3
                            null\tnull\t1\t5
                            null\tnull\t2\t3
                            null\tnull\t2\t3
                            null\tnull\t3\t1
                            1\t1\tnull\tnull
                            1\t1\tnull\tnull
                            1\t3\tnull\tnull
                            2\t2\tnull\tnull
                            2\t2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testHashFullJoinFilteredSwappedKeepsUnmatchedLeftRowsSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            createSwappedFullJoinTables("SYMBOL");
            assertQuery("SELECT * FROM l FULL JOIN r ON r.k = l.k AND r.v > 5 ORDER BY l.k, l.v, r.k, r.v")
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join Light", "symbolKeyJoin: true", "filter:")
                    .withBatchPlanContaining("Hash Full Join", "condition: l.k = r.k", "filter: r.v > 5")
                    .returns("""
                            k\tv\tk1\tv1
                            \tnull\t\t2
                            \tnull\t\t3
                            \tnull\t\t3
                            \tnull\t1\t5
                            \tnull\t2\t3
                            \tnull\t2\t3
                            \tnull\t3\t1
                            1\t1\t\tnull
                            1\t1\t\tnull
                            1\t3\t\tnull
                            2\t2\t\tnull
                            2\t2\t\tnull
                            """);
        });
    }

    @Test
    public void testHashFullJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o FULL JOIN fills f ON o.sym = f.sym AND o.venue = f.venue ORDER BY o.ts, f.qty")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Hash Full Outer Join Light", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Hash Full Join", "condition: o.sym = f.sym AND o.venue = f.venue")
                    .returns("""
                            ts\tsym\tqty
                            \t\t30
                            \t\t40
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    @Test
    public void testHashFullJoinSymbolAndStringKeyIndexCollisionFiltered() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o FULL JOIN fills f ON o.sym = f.sym AND o.venue = f.venue AND f.qty <> 20 ORDER BY o.ts, f.qty")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Hash Full Outer Join Light", "symbolKeyJoin: true", "filter:")
                    .withBatchPlanContaining("Hash Full Join", "condition: o.sym = f.sym AND o.venue = f.venue", "filter: f.qty <> 20")
                    .returns("""
                            ts\tsym\tqty
                            \t\t20
                            \t\t30
                            \t\t40
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\tnull
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    @Test
    public void testHashFullJoinSymbolAndStringKeyIndexCollisionFilteredFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o FULL JOIN fills f ON o.sym = f.sym AND o.venue = f.venue AND f.qty <> 20 ORDER BY o.ts, f.qty")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tqty
                            \t\t20
                            \t\t30
                            \t\t40
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\tnull
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    @Test
    public void testHashFullJoinSymbolAndStringKeyIndexCollisionFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o FULL JOIN fills f ON o.sym = f.sym AND o.venue = f.venue ORDER BY o.ts, f.qty")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tqty
                            \t\t30
                            \t\t40
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    /**
     * Check that hash join factory doesn't allocate substantial amounts of memory prior to- and after cursor execution.
     * This is tricky because:
     * - memory allocation is delayed (so malloc() doesn't really allocate)
     * - most objects malloc but don't touch memory
     * - rss/wss can jump up and down due to gc, os, etc.
     */
    @Test
    public void testHashJoinDoesNotAllocateMemoryPriorToCursorOpenAndAfterCursorCloseForNonEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table weather_data_historical (
                      sensor_time timestamp not null,
                      sensor_day symbol,
                      min_temperature_out float,
                      max_temperature_out float,
                      avg_temperature_out float,
                      snow_height float,
                      rain_acc_24h float,
                      max_wind_gust_speed float
                    )
                    TIMESTAMP(sensor_time);""", sqlExecutionContext);

            execute("""
                    insert into weather_data_historical\s
                    select cast(x*1000000000 as timestamp), to_str( cast(x*1000000000 as timestamp), 'MM-dd'),\s
                           rnd_float()*100, rnd_float()*100, rnd_float()*100, rnd_float()*200, rnd_float()*100, rnd_float()*300
                    from long_sequence(1000);""");

            // allocate readers eagerly (at least one for each join) so that final getMem() doesn't report them as diff
            TableReader[] readers = new TableReader[10];
            try {
                for (int i = 0; i < readers.length; i++) {
                    readers[i] = getReader("weather_data_historical");
                }
            } finally {
                Misc.free(readers);
            }

            long tagBeforeFactory = getMemUsedByFactories();
            System.gc();

            try (
                    final RecordCursorFactory factory = select(
                            """
                                      select a1.sensor_day,\s
                                      warmest_day, to_str(a2.sensor_time, 'yyyy') as warmest_day_year,\s
                                      coldest_day, to_str(a3.sensor_time, 'yyyy') as coldest_day_year,
                                      warmest_night, to_str(a4.sensor_time, 'yyyy') as warmest_night_year,
                                      coldest_night, to_str(a5.sensor_time, 'yyyy') as coldest_night_year,
                                      max_snow_height, to_str(a6.sensor_time, 'yyyy') as max_snow_height_year,
                                      max_wind_gust_overall, to_str(a7.sensor_time, 'yyyy') as max_wind_gust_year,
                                      avg_temperature
                                      from
                                      (
                                        select sensor_day,\s
                                        max(max_temperature_out) as warmest_day, min(max_temperature_out) as coldest_day,\s
                                        max(min_temperature_out) as warmest_night, min(min_temperature_out) as coldest_night,\s
                                        max(rain_acc_24h) as max_rain, max(snow_height) as max_snow_height,\s
                                        max(max_wind_gust_speed) as max_wind_gust_overall,\s
                                        avg(avg_temperature_out) as avg_temperature
                                        from weather_data_historical\s
                                        group by sensor_day
                                      ) a1
                                      left join weather_data_historical a2 on (a1.sensor_day = a2.sensor_day and warmest_day = a2.max_temperature_out)
                                      left join weather_data_historical a3 on (a1.sensor_day = a3.sensor_day and coldest_day = a3.max_temperature_out)
                                      left join weather_data_historical a4 on (a1.sensor_day = a4.sensor_day and warmest_night = a4.min_temperature_out)
                                      left join weather_data_historical a5 on (a1.sensor_day = a5.sensor_day and coldest_night = a5.min_temperature_out)
                                      left join weather_data_historical a6 on (a1.sensor_day = a6.sensor_day and max_snow_height = a6.snow_height and a6.snow_height > 0)
                                      left join weather_data_historical a7 on (a1.sensor_day = a7.sensor_day and max_wind_gust_overall = a7.max_wind_gust_speed)\
                                    """
                    )
            ) {
                long freeCount;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.drainCursor(cursor);
                    freeCount = Unsafe.getFreeCount();
                }

                Assert.assertTrue(freeCount < Unsafe.getFreeCount());
                Assert.assertTrue(getMemUsedByFactories() < tagBeforeFactory + 1024 * 1024);
            }
        });
    }

    @Test
    public void testHashJoinEmptyNonAsciiVarcharKey() throws Exception {
        // Reproduces a crash reported against QuestDB 3.3.x: an inner (hash) join on a VARCHAR
        // key failed with an AssertionError in UnorderedVarcharMap.putVarchar when a join key
        // held an empty, non-ASCII VARCHAR. An empty varchar is ASCII by definition, but the
        // Utf8Sequence contract lets a value report isAscii() == false for it, and such values
        // exist at rest. Its packed (hash, size, flags) representation was 0, colliding with the
        // map's empty-slot sentinel. The same data worked through an ASOF join, which does not
        // use the varchar hash map.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k VARCHAR, v INT)");
            execute("CREATE TABLE s (k VARCHAR, w INT)");

            // "" written with the ASCII flag deliberately cleared, matching at-rest data that no
            // longer round-trips through a value producer that would re-flag it as ASCII.
            Utf8String emptyNonAscii = new Utf8String(new byte[0], false);
            Assert.assertEquals(0, emptyNonAscii.size());
            Assert.assertFalse(emptyNonAscii.isAscii());

            try (TableWriter writer = getWriter("m")) {
                TableWriter.Row row = writer.newRow();
                row.putVarchar(0, new Utf8String("a"));
                row.putInt(1, 1);
                row.append();

                row = writer.newRow();
                row.putVarchar(0, emptyNonAscii);
                row.putInt(1, 2);
                row.append();
                writer.commit();
            }

            try (TableWriter writer = getWriter("s")) {
                TableWriter.Row row = writer.newRow();
                row.putVarchar(0, new Utf8String("a"));
                row.putInt(1, 10);
                row.append();

                row = writer.newRow();
                row.putVarchar(0, emptyNonAscii);
                row.putInt(1, 20);
                row.append();
                writer.commit();
            }

            assertQuery("SELECT m.v, s.w FROM m JOIN s ON m.k = s.k ORDER BY m.v")
                    .noLeakCheck()
                    .returns("""
                            v\tw
                            1\t10
                            2\t20
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsEmptyInput() throws Exception {
        assertMemoryLeak(() -> {
            createBuildSideTables();
            execute("CREATE TABLE e (id INT, x INT)");
            assertQuery("SELECT e.id, a.id FROM e JOIN a ON a.x = e.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | a     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | e     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [e.id, a.id AS id1]
                              1 - condition: e.x = a.x
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: a.x=e.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: e
                            """)
                    .returns("id\tid1\n");
            assertQuery("SELECT a.id, e.id FROM a JOIN e ON e.x = a.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | a     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | e     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [a.id, e.id AS id1]
                              1 - condition: a.x = e.x
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: e.x=a.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: e
                            """)
                    .returns("id\tid1\n");
        });
    }

    @Test
    public void testHashJoinLightBuildsSmallerFilteredInput() throws Exception {
        assertMemoryLeak(() -> {
            createBuildSideTables();
            // the filter may leave fewer rows of a than o holds, so execution picks the input to hash: it hashes the
            // filtered a, which keeps 8 rows, no more than 8 times the 3 rows of o, and reads o in its order
            assertQuery("SELECT o.id, a.id FROM o JOIN a ON a.x = o.x WHERE a.v != 7")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |* 1 | └─Hash Join    |       |       1 |
                            |  2 |   ├─Table Scan | o     |       1 |
                            |* 3 |   └─Table Scan | a     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [o.id, a.id AS id1]
                              1 - condition: o.x = a.x
                              3 - filter: a.v != 7
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: a.x=o.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: o
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: v!=7
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                            """)
                    .returns("""
                            id\tid1
                            1\t9
                            1\t6
                            1\t3
                            2\t4
                            2\t1
                            3\t8
                            3\t5
                            3\t2
                            """);
            // the filtered o holds no more rows than its table, which holds fewer rows than a, so the join hashes it
            assertQuery("SELECT o.id, a.id FROM o JOIN a ON a.x = o.x WHERE o.id != 2")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | a     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |* 4 |     └─Table Scan | o     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [o.id, a.id AS id1]
                              1 - condition: o.x = a.x
                              4 - filter: o.id != 2
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: a.x=o.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: id!=2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: o
                            """)
                    .returns("""
                            id\tid1
                            3\t2
                            1\t3
                            3\t5
                            1\t6
                            3\t8
                            1\t9
                            """);
            final String expected = """
                    id\tid1
                    2\t1
                    3\t2
                    1\t3
                    2\t4
                    3\t5
                    1\t6
                    3\t8
                    1\t9
                    """;
            assertQuery("SELECT o.id, a.id FROM o JOIN a ON a.x = o.x WHERE a.v + 0 * o.id != 7")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Filter           |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | a     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | o     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [o.id, a.id AS id1]
                              1 - filter: a.v + 0 * o.id != 7
                              2 - condition: o.x = a.x
                            """)
                    .withPlan("""
                            SelectedRecord
                                Filter filter: a.v+0*o.id!=7
                                    Hash Join Light
                                      condition: a.x=o.x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: o
                            """)
                    .returns(expected);
            assertQuery("SELECT o.id, a.id FROM o JOIN a ON a.x = o.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | a     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | o     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [o.id, a.id AS id1]
                              1 - condition: o.x = a.x
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: a.x=o.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: o
                            """)
                    .returns("""
                            id\tid1
                            2\t1
                            3\t2
                            1\t3
                            2\t4
                            3\t5
                            1\t6
                            2\t7
                            3\t8
                            1\t9
                            """);
            // the filtered a holds fewer rows than o although its table holds more, and execution hashes it
            assertQuery("SELECT o.id, a.id FROM o JOIN a ON a.x = o.x WHERE a.v = 7")
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Table Scan | a", "filter: a.v = 7", "builds the input that reports fewer rows")
                    .withPlanContaining("""
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: v=7
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                            """)
                    .returns("""
                            id\tid1
                            2\t7
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsSmallerLimitedInput() throws Exception {
        assertMemoryLeak(() -> {
            createBuildSideTables();
            // LIMIT 2 bounds the sub-query below the 3 rows of o, which then drives the join
            assertQuery("SELECT o.id, l.id FROM o JOIN (SELECT id, x FROM a LIMIT 2) l ON l.x = o.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | o     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Limit        |       |       1 |
                            |  5 |       └─Table Scan | a     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [o.id, l.id AS id1]
                              1 - condition: o.x = l.x
                              4 - limit: 2
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.x=o.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: o
                                    Hash
                                        Limit value: 2 skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                            """)
                    .returns("""
                            id\tid1
                            2\t1
                            3\t2
                            """);
            // a LIMIT of a bind variable may hold all 9 rows of a, more than the 3 rows of o, so execution hashes the
            // input that holds fewer rows
            bindVariableService.setLong("n", 2);
            assertQuery("SELECT o.id, l.id FROM o JOIN (SELECT id, x FROM a LIMIT :n) l ON l.x = o.x")
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Table Scan   | o", "Limit", "Table Scan | a", "builds the input that reports fewer rows")
                    .withPlanContaining("""
                                    Hash
                                        Limit value: :n::long[2] skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                            """)
                    .returns("""
                            id\tid1
                            2\t1
                            3\t2
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsNegativeLimitedInput() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            createConstantLimitTables();
            // LIMIT -2 holds the last 2 rows of large_input, fewer than the rows of small_input, so the plan hashes it
            assertQuery("SELECT s.id, l.id FROM small_input s JOIN (SELECT id, k FROM large_input LIMIT -2) l ON s.k = l.k")
                    .noRandomAccess()
                    .returns("""
                            id\tid1
                            99999\t199999
                            100000\t200000
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsNegativeRangeLimitedInput() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            createConstantLimitTables();
            // LIMIT -5, -2 holds 3 rows of large_input, fewer than the rows of small_input, so the plan hashes it
            assertQuery("SELECT s.id, l.id FROM small_input s JOIN (SELECT id, k FROM large_input LIMIT -5, -2) l ON s.k = l.k")
                    .noRandomAccess()
                    .returns("""
                            id\tid1
                            99996\t199996
                            99997\t199997
                            99998\t199998
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsNullLoRangeLimitedInput() throws Exception {
        assertMemoryLeak(() -> {
            createBuildSideTables();
            // LIMIT NULL::LONG, 2 reads as LIMIT 0, 2, so it holds 2 rows of a, fewer than the 3 rows of o, and the plan
            // hashes it
            assertQuery("SELECT l.id, o.id FROM (SELECT id, x FROM a LIMIT NULL::LONG, 2) l JOIN o ON l.x = o.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | o     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Limit        |       |       1 |
                            |  5 |       └─Table Scan | a     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [l.id, o.id AS id1]
                              1 - condition: l.x = o.x
                              4 - limit: null, 2
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: o.x=l.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: o
                                    Hash
                                        Limit left: nullL right: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                            """)
                    .returns("""
                            id\tid1
                            1\t2
                            2\t3
                            """);
            // LIMIT NULL::LONG, 9 returns all 9 rows of a, more than the 3 rows of o, so the plan hashes o
            assertQuery("SELECT o.id, l.id FROM o JOIN (SELECT id, x FROM a LIMIT NULL::LONG, 9) l ON l.x = o.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Limit        |       |       1 |
                            |  3 |   │ └─Table Scan | a     |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |  5 |     └─Table Scan | o     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [o.id, l.id AS id1]
                              1 - condition: o.x = l.x
                              2 - limit: null, 9
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.x=o.x
                                    Limit left: nullL right: 9
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: o
                            """)
                    .returns("""
                            id\tid1
                            2\t1
                            3\t2
                            1\t3
                            2\t4
                            3\t5
                            1\t6
                            2\t7
                            3\t8
                            1\t9
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsRangeLimitedInput() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            createConstantLimitTables();
            // LIMIT 0, 2 holds 2 rows of large_input, fewer than the rows of small_input, so the plan hashes it
            assertQuery("SELECT s.id, l.id FROM small_input s JOIN (SELECT id, k FROM large_input LIMIT 0, 2) l ON s.k = l.k")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation          | Table       | Workers |
                            ---------------------------------------------------
                            |  0 | Projection         |             |       1 |
                            |* 1 | └─Hash Join        |             |       1 |
                            |  2 |   ├─Table Scan     | small_input |       1 |
                            |  3 |   └─Hash Build     |             |       1 |
                            |  4 |     └─Limit        |             |       1 |
                            |  5 |       └─Table Scan | large_input |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [s.id, l.id AS id1]
                              1 - condition: s.k = l.k
                              4 - limit: 0, 2
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.k=s.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: small_input
                                    Hash
                                        Limit left: 0 right: 2 skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: large_input
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsRuntimeLimitedInput() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE small_input AS (SELECT x::INT id, x::INT k FROM long_sequence(100_000))");
            execute("CREATE TABLE large_input AS (SELECT x::INT id, x::INT k FROM long_sequence(200_000))");
            bindVariableService.setLong("n", 2);
            // the LIMIT may hold more rows than small_input, so execution hashes the 2 rows it holds
            final String sql = "SELECT s.id, l.id FROM small_input s JOIN (SELECT id, k FROM large_input LIMIT :n) l ON s.k = l.k";
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation        | Table       | Workers |
                            -------------------------------------------------
                            |  0 | Projection       |             |       1 |
                            |* 1 | └─Hash Join      |             |       1 |
                            |  2 |   ├─Table Scan   | small_input |       1 |
                            |  3 |   └─Limit        |             |       1 |
                            |  4 |     └─Table Scan | large_input |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [s.id, l.id AS id1]
                              1 - condition: s.k = l.k
                              3 - limit: :n
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.k=s.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: small_input
                                    Hash
                                        Limit value: :n::long[2] skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: large_input
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
            assertQuery("SELECT l.id, s.id FROM (SELECT id, k FROM large_input LIMIT :n) l JOIN small_input s ON s.k = l.k")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation        | Table       | Workers |
                            -------------------------------------------------
                            |  0 | Projection       |             |       1 |
                            |* 1 | └─Hash Join      |             |       1 |
                            |  2 |   ├─Limit        |             |       1 |
                            |  3 |   │ └─Table Scan | large_input |       1 |
                            |  4 |   └─Table Scan   | small_input |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [l.id, s.id AS id1]
                              1 - condition: l.k = s.k
                              2 - limit: :n
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: s.k=l.k
                                    Limit value: :n::long[2] skip-rows: 0 take-rows: 2
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: large_input
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: small_input
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
            assertQuery("SELECT s.id, l.id FROM small_input s JOIN (SELECT id, k FROM large_input LIMIT 2) l ON s.k = l.k")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation          | Table       | Workers |
                            ---------------------------------------------------
                            |  0 | Projection         |             |       1 |
                            |* 1 | └─Hash Join        |             |       1 |
                            |  2 |   ├─Table Scan     | small_input |       1 |
                            |  3 |   └─Hash Build     |             |       1 |
                            |  4 |     └─Limit        |             |       1 |
                            |  5 |       └─Table Scan | large_input |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [s.id, l.id AS id1]
                              1 - condition: s.k = l.k
                              4 - limit: 2
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.k=s.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: small_input
                                    Hash
                                        Limit value: 2 skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: large_input
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                execute("INSERT INTO large_input SELECT (x + 200_000)::INT, (x + 200_000)::INT FROM long_sequence(100_000)");
                bindVariableService.setLong("n", 3);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor("""
                            id\tid1
                            1\t1
                            2\t2
                            3\t3
                            """, cursor, factory.getMetadata(), true, sink);
                }
            }
        });
    }

    @Test
    public void testHashJoinLightBuildsRuntimeLimitedInputNoLargerThanOther() throws Exception {
        assertMemoryLeak(() -> {
            createBuildSideTables();
            bindVariableService.setLong("n", 2);
            // the LIMIT never holds more than the 3 rows of o, fewer than the 9 rows of a, so the plan hashes it
            final String sql = "SELECT a.id, l.id FROM a JOIN (SELECT id, x FROM o LIMIT :n) l ON l.x = a.x";
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | a     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Limit        |       |       1 |
                            |  5 |       └─Table Scan | o     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.id, l.id AS id1]
                              1 - condition: a.x = l.x
                              4 - limit: :n
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.x=a.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        Limit value: :n::long[2] skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: o
                            """)
                    .returns("""
                            id\tid1
                            1\t2
                            3\t1
                            4\t2
                            6\t1
                            7\t2
                            9\t1
                            """);
            assertQuery("SELECT l.id, a.id FROM (SELECT id, x FROM o LIMIT :n) l JOIN a ON l.x = a.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | a     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Limit        |       |       1 |
                            |  5 |       └─Table Scan | o     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [l.id, a.id AS id1]
                              1 - condition: l.x = a.x
                              4 - limit: :n
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: a.x=l.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        Limit value: :n::long[2] skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: o
                            """)
                    .returns("""
                            id\tid1
                            2\t1
                            1\t3
                            2\t4
                            1\t6
                            2\t7
                            1\t9
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                // once o holds more rows than a, no row count proves which input holds fewer rows, and only the LIMIT
                // bounds the master's rows from a, so each cursor open hashes the input whose cursor reports fewer rows
                execute("INSERT INTO o SELECT (x + 3)::INT, (x % 3 + 1)::INT FROM long_sequence(8)");
                assertCursor("""
                        id\tid1
                        1\t2
                        3\t1
                        4\t2
                        6\t1
                        7\t2
                        9\t1
                        """, factory);
                assertMasterHashed(false, factory);
            }
        });
    }

    @Test
    public void testHashJoinLightBuildsRuntimeLimitedInputs() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mid AS (SELECT x::INT id, x::INT k FROM long_sequence(500))");
            execute("CREATE TABLE big AS (SELECT x::INT id, x::INT k FROM long_sequence(1_000))");
            bindVariableService.setLong("n", 2);
            // one LIMIT bounds both inputs, so mid never holds more rows than big, and the plan hashes it
            assertQuery("SELECT m.id, b.id FROM (SELECT id, k FROM mid LIMIT :n) m JOIN (SELECT id, k FROM big LIMIT :n) b ON b.k = m.k")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Limit          |       |       1 |
                            |  3 |   │ └─Table Scan   | big   |       1 |
                            |  4 |   └─Hash Build     |       |       1 |
                            |  5 |     └─Limit        |       |       1 |
                            |  6 |       └─Table Scan | mid   |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [m.id, b.id AS id1]
                              1 - condition: m.k = b.k
                              2 - limit: :n
                              5 - limit: :n
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=m.k
                                    Limit value: :n::long[2] skip-rows: 0 take-rows: 2
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: big
                                    Hash
                                        Limit value: :n::long[2] skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: mid
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
            execute("CREATE TABLE x_input AS (SELECT x::INT id, x::INT k FROM long_sequence(200_000))");
            execute("CREATE TABLE y_input AS (SELECT x::INT id, x::INT k FROM long_sequence(200_000))");
            // two LIMITs bound the inputs, so execution hashes the one that holds fewer rows
            final String sql = "SELECT x.id, y.id FROM (SELECT id, k FROM x_input LIMIT :a) x JOIN (SELECT id, k FROM y_input LIMIT :b) y ON y.k = x.k";
            bindVariableService.setLong("a", 2);
            bindVariableService.setLong("b", 200_000);
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation        | Table   | Workers |
                            ---------------------------------------------
                            |  0 | Projection       |         |       1 |
                            |* 1 | └─Hash Join      |         |       1 |
                            |  2 |   ├─Limit        |         |       1 |
                            |  3 |   │ └─Table Scan | x_input |       1 |
                            |  4 |   └─Limit        |         |       1 |
                            |  5 |     └─Table Scan | y_input |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [x.id, y.id AS id1]
                              1 - condition: x.k = y.k
                              2 - limit: :a
                              4 - limit: :b
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: y.k=x.k
                                    Limit value: :a::long[2] skip-rows: 0 take-rows: 2
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x_input
                                    Hash
                                        Limit value: :b::long[200000] skip-rows: 0 take-rows: 200000
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: y_input
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
            bindVariableService.setLong("a", 200_000);
            bindVariableService.setLong("b", 2);
            assertQuery(sql)
                    .noRandomAccess()
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsTableUnderLargeRuntimeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1_048_576);
        assertMemoryLeak(() -> {
            createRuntimeLimitTables();
            bindVariableService.setLong("n", 1_000_000);
            assertQuery("SELECT s.id, l.id FROM s JOIN (SELECT id, k FROM l LIMIT :n) l ON s.k = l.k")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | s     |       1 |
                            |  3 |   └─Limit        |       |       1 |
                            |  4 |     └─Table Scan | l     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [s.id, l.id AS id1]
                              1 - condition: s.k = l.k
                              3 - limit: :n
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.k=s.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: s
                                    Hash
                                        Limit value: :n::long[1000000] skip-rows: 0 take-rows: 1000000
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: l
                            """)
                    .returns("""
                            id\tid1
                            1\t999998
                            2\t999999
                            3\t1000000
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsTableUnderNullRuntimeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 * 1_048_576);
        assertMemoryLeak(() -> {
            createRuntimeLimitTables();
            bindVariableService.setLong("n", Numbers.LONG_NULL);
            assertQuery("SELECT s.id, l.id FROM s JOIN (SELECT id, k FROM l LIMIT :n) l ON s.k = l.k")
                    .noRandomAccess()
                    .returns("""
                            id\tid1
                            1\t999998
                            2\t999999
                            3\t1000000
                            """);
        });
    }

    @Test
    public void testHashJoinLightBuildsSmallerSortedInput() throws Exception {
        assertMemoryLeak(() -> {
            createBuildSideTables();
            // a sort returns the rows of its input, so the 3 rows of o bound it and the join hashes it
            assertQuery("SELECT s.id, a.id FROM (SELECT id, x FROM o ORDER BY id DESC) s JOIN a ON a.x = s.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | a     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Sort         |       |       1 |
                            |  5 |       └─Table Scan | o     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [s.id, a.id AS id1]
                              1 - condition: s.x = a.x
                              4 - keys: [id desc]
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: a.x=s.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        Encode sort light
                                          keys: [id desc]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: o
                            """)
                    .returns("""
                            id\tid1
                            2\t1
                            3\t2
                            1\t3
                            2\t4
                            3\t5
                            1\t6
                            2\t7
                            3\t8
                            1\t9
                            """);
        });
    }

    @Test
    public void testHashJoinLightHashesFilteredSelfJoinInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 3)::INT k, x::INT v FROM long_sequence(10))");
            final String sql = "SELECT a.id, b.id FROM (SELECT id, k FROM t WHERE v = 7) a JOIN t b ON a.k = b.k";
            // the filtered a holds no more rows than t, which b reads whole, so the join hashes a whatever rows t holds
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | t     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Projection   |       |       1 |
                            |* 5 |       └─Table Scan | t     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.id, b.id AS id1]
                              1 - condition: a.k = b.k
                              4 - columns: [id, k]
                              5 - filter: v = 7
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                    Hash
                                        SelectedRecord
                                            Async JIT Filter workers: 1
                                              filter: v=7
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                            """)
                    .returns("""
                            id\tid1
                            7\t1
                            7\t4
                            7\t7
                            7\t10
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                execute("INSERT INTO t SELECT (x + 10)::INT, ((x + 10) % 3)::INT, (x + 10)::INT FROM long_sequence(6)");
                assertCursor("""
                        id\tid1
                        7\t1
                        7\t4
                        7\t7
                        7\t10
                        7\t13
                        7\t16
                        """, factory);
                execute("TRUNCATE TABLE t");
                assertCursor("id\tid1\n", factory);
            }
        });
    }

    @Test
    public void testHashJoinLightKeepsExecutionChoiceAcrossTableChanges() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            createSelectiveInputTables();
            try (RecordCursorFactory factory = select("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id WHERE b.ts IN '2024-01-01T00:00:00'")) {
                assertCursor("id\tid1\n1\t1\n", factory);
                // no row count decides which input execution hashes, so the plan runs on as a grows, as b loses
                // partitions and once b is empty
                execute("INSERT INTO a SELECT x + 100_000 FROM long_sequence(200_000)");
                assertCursor("id\tid1\n1\t1\n", factory);
                execute("ALTER TABLE b DROP PARTITION LIST '2024-01-02', '2024-01-03'");
                assertCursor("id\tid1\n1\t1\n", factory);
                execute("TRUNCATE TABLE b");
                assertCursor("id\tid1\n", factory);
            }
        });
    }

    @Test
    public void testHashJoinLightKeepsExecutionChoiceForUnboundedInput() throws Exception {
        assertMemoryLeak(() -> {
            createBuildSideTables();
            // no table bounds the rows of long_sequence(), so the plan leaves the choice to execution, which compares
            // the cursor sizes
            assertQuery("SELECT s.id, a.id FROM (SELECT x::INT id, x::INT x FROM long_sequence(3)) s JOIN a ON a.x = s.x")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |  0 | Projection          |               |       1 |
                            |* 1 | └─Hash Join         |               |       1 |
                            |  2 |   ├─Projection      |               |       1 |
                            |  3 |   │ └─Function Scan | long_sequence |       1 |
                            |  4 |   └─Table Scan      | a             |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [s.id, a.id AS id1]
                              1 - condition: s.x = a.x
                              2 - columns: [x::INT AS id, x::INT AS x]
                              3 - count: 3
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: a.x=s.x
                                    VirtualRecord
                                      functions: [x::int,x::int]
                                        long_sequence count: 3
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                            """)
                    .returns("""
                            id\tid1
                            2\t1
                            3\t2
                            1\t3
                            2\t4
                            3\t5
                            1\t6
                            2\t7
                            3\t8
                            1\t9
                            """);
        });
    }

    @Test
    public void testHashJoinLightLeavesBuildSideOfLateralDomainToExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lo AS (SELECT x::INT id, (x % 4 + 1)::INT x FROM long_sequence(20))");
            execute("CREATE TABLE la AS (SELECT x::INT id, x::INT x FROM long_sequence(5))");
            execute("CREATE TABLE lb AS (SELECT x::INT id, x::INT x FROM long_sequence(5))");
            // the decorrelation domain holds an unknown part of the rows of the filtered outer table, which may be
            // fewer than those of either branch table, so execution picks the input each branch hashes
            assertQuery("""
                    SELECT o.id, l.v FROM (SELECT id, x FROM lo WHERE x <= 2) o JOIN LATERAL (
                        SELECT la.id v FROM la WHERE la.x = o.x AND la.id > o.id
                        UNION ALL
                        SELECT lb.id v FROM lb WHERE lb.x = o.x AND lb.id > o.id
                    ) l""")
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------------------
                            |  Id | Operation                          | Table | Workers |
                            --------------------------------------------------------------
                            |   0 | Projection                         |       |       1 |
                            |*  1 | └─Hash Join                        |       |       1 |
                            |*  2 |   ├─Table Scan                     | lo    |       1 |
                            |   3 |   └─Hash Build                     |       |       1 |
                            |   4 |     └─Union All                    |       |       1 |
                            |   5 |       ├─Projection                 |       |       1 |
                            |*  6 |       │ └─Filter                   |       |       1 |
                            |*  7 |       │   └─Hash Join              |       |       1 |
                            |*  8 |       │     ├─Table Scan           | la    |       1 |
                            |   9 |       │     └─Hash Build           |       |       1 |
                            |* 10 |       │       └─Filter             |       |       1 |
                            |  11 |       │         └─Shared Result #1 |       |       1 |
                            |  12 |       │           └─Group By       |       |       1 |
                            |* 13 |       │             └─Table Scan   | lo    |       1 |
                            |  14 |       └─Projection                 |       |       1 |
                            |* 15 |         └─Filter                   |       |       1 |
                            |* 16 |           └─Hash Join              |       |       1 |
                            |* 17 |             ├─Table Scan           | lb    |       1 |
                            |  18 |             └─Hash Build           |       |       1 |
                            |* 19 |               └─Filter             |       |       1 |
                            |  20 |                 └─Shared Read #1   |       |       1 |
                            --------------------------------------------------------------
                            
                               0 - columns: [o.id, l.v]
                               1 - condition: o.x = l.__qdb_outer_ref__0_x AND o.id = l.__qdb_outer_ref__0_id
                               2 - filter: x <= 2
                               5 - columns: [id AS v, __qdb_outer_ref__0.__qdb_outer_ref__0_x, __qdb_outer_ref__0.__qdb_outer_ref__0_id]
                               6 - filter: id > __qdb_outer_ref__0.__qdb_outer_ref__0_id
                               7 - condition: x = __qdb_outer_ref__0.__qdb_outer_ref__0_x
                               8 - filter: x <= 2
                              10 - filter: __qdb_outer_ref__0.__qdb_outer_ref__0_x <= 2
                              11 - rows: handed out to 2 readers
                              12 - keys: [x AS __qdb_outer_ref__0_x, id AS __qdb_outer_ref__0_id]
                                   values: []
                              13 - filter: x <= 2
                              14 - columns: [id AS v, __qdb_outer_ref__0_1.__qdb_outer_ref__0_x, __qdb_outer_ref__0_1.__qdb_outer_ref__0_id]
                              15 - filter: id > __qdb_outer_ref__0_1.__qdb_outer_ref__0_id
                              16 - condition: x = __qdb_outer_ref__0_1.__qdb_outer_ref__0_x
                              17 - filter: x <= 2
                              19 - filter: __qdb_outer_ref__0_1.__qdb_outer_ref__0_x <= 2
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join
                                  condition: l.__qdb_outer_ref__0_x=o.x and l.__qdb_outer_ref__0_id=o.id
                                    Async JIT Filter workers: 1
                                      filter: 2>=x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lo
                                    Hash
                                        Union All
                                            SelectedRecord
                                                Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_id<id
                                                    Hash Join Light
                                                      condition: __qdb_outer_ref__0_x=x
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: la
                                                        Hash
                                                            Async JIT Group By workers: 1
                                                              keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                              filter: 2>=x
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: lo
                                            SelectedRecord
                                                Filter filter: __qdb_outer_ref__0_1.__qdb_outer_ref__0_id<id
                                                    Hash Join Light
                                                      condition: __qdb_outer_ref__0_x=x
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lb
                                                        Hash
                                                            SelectedRecord
                                                                (Shared)
                                                                    Async JIT Group By workers: 1
                                                                      keys: [__qdb_outer_ref__0_x,__qdb_outer_ref__0_id]
                                                                      filter: 2>=x
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: lo
                            """)
                    .returns("""
                            id\tv
                            1\t2
                            1\t2
                            """);
        });
    }

    @Test
    public void testHashJoinLightLeavesBuildSideOfSelectiveInputToExecution() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            createSelectiveInputTables();
            // each filter leaves one row of b, although b holds more rows than a, so neither input is proven never to
            // hold more rows than the other, and execution hashes the filtered b instead of the 100_000 rows of a
            assertQuery("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id WHERE b.ts IN '2024-01-01T00:00:00'")
                    .noRandomAccess()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |* 1 | └─Hash Join       |       |       1 |
                            |  2 |   ├─Table Scan    | a     |       1 |
                            |* 3 |   └─Interval Scan | b     |       1 |
                            --------------------------------------------
                            
                              0 - columns: [a.id, b.id AS id1]
                              1 - condition: a.id = b.id
                              3 - intervals: ts in [2024-01-01, 2024-01-01T00:00:01Z)
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.id=a.id
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: b
                                              intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T00:00:00.999999Z")]
                            """)
                    .returns("id\tid1\n1\t1\n");
            assertQuery("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id WHERE b.v = 1")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |* 1 | └─Hash Join    |       |       1 |
                            |  2 |   ├─Table Scan | a     |       1 |
                            |* 3 |   └─Table Scan | b     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [a.id, b.id AS id1]
                              1 - condition: a.id = b.id
                              3 - filter: b.v = 1
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.id=a.id
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: v=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """)
                    .returns("id\tid1\n1\t1\n");
            assertQuery("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id WHERE b.s = 'one'")
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Index Scan | b", "builds the input that reports fewer rows")
                    .withPlanContaining("""
                                    Hash
                                        DeferredSingleSymbolFilterPageFrame
                                            Index forward scan on: s deferred: true
                                              filter: s='one'
                                            Frame forward scan on: b
                            """)
                    .returns("id\tid1\n1\t1\n");
            assertQuery("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id WHERE b.u = 'one'")
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Table Scan | b", "filter: b.u = 'one'", "builds the input that reports fewer rows")
                    .withPlanContaining("""
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: u='one'
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """)
                    .returns("id\tid1\n1\t1\n");
        });
    }

    @Test
    public void testHashJoinLightRederivedBuildSideStaysUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id FROM long_sequence(3))");
            execute("CREATE TABLE s AS (SELECT x::INT id FROM long_sequence(9))");
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON m.id = s.id";
            final String threeRows = """
                    id\tid1
                    1\t1
                    2\t2
                    3\t3
                    """;
            try (RecordCursorFactory factory = select(sql)) {
                assertCursor(threeRows, factory);
                assertMasterHashed(true, factory);
                // a hash of m would not fit the memory limit once m holds 200_003 rows, so the join hashes s
                execute("INSERT INTO m SELECT (x + 1_000)::INT FROM long_sequence(200_000)");
                assertCursor(threeRows, factory);
                assertMasterHashed(false, factory);
                // nor would a hash of s once s holds 200_009 rows and m 3 again
                execute("TRUNCATE TABLE m");
                execute("INSERT INTO m SELECT x::INT FROM long_sequence(3)");
                execute("INSERT INTO s SELECT (x + 1_000)::INT FROM long_sequence(200_000)");
                assertCursor(threeRows, factory);
                assertMasterHashed(true, factory);
            }
        });
    }

    @Test
    public void testHashJoinLightRederivesBuildSideOfConstantLimitedInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id FROM long_sequence(3))");
            final String sql = "SELECT m.id, l.id FROM m JOIN (SELECT x::INT id FROM long_sequence(10) LIMIT 2) l ON m.id = l.id";
            // no table bounds the rows of long_sequence(), but the LIMIT never holds more than its 2 rows, fewer than the
            // 3 rows of m, so the plan hashes it
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Hash Build", "Limit", "Function Scan | long_sequence")
                    .withPlanContaining("""
                                    Hash
                                        Limit value: 2 skip-rows: 0 take-rows: 2
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                assertCursor("""
                        id\tid1
                        1\t1
                        2\t2
                        """, factory);
                assertMasterHashed(false, factory);
                // once m holds a single row, neither input is proven to hold fewer rows, and their cursors report 1 and 2
                execute("TRUNCATE TABLE m");
                execute("INSERT INTO m VALUES (2)");
                assertCursor("""
                        id\tid1
                        2\t2
                        """, factory);
                assertMasterHashed(true, factory);
            }
            // a LIMIT bounds a master the same way: its 2 rows are fewer than the 3 rows m holds after the insert
            try (RecordCursorFactory factory = select("SELECT l.id, m.id FROM (SELECT x::INT id FROM long_sequence(10) LIMIT 2) l JOIN m ON l.id = m.id")) {
                execute("INSERT INTO m VALUES (1), (3)");
                assertCursor("""
                        id\tid1
                        2\t2
                        1\t1
                        """, factory);
                assertMasterHashed(true, factory);
                // the single row of m is fewer than the 2 rows the LIMIT reports
                execute("TRUNCATE TABLE m");
                execute("INSERT INTO m VALUES (2)");
                assertCursor("""
                        id\tid1
                        2\t2
                        """, factory);
                assertMasterHashed(false, factory);
            }
            // without the LIMIT, nothing bounds the rows of long_sequence(), so execution compares the cursor sizes
            try (RecordCursorFactory factory = select("SELECT m.id, l.id FROM m JOIN (SELECT x::INT id FROM long_sequence(3)) l ON m.id = l.id")) {
                assertCursor("""
                        id\tid1
                        2\t2
                        """, factory);
                assertMasterHashed(true, factory);
                execute("INSERT INTO m VALUES (1), (3), (4)");
                assertCursor("""
                        id\tid1
                        2\t2
                        1\t1
                        3\t3
                        """, factory);
                assertMasterHashed(false, factory);
            }
        });
    }

    @Test
    public void testHashJoinLightRederivesBuildSideOverCopiedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP)");
            execute("CREATE TABLE s AS (SELECT timestamp_sequence('2024-01-01', 86_400_000_000) ts, x::INT v FROM long_sequence(9)) TIMESTAMP(ts) PARTITION BY DAY");
            // the empty m never holds more rows than the stream GROUP BY over s, so the plan hashes m; the join reads
            // the GROUP BY back by row id from a copy should it hash the GROUP BY instead
            final String sql = "SELECT m.ts, s.ts, s.c FROM m JOIN (SELECT ts, count() c FROM s GROUP BY ts) s ON m.ts = s.ts";
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Projection          |       |       1 |
                            |* 1 | └─Hash Join         |       |       1 |
                            |  2 |   ├─Stream Group By |       |       1 |
                            |  3 |   │ └─Table Scan    | s     |       1 |
                            |  4 |   └─Hash Build      |       |       1 |
                            |  5 |     └─Table Scan    | m     |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [m.ts, s.ts AS ts1, s.c]
                              1 - condition: m.ts = s.ts
                              2 - keys: [ts]
                                  values: [count() AS c]
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: s.ts=m.ts
                                    Materialize
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          values: [count(*)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: s
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: m
                            """)
                    .returns("ts\tts1\tc\n");
            try (RecordCursorFactory factory = select(sql)) {
                // the 20 rows of m outnumber the 9 the GROUP BY may hold, so each cursor open hashes the GROUP BY
                execute("INSERT INTO m SELECT timestamp_sequence('2024-01-05', 86_400_000_000) FROM long_sequence(20)");
                assertCursor("""
                        ts\tts1\tc
                        2024-01-05T00:00:00.000000Z\t2024-01-05T00:00:00.000000Z\t1
                        2024-01-06T00:00:00.000000Z\t2024-01-06T00:00:00.000000Z\t1
                        2024-01-07T00:00:00.000000Z\t2024-01-07T00:00:00.000000Z\t1
                        2024-01-08T00:00:00.000000Z\t2024-01-08T00:00:00.000000Z\t1
                        2024-01-09T00:00:00.000000Z\t2024-01-09T00:00:00.000000Z\t1
                        """, factory);
                assertMasterHashed(false, factory);
            }
        });
    }

    @Test
    public void testHashJoinLightRederivesBuildSideOverEmptiedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT)");
            execute("CREATE TABLE s AS (SELECT x::INT id FROM long_sequence(9))");
            final String sql = "SELECT m.id, s.id FROM m JOIN (SELECT id FROM s WHERE 1 = 2) s ON m.id = s.id";
            // the empty m never holds more rows than the filtered s may, so the plan hashes m
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Empty Scan   | s     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | m     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [m.id, s.id AS id1]
                              1 - condition: m.id = s.id
                            """)
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: s.id=m.id
                                    Empty table
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: m
                            """)
                    .returns("id\tid1\n");
            try (RecordCursorFactory factory = select(sql)) {
                // the empty table in place of s opens no scan of s, so no row count bounds it, and each cursor open
                // hashes the input whose cursor reports fewer rows, the slave on a tie
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(false, factory);
                execute("INSERT INTO m SELECT x::INT FROM long_sequence(20)");
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(false, factory);
            }
            // likewise for an emptied master, whose cursor reports fewer rows than s
            try (RecordCursorFactory factory = select("SELECT m.id, s.id FROM (SELECT id FROM m WHERE 1 = 2) m JOIN s ON m.id = s.id")) {
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(true, factory);
            }
        });
    }

    @Test
    public void testHashJoinLightRederivesBuildSideWhenPartitionDropShrinksProbe() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ps AS (SELECT x::INT id, x::INT v FROM long_sequence(3))");
            execute("CREATE TABLE pl AS (SELECT x::INT id, timestamp_sequence('2024-01-01', 86_400_000_000) ts FROM long_sequence(9)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT s.id, l.id FROM ps s JOIN pl l ON s.id = l.id WHERE s.v != 2";
            // the filtered ps holds no more rows than its 3, fewer than the 9 of pl, so the plan hashes it
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Hash Build", "Table Scan | ps", "filter: s.v != 2")
                    .withPlanContaining("""
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: v!=2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: ps
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            3\t3
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                execute("INSERT INTO pl SELECT (x + 9)::INT, timestamp_sequence('2024-01-10', 86_400_000_000) FROM long_sequence(5)");
                assertCursor("""
                        id\tid1
                        1\t1
                        3\t3
                        """, factory);
                assertMasterHashed(true, factory);
                // the 4 rows pl keeps still outnumber the 3 rows of ps, so each cursor open keeps hashing ps
                execute("ALTER TABLE pl DROP PARTITION WHERE ts < '2024-01-11'");
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(true, factory);
                // the filtered ps may hold more rows than the 2 of pl, and its cursor cannot tell, so the join hashes pl
                execute("TRUNCATE TABLE pl");
                execute("INSERT INTO pl VALUES (1, '2024-01-01'), (3, '2024-01-03')");
                assertCursor("""
                        id\tid1
                        1\t1
                        3\t3
                        """, factory);
                assertMasterHashed(false, factory);
                // the 2 rows the filtered ps keeps outnumber the single row of pl, so the join hashes pl
                execute("TRUNCATE TABLE pl");
                execute("INSERT INTO pl VALUES (3, '2024-01-03')");
                assertCursor("""
                        id\tid1
                        3\t3
                        """, factory);
                assertMasterHashed(false, factory);
            }
            // neither input is proven to hold fewer rows, so the plan leaves the choice to execution
            try (RecordCursorFactory factory = select(sql)) {
                // an empty ps never holds more rows than pl
                execute("TRUNCATE TABLE ps");
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(true, factory);
                // an empty pl never holds more rows than the filtered ps
                execute("TRUNCATE TABLE pl");
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(false, factory);
            }
        });
    }

    @Test
    public void testHashJoinLightRederivesBuildSideWhenSelfJoinLimitCapsProbe() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 3)::INT k FROM long_sequence(10))");
            final String sql = "SELECT a.id, b.id FROM (SELECT id, k FROM t LIMIT 100) a JOIN t b ON a.k = b.k";
            try (RecordCursorFactory factory = select(sql)) {
                // both inputs hold the 10 rows of t, so the join hashes b
                Assert.assertEquals(selfJoinPairs(10, 100), countRows(factory));
                assertMasterHashed(false, factory);
                // b grows with t past the LIMIT on a, so the join hashes a, which never holds more rows than b
                execute("INSERT INTO t SELECT (x + 10)::INT, (x % 3)::INT FROM long_sequence(300)");
                Assert.assertEquals(selfJoinPairs(310, 100), countRows(factory));
                assertMasterHashed(true, factory);
                execute("INSERT INTO t SELECT (x + 310)::INT, (x % 3)::INT FROM long_sequence(1_000)");
                Assert.assertEquals(selfJoinPairs(1_310, 100), countRows(factory));
                assertMasterHashed(true, factory);
                execute("TRUNCATE TABLE t");
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(false, factory);
            }
            // a new compile over the empty t hashes b, which never holds more rows than a then
            assertQuery(sql)
                    .withBatchPlanContaining("Hash Join", "Hash Build", "Table Scan | t")
                    .assertsPlanContaining("""
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testHashJoinLightRederivesBuildSideWhenTableSizesReverse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id FROM long_sequence(3))");
            execute("CREATE TABLE s AS (SELECT x::INT id FROM long_sequence(9))");
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON m.id = s.id";
            // m holds 3 rows and s 9, so the plan hashes m
            assertQuery(sql)
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Table Scan   | s", "Hash Build", "Table Scan | m")
                    .withPlanContaining("""
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: m
                            """)
                    .returns("""
                            id\tid1
                            1\t1
                            2\t2
                            3\t3
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                assertCursor("""
                        id\tid1
                        1\t1
                        2\t2
                        3\t3
                        """, factory);
                assertMasterHashed(true, factory);
                // as many rows in m as in s: each cursor open hashes s, as a new compile would
                execute("INSERT INTO m SELECT (x + 3)::INT FROM long_sequence(6)");
                final String nineRows = """
                        id\tid1
                        1\t1
                        2\t2
                        3\t3
                        4\t4
                        5\t5
                        6\t6
                        7\t7
                        8\t8
                        9\t9
                        """;
                assertCursor(nineRows, factory);
                assertMasterHashed(false, factory);
                execute("INSERT INTO m VALUES (10), (11)");
                assertCursor(nineRows, factory);
                assertMasterHashed(false, factory);
                // an emptied m never holds more rows than s, so the join hashes m again
                execute("TRUNCATE TABLE m");
                assertCursor("id\tid1\n", factory);
                assertMasterHashed(true, factory);
                execute("INSERT INTO m VALUES (5), (6)");
                assertCursor("""
                        id\tid1
                        5\t5
                        6\t6
                        """, factory);
                assertMasterHashed(true, factory);
            }
        });
    }

    @Test
    public void testHashJoinLightUnderLatestOnReusedAcrossInserts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE entries (ts TIMESTAMP, name VARCHAR, v INT, status CHAR) TIMESTAMP(ts) PARTITION BY MONTH WAL");
            execute("CREATE TABLE links (ts TIMESTAMP, id INT, target VARCHAR, name VARCHAR, status CHAR) TIMESTAMP(ts) PARTITION BY MONTH WAL");
            // LATEST ON copies the rows of the join under it, which reads no order of its master, so the row counts of
            // entries and links decide the input that join hashes
            final String sql = """
                    WITH
                      named AS (
                        SELECT ts, target, status, v FROM (
                          SELECT e.ts, l.target, e.status, v FROM entries e JOIN links l ON (name, ts)
                        ) LATEST ON ts PARTITION BY target
                      ),
                      linked AS (
                        SELECT ts, id, target, name, status FROM links LATEST ON ts PARTITION BY target, name
                      )
                    SELECT n.ts, l.id, l.target, n.v FROM named n JOIN linked l ON target
                    WHERE n.status = 'A' AND l.status = 'A'
                    """;
            insertLinkedEntry(1);
            drainWalQueue();
            try (RecordCursorFactory factory = select(sql)) {
                final StringSink expected = new StringSink();
                for (int n = 1; n <= 12; n++) {
                    if (n > 1) {
                        insertLinkedEntry(n);
                        if (n % 2 == 0) {
                            // links outgrows entries: the link of target t1 turns off and on again
                            execute("INSERT INTO links VALUES ('2024-02-" + (n < 10 ? "0" : "") + n + "T01:00:00.000000Z', 1, 't1', 'e1', 'D'), "
                                    + "('2024-02-" + (n < 10 ? "0" : "") + n + "T02:00:00.000000Z', 1, 't1', 'e1', 'A')");
                        }
                        drainWalQueue();
                    }
                    expected.clear();
                    expected.put("ts\tid\ttarget\tv\n");
                    for (int i = 1; i <= n; i++) {
                        expected.put("2024-01-").put(i < 10 ? "0" : "").put(i).put("T00:00:00.000000Z\t").put(i).put("\tt").put(i).put('\t').put(i).put('\n');
                    }
                    assertCursorRows(expected, factory);
                }
            }
        });
    }

    @Test
    public void testFullFatJoinReadsMasterOnceUnderSortAndLimit() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT k, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT (x % 5)::INT k, x::INT v FROM long_sequence(20))");
            final String join = "SELECT m.k, s.v FROM (SELECT k FROM m WHERE test_timestamp_counter(ts) IS NOT NULL) m JOIN s ON s.k = m.k";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                // s.k = x % 5 matches m.k = 1..4 four times each, with v = k, k + 5, k + 10 and k + 15
                assertMasterReads(compiler, join + " ORDER BY s.v DESC", """
                        19\t4
                        18\t3
                        17\t2
                        16\t1
                        14\t4
                        13\t3
                        12\t2
                        11\t1
                        9\t4
                        8\t3
                        7\t2
                        6\t1
                        4\t4
                        3\t3
                        2\t2
                        1\t1
                        """, 10);
                assertMasterReads(compiler, join + " LIMIT 3", """
                        1\t1
                        6\t1
                        11\t1
                        """, 10);
                try (RecordCursorFactory factory = compiler.compile(join, sqlExecutionContext).getRecordCursorFactory()) {
                    TestUtils.assertContains(planText(factory), "Hash Join");
                    TestTimestampCounterFactory.COUNTER.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (!isBatchEngine()) {
                            // the size of the join costs a pass over its master until the join has counted its rows
                            Assert.assertFalse(cursor.isSizeCheap());
                            Assert.assertEquals(-1, cursor.sizeEstimate());
                            Assert.assertEquals(-1, cursor.sizeUpperBound());
                            Assert.assertEquals(0, TestTimestampCounterFactory.COUNTER.get());
                            Assert.assertEquals(16, cursor.size());
                            Assert.assertEquals(10, TestTimestampCounterFactory.COUNTER.get());
                            Assert.assertTrue(cursor.isSizeCheap());
                            Assert.assertEquals(16, cursor.sizeEstimate());
                            Assert.assertEquals(16, cursor.sizeUpperBound());
                            Assert.assertEquals(10, TestTimestampCounterFactory.COUNTER.get());
                        } else {
                            // Batch streaming cursors report unknown size (-1) until drained via calculateSize().
                            Assert.assertEquals(-1, cursor.size());
                            final RecordCursor.Counter counter = new RecordCursor.Counter();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                            Assert.assertEquals(16, counter.get());
                            Assert.assertEquals(10, TestTimestampCounterFactory.COUNTER.get());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFullFatJoinOfEmptySlaveSizesWithoutReadingMaster() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT k, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k INT, v INT)");
            final String join = "SELECT m.k, s.v FROM (SELECT k FROM m WHERE test_timestamp_counter(ts) IS NOT NULL) m JOIN s ON s.k = m.k";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                try (RecordCursorFactory factory = compiler.compile(join, sqlExecutionContext).getRecordCursorFactory()) {
                    TestUtils.assertContains(planText(factory), "Hash Join");
                    TestTimestampCounterFactory.COUNTER.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // the join builds an empty map of the slave, so it has no rows, and its size reads no row
                        // of the master
                        Assert.assertFalse(cursor.hasNext());
                        if (!isBatchEngine()) {
                            Assert.assertTrue(cursor.isSizeCheap());
                            Assert.assertEquals(0, cursor.size());
                        } else {
                            Assert.assertEquals(-1, cursor.size());
                        }
                        Assert.assertEquals(0, TestTimestampCounterFactory.COUNTER.get());
                    }
                }
            }
        });
    }

    @Test
    public void testHashJoinRecordChainGrowsWithBuildRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 16 * 1024 * 1024);
        assertMemoryLeak(() -> {
            createBuildSideTables();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                try (
                        RecordCursorFactory factory = compiler.compile("SELECT o.id, a.id FROM o JOIN a ON a.x = o.x", sqlExecutionContext).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final long chainMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN);
                    Assert.assertTrue(cursor.hasNext());
                    if (!isBatchEngine()) {
                        // Batch allocates hash tables in native Rust memory rather than Java's NATIVE_RECORD_CHAIN.
                        final long chainMem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN) - chainMemBefore;
                        Assert.assertTrue(chainMem > 0);
                        Assert.assertTrue(chainMem <= 128 * 1024);
                    }
                }
            }
        });
    }

    @Test
    public void testHashJoinSharedColumnMixedStringKeyEncodings() throws Exception {
        assertMemoryLeak(() -> {
            for (String keyType : new String[]{"SYMBOL", "STRING"}) {
                execute("DROP TABLE IF EXISTS m");
                execute("DROP TABLE IF EXISTS s");
                execute("CREATE TABLE m (s1 " + keyType + ", v VARCHAR)");
                execute("INSERT INTO m VALUES ('a', 'a'), ('b', 'b'), ('c', 'x')");
                execute("CREATE TABLE s (s1 " + keyType + ", v VARCHAR)");
                execute("INSERT INTO s VALUES ('a', 'a'), ('b', 'b'), ('c', 'c')");
                final ObjList<String> onClauses = new ObjList<>();
                AsOfJoinTest.collectOnClausePermutations(new String[]{"s.s1 = m.s1", "s.v = m.v", "s.s1 = m.v"}, 0, onClauses);
                for (int i = 0, n = onClauses.size(); i < n; i++) {
                    final String on = onClauses.getQuick(i);
                    assertLightAndFullFatJoin(
                            "SELECT m.s1, m.v, s.s1 ss1, s.v sv FROM m JOIN s ON " + on + " ORDER BY m.s1, s.s1",
                            """
                                    s1\tv\tss1\tsv
                                    a\ta\ta\ta
                                    b\tb\tb\tb
                                    """,
                            null
                    );
                    assertLightAndFullFatJoin(
                            "SELECT m.s1, m.v, s.s1 ss1, s.v sv FROM m LEFT JOIN s ON " + on + " ORDER BY m.s1, s.s1",
                            """
                                    s1\tv\tss1\tsv
                                    a\ta\ta\ta
                                    b\tb\tb\tb
                                    c\tx\t\t
                                    """,
                            null
                    );
                    assertLightAndFullFatJoin(
                            "SELECT m.s1, m.v, s.s1 ss1, s.v sv FROM m RIGHT JOIN s ON " + on + " ORDER BY m.s1, s.s1",
                            """
                                    s1\tv\tss1\tsv
                                    \t\tc\tc
                                    a\ta\ta\ta
                                    b\tb\tb\tb
                                    """,
                            null
                    );
                    assertLightAndFullFatJoin(
                            "SELECT m.s1, m.v, s.s1 ss1, s.v sv FROM m FULL JOIN s ON " + on + " ORDER BY m.s1, s.s1",
                            """
                                    s1\tv\tss1\tsv
                                    \t\tc\tc
                                    a\ta\ta\ta
                                    b\tb\tb\tb
                                    c\tx\t\t
                                    """,
                            null
                    );
                }
            }
        });
    }

    @Test
    public void testHashJoinSymbolAndDecimalKeys() throws Exception {
        assertMemoryLeak(() -> {
            assertHashJoinSymbolAndDecimalKey("dec8", "DECIMAL(2,1)", "1.2", "2.3", "3.4");
            assertHashJoinSymbolAndDecimalKey("dec16", "DECIMAL(4,2)", "12.34", "23.45", "34.56");
            assertHashJoinSymbolAndDecimalKey("dec32", "DECIMAL(9,4)", "12345.6789", "23456.7890", "34567.8901");
            assertHashJoinSymbolAndDecimalKey("dec64", "DECIMAL(18,6)", "123456789012.345678", "234567890123.456789", "345678901234.567890");
            assertHashJoinSymbolAndDecimalKey(
                    "dec128",
                    "DECIMAL(38,10)",
                    "1234567890123456789012345678.9012345678",
                    "2345678901234567890123456789.0123456789",
                    "3456789012345678901234567890.1234567890"
            );
            assertHashJoinSymbolAndDecimalKey(
                    "dec256",
                    "DECIMAL(76,20)",
                    "12345678901234567890123456789012345678901234567890123456.78901234567890123456",
                    "23456789012345678901234567890123456789012345678901234567.89012345678901234567",
                    "34567890123456789012345678901234567890123456789012345678.90123456789012345678"
            );
        });
    }

    @Test
    public void testHashJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o JOIN fills f ON o.sym = f.sym AND o.venue = f.venue")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Hash Join", "Table Scan   | orders", "Hash Build", "Table Scan | fills", "condition: o.sym = f.sym AND o.venue = f.venue")
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolAndStringKeyIndexCollisionFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o JOIN fills f ON o.sym = f.sym AND o.venue = f.venue")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolAndStringKeyIndexCollisionMasterSymbolKey() throws Exception {
        // The mirror case: the SYMBOL compared with a STRING sits on the master side. The projection
        // puts fills.venue at master column 0 and orders.sym at slave column 0.
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT f.venue, o.sym, f.qty FROM fills f JOIN orders o ON f.sym = o.sym AND f.venue = o.venue")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Hash Join", "Table Scan   | fills", "Hash Build", "Table Scan | orders", "condition: f.sym = o.sym AND f.venue = o.venue")
                    .returns("""
                            venue\tsym\tqty
                            NYSE\tAAPL\t10
                            NASDAQ\tMSFT\t20
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolAndStringKeyIndexCollisionSwap() throws Exception {
        // fills has more rows than orders, so the light hash join swaps the build and probe sides.
        // The projection has no designated timestamp, so nothing pins the master before getCursor().
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            execute("""
                    INSERT INTO fills VALUES
                        ('2024-01-01T00:00:00.000000Z', 'GOOG', 'NYSE', 50),
                        ('2024-01-01T00:00:00.000000Z', 'AMZN', 'ARCA', 60)""");
            assertQuery("SELECT o.venue, o.sym, f.qty FROM orders o JOIN fills f ON o.sym = f.sym AND o.venue = f.venue")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Hash Join", "Table Scan   | fills", "Hash Build", "Table Scan | orders", "condition: o.sym = f.sym AND o.venue = f.venue")
                    .returns("""
                            venue\tsym\tqty
                            NYSE\tAAPL\t10
                            NASDAQ\tMSFT\t20
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolAndUuidKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id UUID, sym SYMBOL, v INT)");
            execute("CREATE TABLE s (id UUID, sym SYMBOL, v INT)");
            execute("""
                    INSERT INTO m VALUES
                        ('11111111-1111-1111-1111-111111111111', 'A', 1),
                        ('22222222-2222-2222-2222-222222222222', 'B', 2),
                        ('33333333-3333-3333-3333-333333333333', 'C', 3),
                        (cast(null as UUID), 'N', 4),
                        ('44444444-4444-4444-4444-444444444444', null, 5)""");
            execute("""
                    INSERT INTO s VALUES
                        ('11111111-1111-1111-1111-111111111111', 'A', 10),
                        ('22222222-2222-2222-2222-222222222222', 'X', 20),
                        ('33333333-3333-3333-3333-333333333333', 'C', 30),
                        (cast(null as UUID), 'N', 40),
                        ('44444444-4444-4444-4444-444444444444', null, 50)""");

            assertQuery("SELECT m.id, m.sym, m.v, s.v FROM m JOIN s ON m.id = s.id AND m.sym = s.sym ORDER BY m.v")
                    .noLeakCheck()
                    .returns("""
                            id\tsym\tv\tv1
                            11111111-1111-1111-1111-111111111111\tA\t1\t10
                            33333333-3333-3333-3333-333333333333\tC\t3\t30
                            \tN\t4\t40
                            44444444-4444-4444-4444-444444444444\t\t5\t50
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolAndVarcharKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("VARCHAR");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o JOIN fills f ON o.sym = f.sym AND o.venue = f.venue")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Hash Join", "Table Scan   | orders", "Hash Build", "Table Scan | fills", "condition: o.sym = f.sym AND o.venue = f.venue")
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolKeysSharedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (a SYMBOL, c SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        ('X', 'Y', '2024-01-01T00:00:01Z'),
                        ('Y', 'X', '2024-01-01T00:00:02Z'),
                        ('X', 'X', '2024-01-01T00:00:03Z')
                    """);
            execute("CREATE TABLE m (mx SYMBOL, my SYMBOL, mz SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('X', 'X', 'X', '2024-01-01T00:00:03Z'),
                        ('X', 'X', 'X', '2024-01-01T00:00:04Z'),
                        ('Y', 'Y', 'Y', '2024-01-01T00:00:05Z')
                    """);
            final String innerExpected = """
                    ts\tsts\ta\tc
                    2024-01-01T00:00:03.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    """;
            final String masterOuterExpected = """
                    ts\tsts\ta\tc
                    2024-01-01T00:00:03.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:05.000000Z\t\t\t
                    """;
            final String slaveOuterExpected = """
                    ts\tsts\ta\tc
                    \t2024-01-01T00:00:01.000000Z\tX\tY
                    \t2024-01-01T00:00:02.000000Z\tY\tX
                    2024-01-01T00:00:03.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    """;
            final String fullExpected = """
                    ts\tsts\ta\tc
                    \t2024-01-01T00:00:01.000000Z\tX\tY
                    \t2024-01-01T00:00:02.000000Z\tY\tX
                    2024-01-01T00:00:03.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:04.000000Z\t2024-01-01T00:00:03.000000Z\tX\tX
                    2024-01-01T00:00:05.000000Z\t\t\t
                    """;
            final ObjList<String> onClauses = new ObjList<>();
            AsOfJoinTest.collectOnClausePermutations(new String[]{"s.c = m.mx", "s.a = m.mz", "s.a = m.mx"}, 0, onClauses);
            AsOfJoinTest.collectOnClausePermutations(new String[]{"s.a = m.mx", "s.c = m.mz", "s.c = m.mx", "s.a = m.my"}, 0, onClauses);
            final String select = "SELECT m.ts, s.ts sts, s.a, s.c FROM ";
            final String orderBy = " ORDER BY m.ts, s.ts";
            for (int i = 0, n = onClauses.size(); i < n; i++) {
                final String on = " ON " + onClauses.getQuick(i);
                assertLightAndFullFatJoin(select + "m JOIN s" + on + orderBy, innerExpected, "ts");
                assertLightAndFullFatJoin(select + "s JOIN m" + on + orderBy, innerExpected, "ts");
                assertLightAndFullFatJoin(select + "m LEFT JOIN s" + on + orderBy, masterOuterExpected, "ts");
                assertLightAndFullFatJoin(select + "s LEFT JOIN m" + on + orderBy, slaveOuterExpected, "ts");
                assertLightAndFullFatJoin(select + "m RIGHT JOIN s" + on + orderBy, slaveOuterExpected, "ts");
                assertLightAndFullFatJoin(select + "m FULL JOIN s" + on + orderBy, fullExpected, "ts");
            }
        });
    }

    @Test
    public void testHashJoinSymbolKeysSwap() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (sym1 SYMBOL, sym2 SYMBOL, v INT)");
            execute("CREATE TABLE s (sym1 SYMBOL, sym2 SYMBOL, v INT)");
            // Master has 2 rows, slave has 6 rows -> swap fires.
            execute("""
                    INSERT INTO m VALUES
                        ('A', 'X', 1),
                        ('B', 'Y', 2)""");
            execute("""
                    INSERT INTO s VALUES
                        ('A', 'X', 10),
                        ('A', 'Y', 11),
                        ('B', 'X', 12),
                        ('B', 'Y', 13),
                        ('C', 'X', 14),
                        ('C', 'Y', 15)""");

            assertQuery("SELECT m.sym1, m.sym2, m.v, s.v FROM m JOIN s ON m.sym1 = s.sym1 AND m.sym2 = s.sym2 ORDER BY m.v")
                    .noLeakCheck()
                    .returns("""
                            sym1\tsym2\tv\tv1
                            A\tX\t1\t10
                            B\tY\t2\t13
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolKeysSwapWithCrossColumnIndices() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (sym1 SYMBOL, sym2 SYMBOL, v INT)");
            execute("CREATE TABLE s (sym2 SYMBOL, sym1 SYMBOL, v INT)");
            execute("""
                    INSERT INTO m VALUES
                        ('A', 'X', 1),
                        ('B', 'Y', 2)""");
            execute("""
                    INSERT INTO s VALUES
                        ('X', 'A', 10),
                        ('Y', 'A', 11),
                        ('X', 'B', 12),
                        ('Y', 'B', 13),
                        ('X', 'C', 14),
                        ('Y', 'C', 15)""");

            assertQuery("SELECT m.sym1, m.sym2, m.v, s.v FROM m JOIN s ON m.sym1 = s.sym1 AND m.sym2 = s.sym2 ORDER BY m.v")
                    .noLeakCheck()
                    .returns("""
                            sym1\tsym2\tv\tv1
                            A\tX\t1\t10
                            B\tY\t2\t13
                            """);
        });
    }

    @Test
    public void testHashJoinSymbolKeysSymbolMissingFromOtherSide() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (sym SYMBOL, v INT)");
            execute("CREATE TABLE s (sym SYMBOL, v INT)");
            execute("""
                    INSERT INTO m VALUES
                        ('A', 1),
                        ('B', 2),
                        ('C', 3)""");
            execute("""
                    INSERT INTO s VALUES
                        ('A', 10),
                        ('B', 20),
                        ('D', 40)""");

            assertQuery("SELECT * FROM m JOIN s ON m.sym = s.sym ORDER BY m.v")
                    .noLeakCheck()
                    .returns("""
                            sym\tv\tsym1\tv1
                            A\t1\tA\t10
                            B\t2\tB\t20
                            """);
            assertQuery("SELECT * FROM m LEFT JOIN s ON m.sym = s.sym ORDER BY m.v")
                    .noLeakCheck()
                    .returns("""
                            sym\tv\tsym1\tv1
                            A\t1\tA\t10
                            B\t2\tB\t20
                            C\t3\t\tnull
                            """);
            assertQuery("SELECT * FROM m RIGHT JOIN s ON m.sym = s.sym ORDER BY s.v")
                    .noLeakCheck()
                    .returns("""
                            sym\tv\tsym1\tv1
                            A\t1\tA\t10
                            B\t2\tB\t20
                            \tnull\tD\t40
                            """);
            assertQuery("SELECT * FROM m FULL JOIN s ON m.sym = s.sym ORDER BY m.v, s.v")
                    .noLeakCheck()
                    .returns("""
                            sym	v	sym1	v1
                            	null	D	40
                            A	1	A	10
                            B	2	B	20
                            C	3		null
                            """);
        });
    }

    @Test
    public void testHashJoinTimestampAndTimestampNsNullKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (id INT, x TIMESTAMP)");
            execute("INSERT INTO ta VALUES (1, NULL), (2, '2024-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE tb (k TIMESTAMP_NS, v INT)");
            execute("INSERT INTO tb VALUES (NULL, 10), ('2024-01-01T00:00:00.000000000Z', 20), ('1970-01-01T00:00:00.000000000Z', 30)");
            execute("CREATE TABLE ma (id INT, x TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ma VALUES (1, NULL, '2024-01-02T00:00:00.000000Z'), (2, '2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE mb (k TIMESTAMP_NS, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO mb VALUES
                        (NULL, 10, '2024-01-01T00:00:00.000000Z'),
                        ('2024-01-01T00:00:00.000000000Z', 20, '2024-01-01T00:00:00.000000Z'),
                        ('1970-01-01T00:00:00.000000000Z', 30, '2024-01-01T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE pa (id INT, x TIMESTAMP, y TIMESTAMP)");
            execute("""
                    INSERT INTO pa VALUES
                        (1, NULL, '1970-01-01T00:00:00.000000Z'),
                        (2, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                        (3, '2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE pb (k TIMESTAMP_NS, v INT)");
            execute("INSERT INTO pb VALUES ('1970-01-01T00:00:00.000000000Z', 10), ('2024-01-01T00:00:00.000000000Z', 20)");

            final String matched = """
                    id\tv
                    1\t10
                    2\t20
                    """;
            final String rightOuter = """
                    id\tv
                    null\t30
                    1\t10
                    2\t20
                    """;
            for (int copierType = 0; copierType <= RecordSinkFactory.SINK_TYPE_LOOPING; copierType++) {
                setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, copierType);
                assertQuery("SELECT ta.id, tb.v, ta.x = tb.k eq FROM ta CROSS JOIN tb ORDER BY ta.id, tb.v")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tv\teq
                                1\t10\ttrue
                                1\t20\tfalse
                                1\t30\tfalse
                                2\t10\tfalse
                                2\t20\ttrue
                                2\t30\tfalse
                                """);
                assertLightAndFullFatJoin("SELECT ta.id, tb.v FROM ta JOIN tb ON ta.x = tb.k ORDER BY ta.id", matched, null);
                assertLightAndFullFatJoin("SELECT ta.id, tb.v FROM tb JOIN ta ON ta.x = tb.k ORDER BY ta.id", matched, null);
                assertLightAndFullFatJoin("SELECT ta.id, tb.v FROM ta LEFT JOIN tb ON ta.x = tb.k ORDER BY ta.id", matched, null);
                assertLightAndFullFatJoin("SELECT ta.id, tb.v FROM ta RIGHT JOIN tb ON ta.x = tb.k ORDER BY ta.id, tb.v", rightOuter, null);
                assertLightAndFullFatJoin("SELECT ta.id, tb.v FROM ta FULL JOIN tb ON ta.x = tb.k ORDER BY ta.id, tb.v", rightOuter, null);
                assertLightAndFullFatJoin("SELECT ta.id, tb.v FROM ta CROSS JOIN tb WHERE ta.x = tb.k ORDER BY ta.id", matched, null);
                assertLightAndFullFatJoin("SELECT ma.id, mb.v FROM ma ASOF JOIN mb ON (ma.x = mb.k) ORDER BY ma.id", matched, null);
                assertLightAndFullFatJoin("SELECT ma.id, mb.v FROM ma LT JOIN mb ON (ma.x = mb.k) ORDER BY ma.id", matched, null);
                assertQuery("SELECT x FROM ta UNION SELECT k FROM tb ORDER BY x")
                        .noLeakCheck()
                        .timestamp("x")
                        .returns("""
                                x
                                
                                1970-01-01T00:00:00.000000000Z
                                2024-01-01T00:00:00.000000000Z
                                """);
                assertQuery("SELECT x FROM ta INTERSECT SELECT k FROM tb ORDER BY x")
                        .noLeakCheck()
                        .timestamp("x")
                        .returns("""
                                x
                                
                                2024-01-01T00:00:00.000000000Z
                                """);
                assertLightAndFullFatJoin(
                        "SELECT pa.id, pb.v FROM pa FULL JOIN pb ON pa.x = pb.k AND pa.y = pb.k ORDER BY pa.id, pb.v",
                        """
                                id\tv
                                null\t10
                                1\tnull
                                2\t20
                                3\tnull
                                """,
                        null
                );
            }
        });
    }

    @Test
    public void testHashJoinVarcharAggregateKey() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
        assertMemoryLeak(() -> {
            createVarcharAggregateKeyTable();
            assertVarcharAggregateKeyJoins("t");
        });
    }

    @Test
    public void testHashJoinVarcharAggregateKeyWithPrunedWindowColumn() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
        assertMemoryLeak(() -> {
            createVarcharAggregateKeyTable();
            execute("CREATE VIEW vw AS (SELECT sym, i, v, ts, row_number() OVER (PARTITION BY sym ORDER BY ts) rn FROM t)");
            assertQuery("SELECT b.sym, c.i FROM (SELECT sym, first(v) k FROM t GROUP BY sym) b JOIN vw c ON b.k = c.v")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "Hash Build", "condition: b.k = c.v")
                    .assertsPlanContaining("Hash Join Light");
            assertVarcharAggregateKeyJoins("vw");
        });
    }

    @Test
    public void testHashLeftJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o LEFT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("Hash Left Outer Join Light", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Hash Left Join", "condition: o.sym = f.sym AND o.venue = f.venue")
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    @Test
    public void testHashLeftJoinSymbolAndStringKeyIndexCollisionFiltered() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o LEFT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue AND f.qty <> 20")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("Hash Left Outer Join Light", "symbolKeyJoin: true", "filter:")
                    .withBatchPlanContaining("Hash Left Join", "condition: o.sym = f.sym AND o.venue = f.venue", "filter: f.qty <> 20")
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\tnull
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    @Test
    public void testHashLeftJoinSymbolAndStringKeyIndexCollisionFilteredFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o LEFT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue AND f.qty <> 20")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\tnull
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    @Test
    public void testHashLeftJoinSymbolAndStringKeyIndexCollisionFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o LEFT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue")
                    .noLeakCheck()
                    .fullFatJoins()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            2024-01-01T00:00:03.000000Z\tIBM\tnull
                            2024-01-01T00:00:04.000000Z\tAAPL\tnull
                            """);
        });
    }

    @Test
    public void testHashOuterJoinSymbolAndDecimalKeys() throws Exception {
        assertMemoryLeak(() -> {
            assertHashOuterJoinSymbolAndDecimalKey("dec8", "DECIMAL(2,1)", "1.2", "2.3", "3.4");
            assertHashOuterJoinSymbolAndDecimalKey("dec16", "DECIMAL(4,2)", "12.34", "23.45", "34.56");
            assertHashOuterJoinSymbolAndDecimalKey("dec32", "DECIMAL(9,4)", "12345.6789", "23456.7890", "34567.8901");
            assertHashOuterJoinSymbolAndDecimalKey("dec64", "DECIMAL(18,6)", "123456789012.345678", "234567890123.456789", "345678901234.567890");
            assertHashOuterJoinSymbolAndDecimalKey(
                    "dec128",
                    "DECIMAL(38,10)",
                    "1234567890123456789012345678.9012345678",
                    "2345678901234567890123456789.0123456789",
                    "3456789012345678901234567890.1234567890"
            );
            assertHashOuterJoinSymbolAndDecimalKey(
                    "dec256",
                    "DECIMAL(76,20)",
                    "12345678901234567890123456789012345678901234567890123456.78901234567890123456",
                    "23456789012345678901234567890123456789012345678901234567.89012345678901234567",
                    "34567890123456789012345678901234567890123456789012345678.90123456789012345678"
            );
        });
    }

    @Test
    public void testHashOuterJoinSymbolAndUuidKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id UUID, sym SYMBOL, v INT)");
            execute("CREATE TABLE s (id UUID, sym SYMBOL, v INT)");
            execute("""
                    INSERT INTO m VALUES
                        ('11111111-1111-1111-1111-111111111111', 'A', 1),
                        ('22222222-2222-2222-2222-222222222222', 'B', 2),
                        ('33333333-3333-3333-3333-333333333333', 'C', 3),
                        (cast(null as UUID), 'N', 4),
                        ('44444444-4444-4444-4444-444444444444', null, 5)""");
            execute("""
                    INSERT INTO s VALUES
                        ('11111111-1111-1111-1111-111111111111', 'A', 10),
                        ('22222222-2222-2222-2222-222222222222', 'X', 20),
                        ('33333333-3333-3333-3333-333333333333', 'C', 30),
                        (cast(null as UUID), 'N', 40),
                        ('44444444-4444-4444-4444-444444444444', null, 50)""");

            assertQuery("SELECT m.id, m.sym, m.v, s.v FROM m LEFT JOIN s ON m.id = s.id AND m.sym = s.sym ORDER BY m.v")
                    .noLeakCheck()
                    .returns("""
                            id\tsym\tv\tv1
                            11111111-1111-1111-1111-111111111111\tA\t1\t10
                            22222222-2222-2222-2222-222222222222\tB\t2\tnull
                            33333333-3333-3333-3333-333333333333\tC\t3\t30
                            \tN\t4\t40
                            44444444-4444-4444-4444-444444444444\t\t5\t50
                            """);
        });
    }

    @Test
    public void testHashOuterJoinSymbolKeysSwapFullOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (sym1 SYMBOL, sym2 SYMBOL, v INT)");
            execute("CREATE TABLE s (sym1 SYMBOL, sym2 SYMBOL, v INT)");
            execute("""
                    INSERT INTO m VALUES
                        ('A', 'X', 1),
                        ('C', 'Z', 3)""");
            execute("""
                    INSERT INTO s VALUES
                        ('A', 'X', 10),
                        ('B', 'Y', 20),
                        ('D', 'W', 30),
                        ('E', 'V', 40),
                        ('F', 'U', 50)""");

            assertQuery("SELECT * FROM m FULL JOIN s ON m.sym1 = s.sym1 AND m.sym2 = s.sym2 ORDER BY m.v, s.v")
                    .noLeakCheck()
                    .returns("""
                            sym1	sym2	v	sym11	sym21	v1
                            		null	B	Y	20
                            		null	D	W	30
                            		null	E	V	40
                            		null	F	U	50
                            A	X	1	A	X	10
                            C	Z	3			null
                            """);
        });
    }

    @Test
    public void testHashOuterJoinWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table taba (i long, locale_name symbol )");
            execute("create table tabb (i long, state symbol, city symbol)");
            execute("insert into taba values (1, 'pl')");
            execute("insert into tabb values (1, 'a', 'pl')");
            execute("insert into tabb values (1, 'b', 'b')");

            assertQuery("select * from taba left join tabb on taba.i = tabb.i and (locale_name = state OR locale_name=city)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            i\tlocale_name\ti1\tstate\tcity
                            1\tpl\t1\ta\tpl
                            """);
            assertQuery("select * from taba right join tabb on taba.i = tabb.i and (locale_name = state OR locale_name=city)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            i\tlocale_name\ti1\tstate\tcity
                            1\tpl\t1\ta\tpl
                            null\t\t1\tb\tb
                            """);
            assertQuery("select * from taba full join tabb on taba.i = tabb.i and (locale_name = state OR locale_name=city)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            i\tlocale_name\ti1\tstate\tcity
                            1\tpl\t1\ta\tpl
                            null\t\t1\tb\tb
                            """);
        });
    }

    @Test
    public void testHashRightJoinSymbolAndStringKeyIndexCollision() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o RIGHT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue ORDER BY f.qty")
                    .noLeakCheck()
                    .withPlanContaining("Hash Right Outer Join Light", "symbolKeyJoin: true")
                    .withBatchPlanContaining("Hash Right Join", "condition: o.sym = f.sym AND o.venue = f.venue")
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            \t\t30
                            \t\t40
                            """);
        });
    }

    @Test
    public void testHashRightJoinSymbolAndStringKeyIndexCollisionFiltered() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o RIGHT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue AND f.qty <> 20 ORDER BY f.qty")
                    .noLeakCheck()
                    .withPlanContaining("Hash Right Outer Join Light", "symbolKeyJoin: true", "filter:")
                    .withBatchPlanContaining("Hash Right Join", "condition: o.sym = f.sym AND o.venue = f.venue", "filter: f.qty <> 20")
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            \t\t20
                            \t\t30
                            \t\t40
                            """);
        });
    }

    @Test
    public void testHashRightJoinSymbolAndStringKeyIndexCollisionFilteredFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o RIGHT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue AND f.qty <> 20 ORDER BY f.qty")
                    .noLeakCheck()
                    .fullFatJoins()
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            \t\t20
                            \t\t30
                            \t\t40
                            """);
        });
    }

    @Test
    public void testHashRightJoinSymbolAndStringKeyIndexCollisionFullFat() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndFills("STRING");
            assertQuery("SELECT o.ts, o.sym, f.qty FROM orders o RIGHT JOIN fills f ON o.sym = f.sym AND o.venue = f.venue ORDER BY f.qty")
                    .noLeakCheck()
                    .fullFatJoins()
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t10
                            2024-01-01T00:00:02.000000Z\tMSFT\t20
                            \t\t30
                            \t\t40
                            """);
        });
    }

    @Test
    public void testHashSelfJoinSymbolAndStringKeyIndexCollision() throws Exception {
        // A self-join compares a.sym = b.sym as raw symbol keys and does not set its bits, but
        // JoinBinder.bindJoinConditions() sets the bits for a.side = b.side_str on both sides. The projection puts
        // b.side_str at slave column 1, so the stray bit makes the master sink write a.sym (master
        // column 1) as a string while the slave sink writes b.sym as an int.
        assertMemoryLeak(() -> {
            createBook();
            assertQuery("SELECT a.ts, a.sym, b.qty FROM book a JOIN book b ON a.sym = b.sym AND a.side = b.side_str")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanContaining("Hash Join", "condition: a.sym = b.sym AND a.side = b.side_str")
                    .returns("""
                            ts\tsym\tqty
                            2024-01-01T00:00:01.000000Z\tAAPL\t1
                            2024-01-01T00:00:02.000000Z\tMSFT\t2
                            """);
        });
    }

    @Test
    public void testHashSelfJoinSymbolAndStringKeyIndexCollisionSymbolKeyJoin() throws Exception {
        // Stray bits from a.side_str = b.side make a.sym = b.sym look like a non-self-join pair, so
        // convertSymbolJoinKeysToInt() converts it and clears the bit of b.side along the way.
        assertMemoryLeak(() -> {
            createBook();
            assertQuery("SELECT a.ts, b.qty, b.sym FROM book a JOIN book b ON a.sym = b.sym AND a.side_str = b.side")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanContaining("Hash Join", "condition: a.sym = b.sym AND a.side_str = b.side")
                    .returns("""
                            ts\tqty\tsym
                            2024-01-01T00:00:01.000000Z\t1\tAAPL
                            2024-01-01T00:00:02.000000Z\t2\tMSFT
                            """);
        });
    }

    private void assertLightAndFullFatJoin(String query, String expected, String timestamp) throws Exception {
        assertQuery(query).noLeakCheck().timestamp(timestamp).sizeMayVary().returns(expected);
        final boolean isFullFatSizeKnown;
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(true);
            try (
                    RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                isFullFatSizeKnown = cursor.size() != -1;
            }
        }
        assertQuery(query).noLeakCheck().fullFatJoins().timestamp(timestamp).expectSize(isFullFatSizeKnown).returns(expected);
    }

    private void assertHashJoinSymbolAndDecimalKey(String tableSuffix, String decimalType, String id1, String id2, String id3) throws Exception {
        final String mTableName = "m_" + tableSuffix;
        final String sTableName = "s_" + tableSuffix;
        execute("CREATE TABLE " + mTableName + " (id " + decimalType + ", sym SYMBOL, v INT)");
        execute("CREATE TABLE " + sTableName + " (id " + decimalType + ", sym SYMBOL, v INT)");
        execute("""
                INSERT INTO %s VALUES
                    (%s::%s, 'A', 1),
                    (%s::%s, 'B', 2),
                    (%s::%s, 'C', 3),
                    (cast(null as %s), 'N', 4),
                    (%s::%s, null, 5)""".formatted(mTableName, id1, decimalType, id2, decimalType, id3, decimalType, decimalType, id1, decimalType));
        execute("""
                INSERT INTO %s VALUES
                    (%s::%s, 'A', 10),
                    (%s::%s, 'X', 20),
                    (%s::%s, 'C', 30),
                    (cast(null as %s), 'N', 40),
                    (%s::%s, null, 50)""".formatted(sTableName, id1, decimalType, id2, decimalType, id3, decimalType, decimalType, id1, decimalType));
        final String query = """
                SELECT %s.v, %s.v
                FROM %s
                JOIN %s ON %s.id = %s.id AND %s.sym = %s.sym
                ORDER BY %s.v
                """.formatted(
                mTableName,
                sTableName,
                mTableName,
                sTableName,
                mTableName,
                sTableName,
                mTableName,
                sTableName,
                mTableName
        );

        assertQuery(query)
                .noLeakCheck()
                .returns("""
                        v\tv1
                        1\t10
                        3\t30
                        4\t40
                        5\t50
                        """);
    }

    private void assertHashOuterJoinSymbolAndDecimalKey(String tableSuffix, String decimalType, String id1, String id2, String id3) throws Exception {
        final String mTableName = "m_" + tableSuffix;
        final String sTableName = "s_" + tableSuffix;
        execute("CREATE TABLE " + mTableName + " (id " + decimalType + ", sym SYMBOL, v INT)");
        execute("CREATE TABLE " + sTableName + " (id " + decimalType + ", sym SYMBOL, v INT)");
        execute("""
                INSERT INTO %s VALUES
                    (%s::%s, 'A', 1),
                    (%s::%s, 'B', 2),
                    (%s::%s, 'C', 3),
                    (cast(null as %s), 'N', 4),
                    (%s::%s, null, 5)""".formatted(mTableName, id1, decimalType, id2, decimalType, id3, decimalType, decimalType, id1, decimalType));
        execute("""
                INSERT INTO %s VALUES
                    (%s::%s, 'A', 10),
                    (%s::%s, 'X', 20),
                    (%s::%s, 'C', 30),
                    (cast(null as %s), 'N', 40),
                    (%s::%s, null, 50)""".formatted(sTableName, id1, decimalType, id2, decimalType, id3, decimalType, decimalType, id1, decimalType));
        final String query = """
                SELECT %s.v, %s.v
                FROM %s
                LEFT JOIN %s ON %s.id = %s.id AND %s.sym = %s.sym
                ORDER BY %s.v
                """.formatted(
                mTableName,
                sTableName,
                mTableName,
                sTableName,
                mTableName,
                sTableName,
                mTableName,
                sTableName,
                mTableName
        );

        assertQuery(query)
                .noLeakCheck()
                .returns("""
                        v\tv1
                        1\t10
                        2\tnull
                        3\t30
                        4\t40
                        5\t50
                        """);
    }

    private static void assertCursor(String expected, RecordCursorFactory factory) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
        }
    }

    /**
     * Asserts the rows of a cursor of the factory, in any order: a hash join emits its rows in the order of the input it
     * probes, which can change with the input it hashes.
     */
    private static void assertCursorRows(CharSequence expected, RecordCursorFactory factory) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            println(factory.getMetadata(), cursor, sink);
        }
        Assert.assertEquals(sortedLines(expected), sortedLines(sink));
    }

    private static long countRows(RecordCursorFactory factory) throws Exception {
        long count = 0;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                count++;
            }
        }
        return count;
    }

    private static void insertLinkedEntry(int i) throws Exception {
        final String ts = "2024-01-" + (i < 10 ? "0" : "") + i + "T00:00:00.000000Z";
        execute("INSERT INTO entries VALUES ('" + ts + "', 'e" + i + "', " + i + ", 'A')");
        execute("INSERT INTO links VALUES ('" + ts + "', " + i + ", 't" + i + "', 'e" + i + "', 'A')");
    }

    private static void assertMasterHashed(boolean expected, RecordCursorFactory factory) {
        if (!isBatchEngine()) {
            // Batch compiles to a native pipeline factory rather than legacy HashJoinLightRecordCursorFactory.
            Assert.assertEquals(expected, lightJoin(factory).isMasterHashed());
        }
    }

    private static HashJoinLightRecordCursorFactory lightJoin(RecordCursorFactory factory) {
        while (!(factory instanceof HashJoinLightRecordCursorFactory join)) {
            factory = factory.getBaseFactory();
        }
        return join;
    }

    /**
     * The pairs of rows of t with equal keys, where id i of t holds key i % 3 up to id 10 and key (i - 10) % 3 past
     * it, and the first input reads the first {@code limit} of its {@code rows} rows.
     */
    private static long selfJoinPairs(int rows, int limit) {
        final long[] limited = new long[3];
        final long[] all = new long[3];
        for (int id = 1; id <= rows; id++) {
            final int key = id <= 10 ? id % 3 : (id - 10) % 3;
            all[key]++;
            if (id <= limit) {
                limited[key]++;
            }
        }
        return limited[0] * all[0] + limited[1] * all[1] + limited[2] * all[2];
    }

    private static String sortedLines(CharSequence text) {
        final String[] lines = text.toString().split("\n");
        Arrays.sort(lines, 1, lines.length);
        return String.join("\n", lines);
    }

    private void assertVarcharAggregateKeyJoin(String aggregate, String slave, String expected) throws Exception {
        final String query = "SELECT b.sym, c.i FROM (SELECT sym, " + aggregate + "(v) k FROM t GROUP BY sym) b %s " + slave + " c ON b.k = c.v ORDER BY b.sym, c.i";
        assertLightAndFullFatJoin(String.format(query, "JOIN"), expected, null);
        assertLightAndFullFatJoin(String.format(query, "LEFT JOIN"), expected, null);
    }

    private void assertVarcharAggregateKeyJoins(String slave) throws Exception {
        assertVarcharAggregateKeyJoin("first", slave, """
                sym\ti
                a\t1
                a\t6
                b\t2
                b\t4
                c\t3
                c\t7
                """);
        assertVarcharAggregateKeyJoin("last", slave, """
                sym\ti
                a\t3
                a\t7
                b\t1
                b\t6
                c\t9
                """);
        assertVarcharAggregateKeyJoin("min", slave, """
                sym\ti
                a\t1
                a\t6
                b\t1
                b\t6
                c\t3
                c\t7
                """);
        assertVarcharAggregateKeyJoin("max", slave, """
                sym\ti
                a\t3
                a\t7
                b\t5
                c\t8
                """);
    }

    private void createBuildSideTables() throws Exception {
        execute("CREATE TABLE o AS (SELECT x::INT id, x::INT x FROM long_sequence(3))");
        execute("CREATE TABLE o2 AS (SELECT x::INT id, x::INT x FROM long_sequence(3))");
        execute("CREATE TABLE a AS (SELECT x::INT id, (x % 3 + 1)::INT x, x::INT v FROM long_sequence(9))");
    }

    private void createBook() throws Exception {
        execute("CREATE TABLE book (ts TIMESTAMP, sym SYMBOL, side SYMBOL, side_str STRING, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO book VALUES
                    ('2024-01-01T00:00:01.000000Z', 'AAPL', 'buy', 'buy', 1),
                    ('2024-01-01T00:00:02.000000Z', 'MSFT', 'sell', 'sell', 2),
                    ('2024-01-01T00:00:03.000000Z', 'IBM', 'buy', 'sell', 3)""");
    }

    /**
     * Creates orders (master) and fills (slave) for joins on a composite key that pairs
     * orders.sym = fills.sym (SYMBOL = SYMBOL) with orders.venue = fills.venue (venueType = SYMBOL).
     * <p>
     * The hash join converts the SYMBOL = SYMBOL pair to int symbol keys and compares the other
     * pair as strings. SqlCodeGenerator keeps one writeSymbolAsString BitSet for both sides, although
     * master and slave column indexes live in separate index spaces. A projection such as
     * {@code SELECT o.ts, o.sym, f.qty} puts orders.sym at master column 1 and fills.venue at slave
     * column 1, so clearing the bit of the converted master column also makes the slave sink write
     * fills.venue as an int symbol key instead of a string. The keys then never match.
     */
    private void createConstantLimitTables() throws Exception {
        execute("CREATE TABLE small_input AS (SELECT x::INT id, x::INT k FROM long_sequence(100_000))");
        execute("CREATE TABLE large_input AS (SELECT x::INT id, ((x - 1) % 100_000 + 1)::INT k FROM long_sequence(200_000))");
    }

    @Test
    public void testHashOuterJoinHasPassingSlaveRowHonorsCircuitBreaker() throws Exception {
        // LEFT JOIN NULL-extended BY_ON_RESIDUAL with NullKeyMatch.PER_PAIR walks every hashed
        // slave row inside NullKeyChains.hasPassingSlaveRow() for a master row whose key is NULL.
        // Both Light and Record filtered hash outer join factories must honor the circuit breaker
        // inside that loop.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x INT)");
            execute("CREATE TABLE b (k INT, x INT)");
            execute("CREATE TABLE c (k INT, x INT)");
            // Row 1 of a matches (1, 10) in b and (1, 0) in c so the 1st hasNext() completes the
            // hash-build phase; row 2 has k = NULL and x = 999 which fails a.x < b.x on all 201 rows.
            execute("INSERT INTO a VALUES (1, 1), (NULL, 999)");
            execute("INSERT INTO b VALUES (1, 10)");
            execute("INSERT INTO b SELECT (x + 1)::INT, 2 FROM long_sequence(200)");
            execute("INSERT INTO c VALUES (1, 0), (NULL, 0)");

            final String sql = "SELECT a.k, a.x, b.x FROM a LEFT JOIN b ON a.x < b.x JOIN c ON a.k = c.k AND b.k = c.k";
            assertCircuitBreakerTripsOnSecondRow(sql, false, "Hash Left Outer Join Light\n");
            assertCircuitBreakerTripsOnSecondRow(sql, true, "Hash Left Outer Join\n");
        });
    }

    @Test
    public void testHashOuterJoinNullKeyGateHonorsCircuitBreaker() throws Exception {
        assertMemoryLeak(() -> {
            // a TIMESTAMP_NS master key pairs with no exact type, so the LEFT join reads no key table and keeps its gate
            execute("CREATE TABLE a (k TIMESTAMP_NS, x INT)");
            execute("CREATE TABLE b (k TIMESTAMP, x INT)");
            execute("CREATE TABLE c (k TIMESTAMP, x INT)");
            execute("INSERT INTO a VALUES (1_000::TIMESTAMP_NS, 1), (NULL, 999)");
            execute("INSERT INTO b VALUES (1::TIMESTAMP, 10)");
            execute("INSERT INTO b SELECT (x + 1)::TIMESTAMP, 2 FROM long_sequence(200)");
            execute("INSERT INTO c VALUES (1::TIMESTAMP, 0)");

            final String sql = "SELECT a.k, a.x, b.x FROM a LEFT JOIN b ON a.x < b.x JOIN c ON a.k = c.k AND b.k = c.k";
            assertCircuitBreakerTripsOnSecondRow(sql, false, "Null key gate", 1);
            assertCircuitBreakerTripsOnSecondRow(sql, true, "Null key gate", 1);
        });
    }

    @Test
    public void testHashOuterJoinMatchNullKeyRowsHonorsCircuitBreaker() throws Exception {
        // RIGHT and FULL JOIN NULL-extended BY_ON_RESIDUAL with NullKeyMatch.PER_PAIR walk the
        // slave NULL-key chain inside HashOuterJoinNullKeys.matchNullKeyRows() on each master row.
        // Both Light and Record filtered hash outer join factories must honor the circuit breaker
        // inside that loop.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x INT)");
            execute("CREATE TABLE a_one (k INT, x INT)");
            execute("CREATE TABLE b (k INT, x INT)");
            execute("CREATE TABLE c (k INT, x INT)");
            // Row 1 matches on k = 1 after the hash build; row 2 also matches on k = 2 (or k = 1
            // via UNION ALL for FULL JOIN), so without circuit-breaker checks inside matchNullKeyRows
            // the 2nd hasNext() would return true after <= 5 breaker calls instead of tripping.
            // The NULL key of c keeps the NULL key gate from skipping the walk.
            execute("INSERT INTO a VALUES (1, 1), (2, 2)");
            execute("INSERT INTO a_one VALUES (1, 1)");
            execute("INSERT INTO b VALUES (1, 10), (2, 10)");
            execute("INSERT INTO b SELECT CAST(NULL AS INT), 0 FROM long_sequence(200)");
            execute("INSERT INTO c VALUES (1, 0), (2, 0), (NULL, 0)");

            final String rightSql = "SELECT a.k, a.x, b.x FROM a RIGHT JOIN b ON a.x < b.x JOIN c ON a.k = c.k AND b.k = c.k";
            assertCircuitBreakerTripsOnSecondRow(rightSql, true, "Hash Right Outer Join\n");

            // a light join hashes the smaller input: the 202-row slave b, unless the master a_many is smaller, whose rows
            // each NULL-key row of b then walks; a UNION ALL master, which no row id reads, keeps it hashing b
            execute("CREATE TABLE a_many AS (SELECT CASE WHEN x = 1 THEN 1 ELSE 5 END k, 1 x FROM long_sequence(100))");
            for (String joinType : new String[]{"Right", "Full"}) {
                final String sql = " a " + joinType + " JOIN b ON a.x < b.x JOIN c ON a.k = c.k AND b.k = c.k";
                final String unionSql = "SELECT a.k, a.x, b.x FROM (SELECT * FROM a_one UNION ALL SELECT * FROM a_one)" + sql;
                assertCircuitBreakerTripsOnSecondRow(unionSql, false, "Hash " + joinType + " Outer Join Light\n");
                assertCircuitBreakerTripsOnSecondRow(unionSql, true, "Hash " + joinType + " Outer Join\n");
                assertCircuitBreakerTripsOnSecondRow("SELECT a.k, a.x, b.x FROM a_many" + sql, false, "Hash " + joinType + " Outer Join Light\n");
            }
        });
    }

    private static void assertCircuitBreakerTripsOnSecondRow(
            String sql,
            boolean fullFatJoins,
            String expectedPlanFragment
    ) throws Exception {
        assertCircuitBreakerTripsOnSecondRow(sql, fullFatJoins, expectedPlanFragment, 10);
    }

    private static void assertCircuitBreakerTripsOnSecondRow(
            String sql,
            boolean fullFatJoins,
            String expectedPlanFragment,
            long tripAfter
    ) throws Exception {
        final TripAfterCircuitBreaker breaker = new TripAfterCircuitBreaker();
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                        .with(AllowAllSecurityContext.INSTANCE, null, null, -1, breaker)
        ) {
            compiler.setFullFatJoins(fullFatJoins);
            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                final String expectedPlan = isBatchEngine()
                        ? switch (expectedPlanFragment) {
                    case "Hash Left Outer Join Light\n", "Hash Left Outer Join\n", "Null key gate" -> "Hash Left Join";
                    case "Hash Right Outer Join Light\n", "Hash Right Outer Join\n" -> "Hash Right Join";
                    case "Hash Full Outer Join Light\n", "Hash Full Outer Join\n" -> "Hash Full Join";
                    default -> expectedPlanFragment;
                }
                        : expectedPlanFragment;
                TestUtils.assertContains(planText(factory), expectedPlan);
                if (isBatchEngine()) {
                    // Batch processes small ~200-row joins in a single vectorized batch on the first hasNext(),
                    // so arm the circuit breaker before execution to verify cancellation during the hash join.
                    breaker.tripAfter(1);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // drain until the breaker trips
                        }
                        Assert.fail("expected circuit breaker to trip during null-key scan");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected cancellation exception, got: " + e.getMessage(), e.isCancellation());
                    }
                } else {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue("first row must match after build phase", cursor.hasNext());
                        breaker.tripAfter(tripAfter);
                        try {
                            cursor.hasNext();
                            Assert.fail("expected circuit breaker to trip during null-key scan");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected cancellation exception, got: " + e.getMessage(), e.isCancellation());
                        }
                    }
                }
            } finally {
                compiler.setFullFatJoins(false);
            }
        }
    }

    private static final class TripAfterCircuitBreaker extends CountingSqlExecutionCircuitBreaker {
        private long remaining = Long.MAX_VALUE;

        private TripAfterCircuitBreaker() {
            super(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
        }

        @Override
        public void statefulThrowExceptionIfTripped() {
            super.statefulThrowExceptionIfTripped();
            tripIfReached();
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            super.statefulThrowExceptionIfTrippedNoThrottle();
            tripIfReached();
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            super.statefulThrowExceptionIfTrippedTimeThrottled();
            tripIfReached();
        }

        void tripAfter(long calls) {
            this.remaining = calls;
        }

        private void tripIfReached() {
            if (remaining != Long.MAX_VALUE && --remaining <= 0) {
                throw CairoException.queryCancelled();
            }
        }
    }

    private void createOrdersAndFills(String venueType) throws Exception {
        execute("CREATE TABLE orders (ts TIMESTAMP, sym SYMBOL, venue " + venueType + ") TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE fills (ts TIMESTAMP, sym SYMBOL, venue SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO orders VALUES
                    ('2024-01-01T00:00:01.000000Z', 'AAPL', 'NYSE'),
                    ('2024-01-01T00:00:02.000000Z', 'MSFT', 'NASDAQ'),
                    ('2024-01-01T00:00:03.000000Z', 'IBM', 'NYSE'),
                    ('2024-01-01T00:00:04.000000Z', 'AAPL', 'ARCA')""");
        // TSLA goes first, so fills and orders assign different symbol keys to the same symbol
        execute("""
                INSERT INTO fills VALUES
                    ('2024-01-01T00:00:00.000000Z', 'TSLA', 'NASDAQ', 40),
                    ('2024-01-01T00:00:00.000000Z', 'AAPL', 'NYSE', 10),
                    ('2024-01-01T00:00:00.000000Z', 'MSFT', 'NASDAQ', 20),
                    ('2024-01-01T00:00:00.000000Z', 'IBM', 'ARCA', 30)""");
    }

    /**
     * Creates l (5 rows) and r (7 rows) with duplicate keys. The Hash Full Outer Join Light cursor
     * swaps sides when the left side has fewer rows, so {@code l FULL JOIN r} takes the swapped path.
     */
    private void createSwappedFullJoinTables(String keyType) throws Exception {
        execute("CREATE TABLE l (k " + keyType + ", v INT)");
        execute("CREATE TABLE r (k " + keyType + ", v INT)");
        execute("""
                INSERT INTO l VALUES
                    (1::KT, 1),
                    (2::KT, 2),
                    (1::KT, 3),
                    (2::KT, 2),
                    (1::KT, 1)""".replace("KT", keyType));
        execute("""
                INSERT INTO r VALUES
                    (null, 3),
                    (null, 2),
                    (3::KT, 1),
                    (null, 3),
                    (2::KT, 3),
                    (2::KT, 3),
                    (1::KT, 5)""".replace("KT", keyType));
    }

    private void createRuntimeLimitTables() throws Exception {
        execute("CREATE TABLE s AS (SELECT x::INT id, (x + 999_997)::INT k FROM long_sequence(1_000))");
        execute("CREATE TABLE l AS (SELECT x::INT id, x::INT k FROM long_sequence(1_000_000))");
    }

    private void createSelectiveInputTables() throws Exception {
        execute("CREATE TABLE a AS (SELECT x id FROM long_sequence(100_000))");
        execute("""
                CREATE TABLE b AS (
                    SELECT x id, timestamp_sequence('2024-01-01', 1_000_000) ts, x::INT v,
                        (CASE WHEN x = 1 THEN 'one' ELSE 'other' END)::SYMBOL s,
                        (CASE WHEN x = 1 THEN 'one' ELSE 'other' END)::SYMBOL u
                    FROM long_sequence(200_000)
                ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
    }

    private void createVarcharAggregateKeyTable() throws Exception {
        execute("CREATE TABLE t (sym SYMBOL, i INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    ('a', 1, 'apple', '2024-01-01T00:00:01.000000Z'),
                    ('a', 2, 'banana-banana-banana', '2024-01-01T00:00:02.000000Z'),
                    ('a', 3, 'cherry', '2024-01-01T00:00:03.000000Z'),
                    ('b', 4, 'banana-banana-banana', '2024-01-01T00:00:04.000000Z'),
                    ('b', 5, 'żółć-żółć', '2024-01-01T00:00:05.000000Z'),
                    ('b', 6, 'apple', '2024-01-01T00:00:06.000000Z'),
                    ('c', 7, 'cherry', '2024-01-01T00:00:07.000000Z'),
                    ('c', 8, 'dates', '2024-01-01T00:00:08.000000Z'),
                    ('c', 9, NULL, '2024-01-01T00:00:09.000000Z')
                """);
    }

    private static void assertMasterReads(SqlCompiler compiler, String sql, String expected, long expectedReads) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            TestUtils.assertContains(planText(factory), "Hash Join");
            for (int run = 0; run < 2; run++) {
                TestTimestampCounterFactory.COUNTER.set(0);
                final StringSink rows = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        rows.put(record.getInt(1)).put('\t').put(record.getInt(0)).put('\n');
                    }
                }
                TestUtils.assertEquals(expected, rows);
                Assert.assertEquals(sql, expectedReads, TestTimestampCounterFactory.COUNTER.get());
            }
        }
    }
}
