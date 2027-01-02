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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.Chars;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.Locale;

import static io.questdb.cairo.ColumnType.*;


public class GroupByFunctionCaseTest extends AbstractCairoTest {
    private final StringSink batchPlanSink = new StringSink();
    private final StringSink planSink = new StringSink();
    private final StringSink sqlSink = new StringSink();

    @Test
    public void testAggregatesOnColumnWithNoKeyWorkRegardlessOfCase() throws Exception {
        assertMemoryLeak(() -> {
            String[] functions = {"KSum", "NSum", "Sum", "Avg", "Min", "Max"};
            String[][] expectedFunctions = {
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // byte
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // short
                    {null, null, null, null, "min(val)", "max(val)"}, // char
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // int
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // long
                    {null, null, null, null, "min(val)", "max(val)"}, // date
                    {null, null, null, null, "min(val)", "max(val)"}, // timestamp
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // float
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // double
            };
            // other types aren't accepted by aggregates at all (including string and symbol!)
            for (int t = BYTE; t <= DOUBLE; t++) {
                String typeName = name(ColumnType.nameOf(t));
                sqlSink.clear();
                sqlSink.put("create table test (key int, val ").put(typeName).put(");");
                execute(sqlSink);

                for (int f = 0; f < functions.length; f++) {
                    String function = functions[f];
                    String expectedFunction = expectedFunctions[t - BYTE][f];
                    if (expectedFunction == null) {
                        continue;
                    }

                    prepareExpectedPlan(t, f, null, function, expectedFunction);

                    sqlSink.clear();
                    sqlSink.put("select ").put(function.toLowerCase()).put("(val) agg from test");
                    assertExecutionPlan(sqlSink, typeName, function, planSink, batchPlanSink);

                    sqlSink.clear();
                    sqlSink.put("select ").put(function.toUpperCase()).put("(val) agg from test");
                    assertExecutionPlan(sqlSink, typeName, function, planSink, batchPlanSink);
                }

                execute("drop table test;");
            }
        });
    }

    @Test
    public void testAggregatesOnColumnWithSingleKeyWorkRegardlessOfCase() throws Exception {
        assertMemoryLeak(() -> {
            String[] functions = {"KSum", "NSum", "Sum", "Avg", "Min", "Max"};
            String[][] expectedFunctions = {
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // byte
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // short
                    {null, null, null, null, "min(val)", "max(val)"}, // char
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // int
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // long
                    {null, null, null, null, "min(val)", "max(val)"}, // date
                    {null, null, null, null, "min(val)", "max(val)"}, // timestamp
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // float
                    {"ksum(val)", "nsum(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}, // double
            };
            // other types aren't accepted by aggregates at all (including string and symbol!)
            for (int t = BYTE; t <= DOUBLE; t++) {
                String typeName = name(ColumnType.nameOf(t));
                sqlSink.clear();
                sqlSink.put("create table test (key int, val ").put(typeName).put(");");
                execute(sqlSink);

                for (int f = 0; f < functions.length; f++) {
                    String function = functions[f];
                    String expectedFunction = expectedFunctions[t - BYTE][f];
                    if (expectedFunction == null) {
                        continue;
                    }

                    prepareExpectedPlan(t, f, "key", function, expectedFunction);

                    sqlSink.clear();
                    sqlSink.put("select key, ").put(function.toLowerCase()).put("(val) agg from test group by key;");
                    assertExecutionPlan(sqlSink, typeName, function, planSink, batchPlanSink);

                    sqlSink.clear();
                    sqlSink.put("select key, ").put(function.toUpperCase()).put("(val) agg from test group by key;");
                    assertExecutionPlan(sqlSink, typeName, function, planSink, batchPlanSink);
                }

                execute("drop table test;");
            }
        });
    }

    @Test
    public void testAggregatesOnColumnWithTwoKeysAreNotVectorized() throws Exception {
        assertMemoryLeak(() -> {
            String[] functions = {"KSum", "NSum", "Sum", "Avg", "Min", "Max"};

            for (int t = BYTE; t <= DOUBLE; t++) {
                String typeName = name(ColumnType.nameOf(t));
                sqlSink.clear();
                sqlSink.put("create table test ( key1 byte, key2 byte, val ").put(typeName).put(");");
                execute(sqlSink);

                for (int f = 0; f < functions.length; f++) {
                    String function = functions[f];

                    // sum,avg don't work for data & timestamp if there's more than 1 key
                    if ((t == CHAR && f < 4) || ((t == DATE || t == TIMESTAMP) && f < 4)) {
                        continue;
                    }

                    sqlSink.clear();
                    sqlSink.put("select key1, key2, ").put(function).put("(val) agg from test group by key1, key2;");

                    try {
                        StringSink planSink = getPlanSink(sqlSink).getSink();
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                            // BATCH executes two-key aggregates via its unified Group By operator rather than legacy Rosti.
                            if (Chars.contains(planSink, "Group By") && Chars.contains(planSink, "keys: [key1, key2]")) {
                                continue;
                            }
                            Assert.fail("expected BATCH Group By plan: " + planSink);
                        }
                        if (Chars.contains(planSink, "vectorized: false") || Chars.contains(planSink, "Async Group By workers: 1")) {
                            continue;
                        }
                        Assert.fail("vectorized execution is not expected");
                    } catch (Exception ae) {
                        throwWithContext(typeName, function, ae);
                    }
                }

                execute("drop table test;");
            }
        });
    }

    @Test
    public void testGetPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE spot_trades (
                              id LONG,
                              instrument_key SYMBOL capacity 256 CACHE,
                              venue SYMBOL capacity 256 CACHE,
                              base_ccy SYMBOL capacity 256 CACHE,
                              quote_ccy SYMBOL capacity 256 CACHE,
                              symbol SYMBOL capacity 256 CACHE index capacity 256,
                              created_timestamp TIMESTAMP,
                              trade_timestamp TIMESTAMP,
                              side SYMBOL capacity 256 CACHE,
                              qty DOUBLE,
                              price DOUBLE,
                              trade_id STRING,
                              notional_usd DOUBLE,
                              notional_base_ccy DOUBLE
                            ) timestamp (trade_timestamp) PARTITION BY DAY;"""
            );

            assertQuery("""
                    SELECT \s
                        trade_timestamp as candle_st,
                        venue,
                        count(*) AS num_ticks,
                        SUM(qty*price) AS quote_volume,
                        SUM(qty*price)/SUM(qty) AS vwap
                      FROM 'spot_trades'
                      WHERE\s
                        instrument_key like 'ETH_USD_S_%'
                        AND trade_timestamp >= '2022-01-01 00:00'
                        AND venue in ('CBS', 'FUS', 'LMX', 'BTS')
                      SAMPLE BY 1h\s
                      ALIGN TO CALENDAR TIME ZONE 'UTC'""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation         | Table       | Workers |
                            --------------------------------------------------
                            |  0 | Projection        |             |       1 |
                            |  1 | └─Stream Group By |             |       1 |
                            |* 2 |   └─Interval Scan | spot_trades |       1 |
                            --------------------------------------------------
                            
                              0 - columns: [candle_st, venue, num_ticks, quote_volume, quote_volume / SUM AS vwap]
                              1 - keys: [timestamp_floor_utc('1h', trade_timestamp, null, '00:00', null) AS candle_st, venue]
                                  values: [count() AS num_ticks, sum(qty * price) AS quote_volume, sum(qty) AS SUM]
                              2 - intervals: trade_timestamp in [2022-01-01, +inf)
                                  filter: instrument_key LIKE 'ETH_USD_S_%' AND venue IN ('CBS', 'FUS', 'LMX', 'BTS')
                            
                            Note
                              - output ordered by candle_st
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [candle_st,venue,num_ticks,quote_volume,quote_volume/SUM]
                                Async JIT Stream Group By workers: 1
                                  segmentKey: timestamp_floor_utc('1h',trade_timestamp)
                                  keys: [candle_st,venue]
                                  keyFunctions: [timestamp_floor_utc('1h',trade_timestamp)]
                                  values: [count(*),sum(qty*price),sum(qty)]
                                  filter: (instrument_key ~ ETH.USD.S..*? [state-shared] and venue in [CBS,FUS,LMX,BTS])
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: spot_trades
                                          intervals: [("2022-01-01T00:00:00.000000Z","MAX")]
                            """);
        });
    }

    private static String name(String type) {
        return Character.toUpperCase(type.charAt(0)) + type.substring(1).toLowerCase(Locale.ROOT);
    }

    private void assertExecutionPlan(StringSink sink, String typeName, String function, CharSequence expectedPlan, CharSequence expectedBatchPlan) throws Exception {
        try {
            assertQuery(sink)
                    .noLeakCheck()
                    .withBatchPlan(expectedBatchPlan)
                    .assertsPlan(expectedPlan);
        } catch (AssertionError ae) {
            throwWithContext(typeName, function, ae);
        }
    }

    private void prepareExpectedPlan(int t, int f, String keys, String function, String expectedFunction) {
        // Single-key vectorized path uses the rosti-backed GroupByRecordCursorFactory.
        boolean keyedVectorized = keys != null && (
                (t >= INT && t <= TIMESTAMP && f > 1)
                        || t == DOUBLE
                        || (t == SHORT && !function.contains("KSum") && !function.contains("NSum"))
        );

        // Non-keyed queries always go through AsyncGroupByNotKeyedRecordCursorFactory, which
        // reports vectorized=true when batch computation is eligible for every aggregate function.
        // Batch is eligible when the function supports batch computation AND the batch arg type
        // matches the physical column type.
        boolean asyncNonKeyedVectorized = keys == null && (
                (t >= INT && t <= TIMESTAMP && f > 1)
                        || t == DOUBLE
                        || (t == SHORT && !function.contains("KSum") && !function.contains("NSum"))
                        || (t == CHAR && f >= 4)
                        || (t == FLOAT && (f == 2 || f >= 4))
        );

        planSink.clear();
        if (keyedVectorized) {
            planSink.put("GroupBy vectorized: true workers: 1\n");
        } else {
            planSink.put("Async Group By workers: 1\n");
            if (keys == null) {
                planSink.put("  vectorized: ").put(asyncNonKeyedVectorized).put('\n');
            }
        }
        if (keys != null) {
            planSink.put("  keys: [").put(keys).put("]\n");
        }
        planSink.put("  values: [").put(expectedFunction).put("]\n");
        if (!keyedVectorized) {
            planSink.put("  filter: null\n");
        }
        planSink.put(
                """
                            PageFrame
                                Row forward scan
                                Frame forward scan on: test
                        """
        );

        batchPlanSink.clear();
        batchPlanSink.put("""
                ---------------------------------------
                | Id | Operation    | Table | Workers |
                ---------------------------------------
                |  0 | Group By     |       |       1 |
                |  1 | └─Table Scan | test  |       1 |
                ---------------------------------------
                
                """);
        if (keys != null) {
            batchPlanSink.put("  0 - keys: [").put(keys).put("]\n");
            batchPlanSink.put("      values: [").put(expectedFunction).put(" AS agg]\n");
        } else {
            batchPlanSink.put("  0 - values: [").put(expectedFunction).put(" AS agg]\n");
        }
    }

    private void throwWithContext(String typeName, String function, Throwable ae) {
        AssertionError newAe = new AssertionError(ae.getMessage().replaceAll(">$", "") + "\n\nfor [columnType=" + typeName + ",function=" + function + "]>");
        newAe.setStackTrace(ae.getStackTrace());
        throw newAe;
    }
}
