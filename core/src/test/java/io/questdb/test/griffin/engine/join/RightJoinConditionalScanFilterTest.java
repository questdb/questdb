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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.engine.table.ConditionalFilterRecordCursorFactory;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.Supplier;

/**
 * Conjuncts over an input of a RIGHT or FULL join whose value on the NULL row turns on a bind variable or a runtime
 * constant, as {@code column = $1} and {@code ts = now()} do: one compiled query returns the rows of the same query with
 * a LIMIT between the joins and the filter, which keeps the filter above the joins, whatever values it binds.
 */
public class RightJoinConditionalScanFilterTest extends AbstractCairoTest {
    private static final String[] EXECUTION_STOP_MESSAGES = {"cancelled by user", "guard read failed", "guard denied"};
    private static final String EXPECTED_ASYNC_FILTER = JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter";

    @Test
    public void testBindReuseSwitchingAcrossShapesAndEmptyTables() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            final String[][] queries = {
                    // Shape X: CROSS JOIN prefix, RIGHT JOIN keyed on t1
                    {
                            "SELECT t0.c, t0.k, t1.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.c = $1 ORDER BY t0.k, t1.k, t2.k",
                            "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM (SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k LIMIT 1_000_000_000) t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1, t0.k2"
                    },
                    // Shape Y: CROSS JOIN prefix, RIGHT JOIN keyed on t0
                    {
                            "SELECT t0.c, t0.k, t1.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = $1 ORDER BY t0.k, t1.k, t2.k",
                            "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM (SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000) t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1, t0.k2"
                    },
                    // Shape XY: CROSS JOIN prefix, RIGHT JOIN keyed on both t0 and t1
                    {
                            "SELECT t0.c, t0.k, t1.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k AND t2.k = t1.k WHERE t0.c = $1 ORDER BY t0.k, t1.k, t2.k",
                            "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM (SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k AND t2.k = t1.k LIMIT 1_000_000_000) t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1, t0.k2"
                    },
                    // Direct RIGHT JOIN and FULL JOIN
                    {
                            "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = $1 ORDER BY t0.k, t2.k",
                            "SELECT t0.c, t0.k, t0.k1 FROM (SELECT t0.c, t0.k, t2.k AS k1 FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000) t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1"
                    },
                    {
                            "SELECT t0.c, t0.k, t2.k FROM t0 FULL JOIN t2 ON t2.k = t0.k WHERE t0.c = $1 ORDER BY t0.k, t2.k",
                            "SELECT t0.c, t0.k, t0.k1 FROM (SELECT t0.c, t0.k, t2.k AS k1 FROM t0 FULL JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000) t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1"
                    },
                    // Negated equality: NULL != NULL is false (filters scan), NULL != 1 is true (unfiltered scan)
                    {
                            "SELECT t0.c, t0.k, t1.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c != $1 ORDER BY t0.k, t1.k, t2.k",
                            "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM (SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000) t0 WHERE t0.c != $1 ORDER BY t0.k, t0.k1, t0.k2"
                    },
                    // coalesce with runtime bind variable
                    {
                            "SELECT t0.c, t0.k, t1.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE coalesce(t0.c, $1) = 1 ORDER BY t0.k, t1.k, t2.k",
                            "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM (SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000) t0 WHERE coalesce(t0.c, $1) = 1 ORDER BY t0.k, t0.k1, t0.k2"
                    }
            };

            final BindVariableTestSetter[] binds = {
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2),
                    s -> s.setInt(0, 999),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 1)
            };

            for (String[] pair : queries) {
                assertConditionalPlanAndMatchesReference(pair[0], pair[1], binds);
            }

            // Empty t1 in Shape X: every t2 row is NULL-extended; must still match reference for NULL & non-null $1
            execute("TRUNCATE TABLE t1");
            for (String[] pair : new String[][]{queries[0], queries[1], queries[5]}) {
                assertConditionalPlanAndMatchesReference(pair[0], pair[1], binds);
            }

            // Empty t0: every t2 row is NULL-extended
            execute("INSERT INTO t1 VALUES (0), (1), (5)");
            execute("TRUNCATE TABLE t0");
            for (String[] pair : new String[][]{queries[0], queries[1], queries[3], queries[4]}) {
                assertConditionalPlanAndMatchesReference(pair[0], pair[1], binds);
            }
        });
    }

    @Test
    public void testBindVariableOverNullExtendedRowFoldsToNull() throws Exception {
        // Over the row the join NULL-extends, a.c0 + $1 is NULL whatever $1 holds, and the NULL text compares as
        // equal to the NULL of a.vk, so the conjunct keeps that row. Row a1 holds 1.5 and '9', a2 1.5 and '5', a3 7.0
        // and 'z', and b holds 1, 2 and 4: with $1 = 1 the texts 2.5 and 8.0 keep a1, a2 and a3, with $1 = 5 the texts
        // 6.5 and 12.0 keep a1 and a3.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (k INT, vk VARCHAR, c0 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tb (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ta VALUES (1, '9', 1.5, '2024-01-01'), (2, '5', 1.5, '2024-01-01'), (3, 'z', 7.0, '2024-01-02')");
            execute("INSERT INTO tb VALUES (1, '2024-01-01'), (2, '2024-01-01'), (4, '2024-01-02')");
            final String filter = " ON a.k = b.k WHERE (a.c0 + $1)::STRING <= a.vk ORDER BY b.k, a.k";
            final String[][] cases = {
                    {"SELECT a.k, b.k FROM ta a RIGHT JOIN tb b" + filter, "k\tk1\n1\t1\n2\t2\nnull\t4\n", "k\tk1\n1\t1\nnull\t4\n"},
                    {"SELECT a.k, b.k FROM tb b LEFT JOIN ta a" + filter, "k\tk1\n1\t1\n2\t2\nnull\t4\n", "k\tk1\n1\t1\nnull\t4\n"},
                    {"SELECT a.k, b.k FROM ta a FULL JOIN tb b" + filter, "k\tk1\n3\tnull\n1\t1\n2\t2\nnull\t4\n", "k\tk1\n3\tnull\n1\t1\nnull\t4\n"}
            };
            for (String[] c : cases) {
                bindVariableService.clear();
                bindVariableService.setDouble(0, 1);
                try (RecordCursorFactory factory = select(c[0])) {
                    assertFactory(factory).withContext(sqlExecutionContext).returns(c[1]);
                    bindVariableService.setDouble(0, 5);
                    assertFactory(factory).withContext(sqlExecutionContext).returns(c[2]);
                    bindVariableService.setDouble(0, 1);
                    assertFactory(factory).withContext(sqlExecutionContext).returns(c[1]);
                }
            }
        });
    }

    @Test
    public void testCombinedConjunctsAndRuntimeNow() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            final String twoBinds = "SELECT t0.c, t0.k, t1.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.c = $1 AND t0.k = $2 ORDER BY t0.k, t1.k, t2.k";
            final String twoBindsRef = "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM ("
                    + "SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.c = $1 AND t0.k = $2 ORDER BY t0.k, t0.k1, t0.k2";
            assertConditionalPlanAndMatchesReference(twoBinds, twoBindsRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 2);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, Numbers.INT_NULL);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, Numbers.INT_NULL);
                    },
                    s -> {
                        s.setInt(0, 2);
                        s.setInt(1, 1);
                    }
            );

            final String mixedConstAndBind = "SELECT t0.c, t0.k, t1.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.c = $1 AND t0.k != 999 ORDER BY t0.k, t1.k, t2.k";
            final String mixedConstAndBindRef = "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM ("
                    + "SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.c = $1 AND t0.k != 999 ORDER BY t0.k, t0.k1, t0.k2";
            assertConditionalPlanAndMatchesReference(mixedConstAndBind, mixedConstAndBindRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // Runtime constant now() without bind variables: ts = now() rejects NULL, as the clock never returns NULL,
            // so the RIGHT join runs as an INNER join with no conditional filter, and the scan of t0 reads the interval
            setCurrentMicros(1_704_416_400_000_000L); // 2024-01-05T01:00:00.000000Z
            final String nowSql = "SELECT t0.c, t0.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.ts = now() ORDER BY t0.k, t2.k";
            final String nowRefSql = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.ts FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.ts = now() ORDER BY t0.k, t0.k1";
            assertQuery(nowSql)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation               | Table | Workers |
                            --------------------------------------------------
                            |  0 | Sort                    |       |       1 |
                            |  1 | └─Projection            |       |       1 |
                            |  2 |   └─Cross Join          |       |       1 |
                            |* 3 |     ├─Hash Join         |       |       1 |
                            |  4 |     │ ├─Table Scan      | t2    |       1 |
                            |  5 |     │ └─Hash Build      |       |       1 |
                            |* 6 |     │   └─Interval Scan | t0    |       1 |
                            |  7 |     └─Build             |       |       1 |
                            |  8 |       └─Table Scan      | t1    |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [k, k1]
                              1 - columns: [t0.c, t0.k, t2.k AS k1]
                              3 - condition: t0.k = t2.k
                              6 - intervals: t0.ts = now()
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [k, k1]
                                SelectedRecord
                                    Cross Join
                                        Hash Join Light
                                          condition: t2.k=t0.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Interval forward scan on: t0
                                                      intervals: [("2024-01-05T01:00:00.000000Z","2024-01-05T01:00:00.000000Z")]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t1
                            """);
            assertReferencePlanHasNoConditionalFilter(nowRefSql);
            try (RecordCursorFactory factory = select(nowSql)) {
                assertFactoryMatchesReference(factory, nowRefSql);
                // Advance clock to another matching timestamp on the same compiled factory
                setCurrentMicros(1_704_420_000_000_000L); // 2024-01-05T02:00:00.000000Z
                assertFactoryMatchesReference(factory, nowRefSql);
                // Advance clock to non-matching timestamp
                setCurrentMicros(1_704_500_000_000_000L);
                assertFactoryMatchesReference(factory, nowRefSql);
            }
        });
    }

    @Test
    public void testConjunctsFoldingToConstants() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "abc");

            final String overFactoryProbeTrue = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE (t0.c = $1 OR true) ORDER BY t0.k, t2.k";
            final String overFactoryProbeTrueRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1 FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE (t0.c = $1 OR true) ORDER BY t0.k, t0.k1";
            assertQuery(overFactoryProbeTrue)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(overFactoryProbeTrue, overFactoryProbeTrueRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            final String overFactoryProbeFalse = "SELECT t0.c, t0.k, t2.k FROM (SELECT * FROM t0) t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE ((t0.c = $1 AND false) OR false) ORDER BY t0.k, t2.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(overFactoryProbeFalse)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertQuery(overFactoryProbeFalse)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("1", "c\tk\tk1\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", "c\tk\tk1\n", s -> s.setInt(0, Numbers.INT_NULL))
                    ));

            final String overFactoryFilterTrueProbeNonConst = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE (t0.c = $1 OR true) AND md5(t0.s) = $2 ORDER BY t0.k, t2.k";
            final String overFactoryFilterTrueProbeNonConstRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.s FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE (t0.c = $1 OR true) AND md5(t0.s) = $2 ORDER BY t0.k, t0.k1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "abc");
            assertQuery(overFactoryFilterTrueProbeNonConst)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(overFactoryFilterTrueProbeNonConst, overFactoryFilterTrueProbeNonConstRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, "abc");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setInt(0, 2);
                        s.setStr(1, null);
                    }
            );

            final String tableQueryProbeFalse = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.ts >= $1 AND ((t0.c = $2 AND false) OR false) ORDER BY t0.k, t2.k";
            final String tableQueryProbeFalseRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.ts FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.ts >= $1 AND ((t0.c = $2 AND false) OR false) ORDER BY t0.k, t0.k1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            bindVariableService.setInt(1, 1);
            assertQuery(tableQueryProbeFalse)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(tableQueryProbeFalse, tableQueryProbeFalseRef,
                    s -> {
                        s.setStr(0, "2024-01-05");
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );

            final String tableQueryProbeTrue = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.ts NOT IN '2024-01-06#workday' AND (t0.c = $1 OR true) ORDER BY t0.k, t2.k";
            final String tableQueryProbeTrueRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.ts FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.ts NOT IN '2024-01-06#workday' AND (t0.c = $1 OR true) ORDER BY t0.k, t0.k1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(tableQueryProbeTrue)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(tableQueryProbeTrue, tableQueryProbeTrueRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );
        });
    }

    @Test
    public void testConstantFoldedConditionalScanFilterCleanup() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "abc");

            // 1) generateConditionalFilterOverFactory(): probeFilter folds to constant TRUE (passesNull=true),
            //    frees probeFilter/nullRecord/filter, and returns the unwrapped base scan.
            final String overFactoryProbeTrue = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE (t0.c = $1 OR true) ORDER BY t0.k, t2.k";
            final String overFactoryProbeTrueRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1 FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE (t0.c = $1 OR true) ORDER BY t0.k, t0.k1";
            assertQuery(overFactoryProbeTrue)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(overFactoryProbeTrue, overFactoryProbeTrueRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // 2) generateConditionalFilterOverFactory(): ((t0.c = $1 AND false) OR false) stays a single
            //    OR conjunct in SqlOptimiser (cannot be split) and constant-folds to FALSE in FunctionParser:
            //    probeFilter.isConstant() with passesNull=false, filter.isConstant() with getBool(null)=false,
            //    falling through to unconditional FilteredRecordCursorFactory.
            final String overFactoryProbeFalse = "SELECT t0.c, t0.k, t2.k FROM (SELECT * FROM t0) t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE ((t0.c = $1 AND false) OR false) ORDER BY t0.k, t2.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(overFactoryProbeFalse)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertQuery(overFactoryProbeFalse)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("1", "c\tk\tk1\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", "c\tk\tk1\n", s -> s.setInt(0, Numbers.INT_NULL))
                    ));

            // 3) generateConditionalFilterOverFactory(): pruned filter folds to constant TRUE while unpruned
            //    probeFilter stays non-constant (expensive md5(s) = $2 pruned from scan filter only),
            //    hitting the filter.isConstant() && filter.getBool(null) cleanup and returning base.
            final String overFactoryFilterTrueProbeNonConst = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE (t0.c = $1 OR true) AND md5(t0.s) = $2 ORDER BY t0.k, t2.k";
            final String overFactoryFilterTrueProbeNonConstRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.s FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE (t0.c = $1 OR true) AND md5(t0.s) = $2 ORDER BY t0.k, t0.k1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "abc");
            assertQuery(overFactoryFilterTrueProbeNonConst)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(overFactoryFilterTrueProbeNonConst, overFactoryFilterTrueProbeNonConstRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, "abc");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setInt(0, 2);
                        s.setStr(1, null);
                    }
            );

            // 4) generateConditionalTableQuery(): timestamp interval access path extracted from t0.ts >= $1
            //    while ((t0.c = $2 AND false) OR false) folds probeFilter to constant FALSE (passesNull=false),
            //    freeing unfiltered and returning filtered.
            final String tableQueryProbeFalse = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.ts >= $1 AND ((t0.c = $2 AND false) OR false) ORDER BY t0.k, t2.k";
            final String tableQueryProbeFalseRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.ts FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.ts >= $1 AND ((t0.c = $2 AND false) OR false) ORDER BY t0.k, t0.k1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            bindVariableService.setInt(1, 1);
            assertQuery(tableQueryProbeFalse)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(tableQueryProbeFalse, tableQueryProbeFalseRef,
                    s -> {
                        s.setStr(0, "2024-01-05");
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );

            // 5) generateConditionalTableQuery(): empty workday NOT IN interval triggers an interval access path
            //    while probeFilter folds NOT(FALSE) AND TRUE -> constant TRUE (passesNull=true),
            //    freeing filtered and returning the unfiltered table scan.
            final String tableQueryProbeTrue = "SELECT t0.c, t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.ts NOT IN '2024-01-06#workday' AND (t0.c = $1 OR true) ORDER BY t0.k, t2.k";
            final String tableQueryProbeTrueRef = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.ts FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.ts NOT IN '2024-01-06#workday' AND (t0.c = $1 OR true) ORDER BY t0.k, t0.k1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(tableQueryProbeTrue)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(tableQueryProbeTrue, tableQueryProbeTrueRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );
        });
    }

    @Test
    public void testConstantOverNullExtendedRowFoldsToNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (k INT, vk VARCHAR, c0 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tb (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ta VALUES (1, '9', 1.5, '2024-01-01'), (2, '5', 1.5, '2024-01-01'), (3, 'z', 7.0, '2024-01-02')");
            execute("INSERT INTO tb VALUES (1, '2024-01-01'), (2, '2024-01-01'), (4, '2024-01-02')");
            assertQuery("SELECT a.k, b.k, (a.c0 + 5.0)::STRING <= a.vk p FROM ta a RIGHT JOIN tb b ON a.k = b.k ORDER BY b.k, a.k")
                    .noLeakCheck()
                    .returns("k\tk1\tp\n1\t1\ttrue\n2\t2\tfalse\nnull\t4\ttrue\n");
            assertQuery("SELECT a.k, b.k FROM ta a RIGHT JOIN tb b ON a.k = b.k WHERE (a.c0 + 1.0)::STRING <= a.vk ORDER BY b.k, a.k")
                    .noLeakCheck()
                    .returns("k\tk1\n1\t1\n2\t2\nnull\t4\n");
            assertQuery("SELECT a.k, b.k FROM ta a RIGHT JOIN tb b ON a.k = b.k WHERE (a.c0 + 5.0)::STRING <= a.vk ORDER BY b.k, a.k")
                    .noLeakCheck()
                    .returns("k\tk1\n1\t1\nnull\t4\n");
        });
    }

    @Test
    public void testExpensiveConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, c INT, v INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 1, 100, 'alpha1', '2024-01-05T01:00:00.000000Z'),
                    (2, 2, 200, 'beta2',  '2024-01-05T02:00:00.000000Z'),
                    (3, NULL, 300, NULL,  '2024-01-05T03:00:00.000000Z'),
                    (4, 1, 400, 'alpha4', '2024-01-06T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE b (k INT, v INT)");
            execute("INSERT INTO b VALUES (1, 50), (2, 150), (9, 250)");

            final String nonEquiJoin = "RIGHT JOIN b ON a.v > b.v";
            final String equiRightJoin = "RIGHT JOIN b ON a.id = b.k";
            final String equiFullJoin = "FULL JOIN b ON a.id = b.k";

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String rescannedPerRow = "SELECT a.id, b.k FROM a " + nonEquiJoin + " WHERE a.c = $1 ORDER BY a.id, b.k";
            final String rescannedPerRowRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.c FROM a " + nonEquiJoin + " LIMIT 1_000_000_000) a WHERE a.c = $1 ORDER BY a.id, a.k";
            // Batch flips non-equi RIGHT JOIN into Nested Loop Left Join and formats guards with 1-based $1.
            final String rescannedPlan = planFrom(rescannedPerRow, isBatchEngine() ? "Nested Loop Left Join" : "Nested Loop Right Join");
            if (isBatchEngine()) {
                Assert.assertTrue(rescannedPlan, rescannedPlan.contains("Conditional Filter"));
                Assert.assertTrue(rescannedPlan, rescannedPlan.contains("guard: null = $1"));
            } else {
                Assert.assertTrue(rescannedPlan, rescannedPlan.contains("Conditional Filter guard: null=$0::int"));
            }
            assertMatchesReferenceForBinds(rescannedPerRow, rescannedPerRowRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-06");
            final String rescannedInterval = "SELECT a.id, b.k FROM a " + nonEquiJoin + " WHERE a.ts >= $1 ORDER BY a.id, b.k";
            final String rescannedIntervalRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.ts FROM a " + nonEquiJoin + " LIMIT 1_000_000_000) a WHERE a.ts >= $1 ORDER BY a.id, a.k";
            // Batch flips non-equi RIGHT JOIN into Nested Loop Left Join and labels interval scans "Interval Scan".
            final String rescannedIntervalPlan = planFrom(rescannedInterval, isBatchEngine() ? "Nested Loop Left Join" : "Nested Loop Right Join");
            Assert.assertTrue(rescannedIntervalPlan, rescannedIntervalPlan.contains("Conditional Filter"));
            Assert.assertTrue(rescannedIntervalPlan, rescannedIntervalPlan.contains(isBatchEngine() ? "Interval Scan table: a" : "Interval forward scan on: a"));
            assertMatchesReferenceForBinds(rescannedInterval, rescannedIntervalRef,
                    s -> s.setStr(0, "2024-01-06"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "2024-01-05")
            );

            bindVariableService.clear();
            bindVariableService.setStr(0, "abc");
            final String expensiveDirect = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE md5(a.s) = $1 ORDER BY a.id, b.k";
            final String expensiveDirectRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE md5(a.s) = $1 ORDER BY a.id, a.k";
            // Batch names equi-right hash joins "Hash Right Join".
            final String expensivePlan = planFrom(expensiveDirect, isBatchEngine() ? "Hash Right Join" : "Hash Right Outer Join Light");
            Assert.assertFalse(expensivePlan, expensivePlan.contains("Conditional Filter"));
            Assert.assertFalse(expensivePlan, expensivePlan.contains("md5("));
            assertMatchesReferenceForBinds(expensiveDirect, expensiveDirectRef,
                    s -> s.setStr(0, "abc"),
                    s -> s.setStr(0, null)
            );

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "abc");
            final String mixedDirect = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE a.c = $1 AND md5(a.s) = $2 ORDER BY a.id, b.k";
            final String mixedDirectRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.c, a.s FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE a.c = $1 AND md5(a.s) = $2 ORDER BY a.id, a.k";
            // Batch uses spaced SQL expressions and 1-based bind variables in plan text.
            final String mixedPlan = planFrom(mixedDirect, isBatchEngine() ? "Hash Right Join" : "Hash Right Outer Join Light");
            Assert.assertTrue(mixedPlan, mixedPlan.contains("Conditional Filter"));
            Assert.assertTrue(mixedPlan, mixedPlan.contains(isBatchEngine() ? "filter: c = $1" : "filter: c=$0::int"));
            Assert.assertTrue(mixedPlan, mixedPlan.contains(isBatchEngine() ? "guard: null = $1" : "guard: null=$0::int"));
            assertMatchesReferenceForBinds(mixedDirect, mixedDirectRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, "abc");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, "not-null");
                    }
            );

            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha1_x");
            final String concatAlone = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE concat(a.s, '_x') = $1 ORDER BY a.id, b.k";
            final String concatAloneRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE concat(a.s, '_x') = $1 ORDER BY a.id, a.k";
            final String concatAlonePlan = planFrom(concatAlone, isBatchEngine() ? "Hash Right Join" : "Hash Right Outer Join Light");
            Assert.assertFalse(concatAlonePlan, concatAlonePlan.contains("Conditional Filter"));
            Assert.assertFalse(concatAlonePlan, concatAlonePlan.contains("concat("));
            assertMatchesReferenceForBinds(concatAlone, concatAloneRef,
                    s -> s.setStr(0, "alpha1_x"),
                    s -> s.setStr(0, null)
            );

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            for (String[] triple : new String[][]{
                    {"Hash Right Outer Join Light", equiRightJoin, "a.c >= $1 AND concat(a.s, '_x', a.s) != ''"},
                    {"Hash Full Outer Join Light", equiFullJoin, "a.c >= $1 AND concat(a.s, '_x', a.s) != ''"},
                    {"Hash Right Outer Join Light", equiRightJoin, "a.c >= $1 AND trim(a.s) != ''"},
                    {"Hash Right Outer Join Light", equiRightJoin, "a.c >= $1 AND substring(a.s, 1, 3) != ''"},
            }) {
                final String sql = "SELECT a.id, b.k FROM a " + triple[1] + " WHERE " + triple[2] + " ORDER BY a.id, b.k";
                final String refSql = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.c, a.s FROM a " + triple[1] + " LIMIT 1_000_000_000) a WHERE " + triple[2] + " ORDER BY a.id, a.k";
                // Batch names hash outer joins "Hash Right Join" / "Hash Full Join" and pushes cheap filter into Table Scan.
                final String marker = isBatchEngine()
                        ? triple[0].replace(" Outer", "").replace(" Light", "")
                        : triple[0];
                final String below = planFrom(sql, marker);
                Assert.assertTrue(sql + '\n' + below, below.contains("Conditional Filter"));
                if (isBatchEngine()) {
                    Assert.assertTrue(sql + '\n' + below, below.contains("filter: c >= $1"));
                    Assert.assertFalse(sql + '\n' + below, below.contains("concat(") || below.contains("trim(") || below.contains("substring("));
                } else {
                    Assert.assertTrue(sql + '\n' + below, below.contains(EXPECTED_ASYNC_FILTER) && below.contains("filter: c>=$0::int"));
                    Assert.assertFalse(sql + '\n' + below, below.contains("filter: (c>=$0::int and "));
                }
                assertMatchesReferenceForBinds(sql, refSql,
                        s -> s.setInt(0, 1),
                        s -> s.setInt(0, Numbers.INT_NULL),
                        s -> s.setInt(0, 0),
                        s -> s.setInt(0, 2)
                );
            }

            setCurrentMicros(1_704_416_400_000_000L);
            final String nowConcat = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE a.ts <= now() AND concat(a.s, '_x', a.s) != '' ORDER BY a.id, b.k";
            final String nowConcatRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s, a.ts FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE a.ts <= now() AND concat(a.s, '_x', a.s) != '' ORDER BY a.id, a.k";
            // a.ts <= now() rejects NULL, as the clock never returns NULL, so the RIGHT join runs as an INNER join with
            // no conditional filter: the scan of a reads the interval up to now() and runs concat() on its rows
            assertQuery(nowConcat)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Sort                |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |* 2 |   └─Hash Join       |       |       1 |
                            |* 3 |     ├─Interval Scan | a     |       1 |
                            |  4 |     └─Hash Build    |       |       1 |
                            |  5 |       └─Table Scan  | b     |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [id, k]
                              1 - columns: [a.id, b.k]
                              2 - condition: a.id = b.k
                              3 - intervals: a.ts <= now()
                                  filter: concat(a.s, '_x', a.s) != ''
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [id, k]
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.k=a.id
                                        Async Filter workers: 1
                                          filter: concat([s,'_x',s])!=''
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: a
                                                  intervals: [("MIN","2024-01-05T01:00:00.000000Z")]
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """);
            assertReferencePlanHasNoConditionalFilter(nowConcatRef);
            try (RecordCursorFactory factory = select(nowConcat)) {
                assertFactoryMatchesReference(factory, nowConcatRef);
                setCurrentMicros(1_704_506_400_000_000L);
                assertFactoryMatchesReference(factory, nowConcatRef);
            }
        });
    }

    @Test
    public void testExecutionModesAndLimits() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            final String sql = "SELECT t0.k, t0.c, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = $1 ORDER BY t0.k, t2.k";
            final String refSql = "SELECT t0.k, t0.c, t0.k1 FROM ("
                    + "SELECT t0.k, t0.c, t2.k AS k1 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1";
            final int origJit = sqlExecutionContext.getJitMode();
            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    for (boolean parallel : new boolean[]{true, false}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        sqlExecutionContext.setParallelFilterEnabled(parallel);
                        bindVariableService.clear();
                        bindVariableService.setInt(0, 1);
                        final String below = planFrom(sql, "Cross Join");
                        Assert.assertTrue("jit=" + jitMode + ", parallel=" + parallel + '\n' + below,
                                below.contains("Conditional Filter"));
                        // Batch executes scan filters natively rather than emitting legacy Async JIT Filter / Async Filter nodes.
                        if (!isBatchEngine()) {
                            if (parallel) {
                                Assert.assertTrue(below, below.contains(jitMode == SqlJitMode.JIT_MODE_ENABLED ? EXPECTED_ASYNC_FILTER : "Async Filter"));
                            } else {
                                Assert.assertFalse(below, below.contains("Async"));
                            }
                        }
                        assertMatchesReferenceForBinds(sql, refSql,
                                s -> s.setInt(0, 1),
                                s -> s.setInt(0, Numbers.INT_NULL),
                                s -> s.setInt(0, 2)
                        );
                    }
                }

                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                sqlExecutionContext.setParallelFilterEnabled(true);
                for (String limit : new String[]{"LIMIT 1", "LIMIT 2", "LIMIT -1", "LIMIT -2"}) {
                    final String limitSql = "SELECT t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = $1 " + limit;
                    final String limitRefSql = "SELECT t0.k, t0.k1 FROM ("
                            + "SELECT t0.k, t2.k AS k1, t0.c FROM t0 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                            + ") t0 WHERE t0.c = $1 " + limit;
                    assertMatchesReferenceForBinds(limitSql, limitRefSql,
                            s -> s.setInt(0, 1),
                            s -> s.setInt(0, Numbers.INT_NULL),
                            s -> s.setInt(0, 2)
                    );
                }
            } finally {
                sqlExecutionContext.setJitMode(origJit);
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
            }
        });
    }

    @Test
    public void testGuardFailuresPickTheOpenReadOrStopTheExecution() throws Exception {
        assertMemoryLeak(() -> {
            final TestBoolean guard = new TestBoolean(false);
            try (ConditionalFilterRecordCursorFactory factory = new ConditionalFilterRecordCursorFactory(
                    select("SELECT x FROM long_sequence(1)"),
                    select("SELECT x FROM long_sequence(2)"),
                    guard
            )) {
                guard.value = false;
                assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns("x\n1\n");
                guard.value = true;
                assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns("x\n1\n2\n");
                guard.value = false;
                final ObjList<Supplier<RuntimeException>> valueFailures = valueFailures();
                for (int i = 0, n = valueFailures.size(); i < n; i++) {
                    guard.failure = valueFailures.getQuick(i);
                    assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns("x\n1\n2\n");
                }
                final ObjList<Supplier<RuntimeException>> stops = executionStops();
                for (int i = 0, n = stops.size(); i < n; i++) {
                    guard.failure = stops.getQuick(i);
                    final int cursorClosedCount = guard.cursorClosedCount;
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("the guard failure must stop the execution");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), EXECUTION_STOP_MESSAGES[i]);
                    }
                    Assert.assertEquals(cursorClosedCount + 1, guard.cursorClosedCount);
                }
                guard.failure = null;
                guard.value = false;
                assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns("x\n1\n");
            }
            Assert.assertEquals(1, guard.closeCount);
        });
    }

    @Test
    public void testGuardOfConjunctionUnderDisjunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT, w INT)");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO a VALUES (1, 1, 5), (2, 3, 9), (9, 7, 7)");
            execute("INSERT INTO b VALUES (1), (2), (3)");
            // The conjuncts over a are true on its NULL row, which leaves those over the bind variables to the guard.
            final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE (a.v IS NULL AND $1 = 3 AND $2 = 9 AND a.w IS NULL) OR a.v > 2 ORDER BY b.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 3);
            bindVariableService.setInt(1, 9);
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "guard: $1 = 3 AND $2 = 9")
                    .assertsPlanContaining("Conditional Filter guard: ($0::int=3 and $1::int=9)");
            final String matched = "id\tk\n2\t2\n";
            assertQuery(sql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("both true", matched + "null\t3\n", s -> {
                                s.setInt(0, 3);
                                s.setInt(1, 9);
                            }),
                            BindVarTuple.ok("second false", matched, s -> {
                                s.setInt(0, 3);
                                s.setInt(1, 8);
                            }),
                            BindVarTuple.ok("first false", matched, s -> {
                                s.setInt(0, 4);
                                s.setInt(1, 9);
                            }),
                            BindVarTuple.ok("first NULL", matched, s -> {
                                s.setInt(0, Numbers.INT_NULL);
                                s.setInt(1, 9);
                            })
                    ));

            final String singleSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE (a.v IS NULL AND a.w IS NULL AND $1 = 4) OR a.v > 2 ORDER BY b.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 4);
            assertQuery(singleSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "guard: $1 = 4\n")
                    .assertsPlanContaining("Conditional Filter guard: $0::int=4\n");
            assertQuery(singleSql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("true", matched + "null\t3\n", s -> s.setInt(0, 4)),
                            BindVarTuple.ok("false", matched, s -> s.setInt(0, 5))
                    ));
        });
    }

    @Test
    public void testGuardOfNestedOuterJoinsKeepsIntervalScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT)");
            execute("CREATE TABLE u (k INT, w1 INT, w2 INT, uts TIMESTAMP) TIMESTAMP(uts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO t VALUES (1), (2), (3)");
            execute("INSERT INTO u VALUES (1, 1, 5, '2024-01-01'), (3, 1, 1, '2024-01-01'), (2, 7, 5, '2024-01-02')");
            execute("INSERT INTO b VALUES (1), (2), (4)");
            // Both joins guard the filter by the same conjuncts, which the query groups under the OR.
            final String sql = "SELECT b.k bk, a.k ak FROM (SELECT t.k, u.w1, u.w2, u.uts FROM t LEFT JOIN u ON t.k = u.k) a RIGHT JOIN b ON a.k = b.k"
                    + " WHERE (a.w1 = 1 OR (a.w2 = $1 AND a.w1 = $2)) AND a.uts = $3 ORDER BY bk";
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            bindVariableService.setInt(1, 7);
            bindVariableService.setTimestamp(2, 1_704_067_200_000_000L);
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Conditional Filter",
                            "guard: null = $1 AND null = $2 AND null::TIMESTAMP = $3\n",
                            "Interval Scan",
                            "| u"
                    )
                    .assertsPlanContaining(
                            "Conditional Filter guard: (null=$0::int and null=$1::int and null=$2::timestamp)\n",
                            "Interval forward scan on: u\n"
                    );
            assertQuery(sql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("first day", "bk\tak\n1\t1\n", s -> {
                                s.setInt(0, 5);
                                s.setInt(1, 7);
                                s.setTimestamp(2, 1_704_067_200_000_000L);
                            }),
                            BindVarTuple.ok("second day", "bk\tak\n2\t2\n", s -> {
                                s.setInt(0, 5);
                                s.setInt(1, 7);
                                s.setTimestamp(2, 1_704_153_600_000_000L);
                            }),
                            BindVarTuple.ok("the NULL row", "bk\tak\n4\tnull\n", s -> {
                                s.setInt(0, Numbers.INT_NULL);
                                s.setInt(1, Numbers.INT_NULL);
                                s.setTimestamp(2, Numbers.LONG_NULL);
                            }),
                            BindVarTuple.ok("one NULL", "bk\tak\n", s -> {
                                s.setInt(0, 5);
                                s.setInt(1, 7);
                                s.setTimestamp(2, Numbers.LONG_NULL);
                            })
                    ));
        });
    }

    @Test
    public void testGuardReadsEveryThrowingConjunct() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT, w INT)");
            execute("CREATE TABLE b (k INT)");
            // The last row of a matches no row of b, so the filter over the join does not read it.
            execute("INSERT INTO a VALUES (1, 1, 5), (2, 3, 9), (9, 7, 7)");
            execute("INSERT INTO b VALUES (1), (2), (3)");
            final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.v > $1 AND a.w > $2 AND a.id > $3 ORDER BY b.k";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2");
            bindVariableService.setStr(1, "5");
            bindVariableService.setStr(2, "0");
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "guard: eager_and(null > $1, null > $2, null > $3)")
                    .assertsPlanContaining("Conditional Filter guard: ($0::string<null and $1::string<null and $2::string<null)");
            assertQuery(sql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("numbers", "id\tk\n2\t2\n", s -> {
                                s.setStr(0, "2");
                                s.setStr(1, "5");
                                s.setStr(2, "0");
                            }),
                            // The first conjunct is false on the NULL row, so a guard that stops there lets the scan
                            // of a read the last row, on which the bad text fails.
                            BindVarTuple.ok("second reads no joined row", "id\tk\n", s -> {
                                s.setStr(0, "3");
                                s.setStr(1, "bad");
                                s.setStr(2, "0");
                            }),
                            BindVarTuple.ok("third reads no joined row", "id\tk\n", s -> {
                                s.setStr(0, "3");
                                s.setStr(1, "5");
                                s.setStr(2, "bad");
                            }),
                            BindVarTuple.fails("third reads a joined row", "inconvertible value: `bad` [STRING -> INT]", s -> {
                                s.setStr(0, "2");
                                s.setStr(1, "5");
                                s.setStr(2, "bad");
                            }),
                            BindVarTuple.ok("numbers again", "id\tk\n2\t2\n", s -> {
                                s.setStr(0, "2");
                                s.setStr(1, "5");
                                s.setStr(2, "0");
                            })
                    ));
        });
    }

    @Test
    public void testGuardedFilterFailuresPassTheRowOrStopTheExecution() throws Exception {
        assertMemoryLeak(() -> {
            final TestBoolean guard = new TestBoolean(false);
            final TestBoolean filter = new TestBoolean(false);
            try (Function function = newGuardedFilter(guard, filter)) {
                guard.value = false;
                function.init(null, sqlExecutionContext);
                Assert.assertFalse(function.getBool(null));
                filter.value = true;
                Assert.assertTrue(function.getBool(null));
                filter.value = false;
                guard.value = true;
                function.init(null, sqlExecutionContext);
                Assert.assertTrue(function.getBool(null));
                guard.value = false;
                final ObjList<Supplier<RuntimeException>> valueFailures = valueFailures();
                for (int i = 0, n = valueFailures.size(); i < n; i++) {
                    guard.failure = valueFailures.getQuick(i);
                    function.init(null, sqlExecutionContext);
                    Assert.assertTrue(function.getBool(null));
                }
                final ObjList<Supplier<RuntimeException>> stops = executionStops();
                for (int i = 0, n = stops.size(); i < n; i++) {
                    guard.failure = stops.getQuick(i);
                    try {
                        function.init(null, sqlExecutionContext);
                        Assert.fail("the guard failure must stop the execution");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), EXECUTION_STOP_MESSAGES[i]);
                    }
                }
            }
            Assert.assertEquals(1, guard.closeCount);
            Assert.assertEquals(1, filter.closeCount);

            for (boolean isGuardTrue : new boolean[]{false, true}) {
                final TestBoolean constantGuard = new TestBoolean(true);
                final TestBoolean constantFilter = new TestBoolean(true);
                constantGuard.value = isGuardTrue;
                try (Function function = newGuardedFilter(constantGuard, constantFilter)) {
                    Assert.assertTrue(function.isConstant());
                    Assert.assertEquals(isGuardTrue, function.getBool(null));
                }
                Assert.assertEquals(1, constantGuard.closeCount);
                Assert.assertEquals(1, constantFilter.closeCount);
            }

            final TestBoolean stoppingGuard = new TestBoolean(true);
            final TestBoolean constantFilter = new TestBoolean(true);
            stoppingGuard.failure = CairoException::queryCancelled;
            final ObjList<Function> args = new ObjList<>();
            args.add(stoppingGuard);
            args.add(constantFilter);
            final IntList positions = new IntList();
            positions.add(0);
            positions.add(0);
            try {
                GuardedFilterFunctionFactory.DESCRIPTOR.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
                Assert.fail("the guard failure must stop the compilation");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
            } finally {
                Misc.freeObjList(args);
            }
            Assert.assertEquals(1, stoppingGuard.closeCount);
            Assert.assertEquals(1, constantFilter.closeCount);
        });
    }

    @Test
    public void testConditionalReadReportsWhatBothReadsHave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cr (k INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO cr VALUES (2, 'a', '2024-01-05T01:00:00.000000Z'), (1, 'b', '2024-01-06T01:00:00.000000Z')");
            final String open = "SELECT k, s, ts FROM cr";
            final String bothRows = """
                    k\ts\tts
                    1\tb\t2024-01-06T01:00:00.000000Z
                    2\ta\t2024-01-05T01:00:00.000000Z
                    """;
            assertConditionalRead("SELECT k, s, ts FROM cr WHERE ts >= '2024-01-06'", open, 2, "k\ts\tts\n1\tb\t2024-01-06T01:00:00.000000Z\n");
            assertConditionalRead("SELECT k, s, ts FROM cr WHERE s = 'a'", open, 2, "k\ts\tts\n2\ta\t2024-01-05T01:00:00.000000Z\n");
            assertConditionalRead("SELECT k, s, ts FROM cr ORDER BY ts DESC", open, 2, bothRows);
            // the sort by k designates no timestamp, so neither does the read
            assertConditionalRead("SELECT k, s, ts FROM cr ORDER BY k", open, -1, bothRows);
        });
    }

    // The conditional read serves page frames only when both reads do, and then those of the read the guard picks: the
    // interval scan when the guard is false, the whole table when it is true or fails on a value.
    @Test
    public void testConditionalReadServesPageFramesOfThePickedRead() throws Exception {
        // Tests legacy ConditionalFilterRecordCursorFactory PageFrameCursor delegation.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE cr (k INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO cr VALUES (2, 'a', '2024-01-05T01:00:00.000000Z'), (1, 'b', '2024-01-06T01:00:00.000000Z'),
                    (3, 'c', '2024-01-06T02:00:00.000000Z')""");
            assertConditionalFrames("SELECT k, s, ts FROM cr WHERE ts >= '2024-01-06'", "SELECT k, s, ts FROM cr", true, true, 2, 3);
            assertConditionalFrames("SELECT k, s, ts FROM cr WHERE ts >= '2024-01-06'", "SELECT k, s, ts FROM cr ORDER BY k", false, false, -1, -1);
            assertConditionalFrames("SELECT k, s, ts FROM cr ORDER BY k", "SELECT k, s, ts FROM cr", false, false, -1, -1);
            // the covering index serves frames whose covered columns the workers decode
            execute("CREATE TABLE cv (k INT, s SYMBOL INDEX TYPE POSTING INCLUDE (k), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO cv SELECT k, s, ts FROM cr");
            assertConditionalFrames("SELECT k, s FROM cv WHERE s = 'b'", "SELECT k, s FROM cv", true, false, 1, 3);
            assertConditionalFrames("SELECT k, s FROM cv", "SELECT k, s FROM cv WHERE s = 'b'", true, false, 3, 1);
        }));
    }

    // Over the NULL row, x = 0 is false and so is the AND over it, which leaves the OR its other argument: the guard
    // folds as binding folds a constant, so the AND that would fold to a constant once built never reaches the plan.
    @Test
    public void testGuardFoldsConstantsOverNullRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gf0 (x INT, tn INT, y INT)");
            execute("INSERT INTO gf0 VALUES (0, 5, 1), (1, 5, 2), (2, 9, NULL), (NULL, 1, 3)");
            execute("CREATE TABLE gf1 (k INT)");
            execute("INSERT INTO gf1 VALUES (0), (1), (2), (7), (NULL)");
            final String sql = """
                    SELECT gf0.x, gf0.y, gf1.k FROM gf0 RIGHT JOIN gf1 ON gf0.x = gf1.k
                    WHERE (gf0.x = 0 AND gf0.tn <= $1) OR gf0.y = $2
                    ORDER BY gf1.k, gf0.x
                    """;
            final String refSql = """
                    SELECT x, y, k FROM (
                        SELECT gf0.x, gf0.y, gf0.tn, gf1.k FROM gf0 RIGHT JOIN gf1 ON gf0.x = gf1.k LIMIT 1_000_000_000
                    ) WHERE (x = 0 AND tn <= $1) OR y = $2
                    ORDER BY k, x
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            bindVariableService.setInt(1, 2);
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "guard: null = $2")
                    .assertsPlanContaining("Conditional Filter guard: null=$1::int");
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("null = 0")
                    .assertsPlanNotContaining("null=0");
            assertQuery(sql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("both match", "x\ty\tk\n0\t1\t0\n1\t2\t1\n", s -> {
                                s.setInt(0, 5);
                                s.setInt(1, 2);
                            }),
                            BindVarTuple.ok("tn bound too low", "x\ty\tk\n1\t2\t1\n", s -> {
                                s.setInt(0, 4);
                                s.setInt(1, 2);
                            }),
                            BindVarTuple.ok("NULL y keeps the NULL-extended row", "x\ty\tk\n0\t1\t0\n2\tnull\t2\nnull\tnull\t7\n", s -> {
                                s.setInt(0, 5);
                                s.setInt(1, Numbers.INT_NULL);
                            })
                    ));
            assertMatchesReferenceForBinds(sql, refSql,
                    s -> {
                        s.setInt(0, 5);
                        s.setInt(1, 2);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );
        });
    }

    @Test
    public void testIndexedAndCoveringSymbolAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            // 1) Covering posting index created with table + NULL rows
            execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL INDEX TYPE POSTING INCLUDE (k, c), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t0 VALUES
                    (1, 0, NULL, '2024-01-05T01:00:00.000000Z'),
                    (2, 1, 'a', '2024-01-05T02:00:00.000000Z'),
                    (3, 2, 'b', '2024-01-06T01:00:00.000000Z'),
                    (4, 3, 'a', '2024-01-06T02:00:00.000000Z'),
                    (5, 4, NULL, '2024-01-06T03:00:00.000000Z')
                    """);
            execute("CREATE TABLE t1 (k INT)");
            execute("INSERT INTO t1 VALUES (0), (1)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (0), (1), (2), (3), (4), (9)");

            final String sql = "SELECT t0.k, t0.s, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.s = $1 ORDER BY t0.k, t2.k";
            final String refSql = "SELECT t0.k, t0.s, t0.k1 FROM ("
                    + "SELECT t0.k, t0.s, t2.k AS k1 FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.s = $1 ORDER BY t0.k, t0.k1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            final String coveringBelow = planFrom(sql, "Cross Join");
            Assert.assertTrue(coveringBelow, coveringBelow.contains("Conditional Filter"));
            // Batch uses Index Scan for indexed symbol filters where legacy prints CoveringIndex.
            Assert.assertTrue(coveringBelow, coveringBelow.contains(isBatchEngine() ? "Index Scan" : "CoveringIndex"));
            assertMatchesReferenceForBinds(sql, refSql,
                    s -> s.setStr(0, "a"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "b"),
                    s -> s.setStr(0, "missing"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "a")
            );

            // 2) Indexed SYMBOL added via ALTER TABLE ADD COLUMN so partition 0 has column tops (NULL)
            execute("DROP TABLE t0");
            execute("CREATE TABLE t0 (c INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t0 VALUES
                    (1, 0, '2024-01-05T01:00:00.000000Z'),
                    (2, 1, '2024-01-05T02:00:00.000000Z')
                    """);
            execute("ALTER TABLE t0 ADD COLUMN s SYMBOL INDEX");
            execute("""
                    INSERT INTO t0 (c, k, ts, s) VALUES
                    (3, 2, '2024-01-06T01:00:00.000000Z', 'a'),
                    (4, 3, '2024-01-06T02:00:00.000000Z', 'b'),
                    (5, 4, '2024-01-06T03:00:00.000000Z', NULL)
                    """);
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            final String indexedBelow = planFrom(sql, "Cross Join");
            Assert.assertTrue(indexedBelow, indexedBelow.contains("Conditional Filter"));
            // Batch names indexed symbol scans "Index Scan".
            Assert.assertTrue(indexedBelow, indexedBelow.contains(isBatchEngine() ? "Index Scan" : "Index forward scan on: s"));
            assertMatchesReferenceForBinds(sql, refSql,
                    s -> s.setStr(0, "a"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "b"),
                    s -> s.setStr(0, "missing"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "a")
            );
        });
    }

    @Test
    public void testInnerOnFilterLatestOnSpliceAndSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();

            final String innerOnAndCond = "SELECT t0.k, t0.c, t1.k, t2.k FROM t0 JOIN t1 ON t1.k = t0.k AND t0.k < 3"
                    + " RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = $1 ORDER BY t0.k, t1.k, t2.k";
            final String innerOnAndCondRef = "SELECT t0.k, t0.c, t0.k1, t0.k2 FROM ("
                    + "SELECT t0.k, t0.c, t1.k AS k1, t2.k AS k2 FROM t0 JOIN t1 ON t1.k = t0.k AND t0.k < 3"
                    + " RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1, t0.k2";
            assertConditionalPlanAndMatchesReference(innerOnAndCond, innerOnAndCondRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            execute("CREATE TABLE tl (c INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tl VALUES
                    (1, 'a', '2024-01-05T01:00:00.000000Z'),
                    (2, 'a', '2024-01-05T02:00:00.000000Z'),
                    (NULL, 'b', '2024-01-05T03:00:00.000000Z')
                    """);
            execute("CREATE TABLE tr (k SYMBOL)");
            execute("INSERT INTO tr VALUES ('a'), ('b'), ('z')");
            final String latestSql = "SELECT tl.c, tl.k, tr.k FROM (SELECT * FROM tl LATEST ON ts PARTITION BY k) tl"
                    + " RIGHT JOIN tr ON tr.k = tl.k WHERE tl.c = $1 ORDER BY tr.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            // Batch prints Hash Right Join, guarded_filter(null = $1, ...), and Latest On/By above the scan.
            final String latestPlan = planFrom(latestSql, isBatchEngine() ? "Hash Right Join" : "Hash Right Outer Join Light");
            final int condIdx = latestPlan.indexOf(isBatchEngine() ? "guarded_filter(null = $1" : "(c=$0::int unless null=$0::int)");
            final int latestIdx = latestPlan.indexOf(isBatchEngine() ? "Latest" : "LatestBy");
            Assert.assertTrue(latestPlan, condIdx >= 0 && latestIdx > condIdx);
            assertQuery(latestSql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            // 'a' latest row has c=2 (NOT 1!), so $1=1 must return 0 rows!
                            BindVarTuple.ok("1", "c\tk\tk1\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("2", "c\tk\tk1\n2\ta\ta\n", s -> s.setInt(0, 2)),
                            BindVarTuple.ok("NULL", "c\tk\tk1\nnull\tb\tb\nnull\t\tz\n", s -> s.setInt(0, Numbers.INT_NULL)),
                            BindVarTuple.ok("1 again", "c\tk\tk1\n", s -> s.setInt(0, 1))
                    ));

            execute("CREATE TABLE ts_a (c INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ts_a VALUES (1, '2024-01-05T01:00:00.000000Z'), (NULL, '2024-01-05T02:00:00.000000Z')");
            execute("CREATE TABLE ts_b (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ts_b VALUES (10, '2024-01-05T01:30:00.000000Z'), (20, '2024-01-05T02:30:00.000000Z')");
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String spliceSql = "SELECT ts_a.c, ts_b.k FROM ts_a SPLICE JOIN ts_b WHERE ts_a.c = $1";
            assertQuery(spliceSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertQuery(spliceSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .assertBinds(cases(
                            BindVarTuple.ok("1", "c\tk\n1\tnull\n1\t10\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", "c\tk\nnull\t10\nnull\t20\n", s -> s.setInt(0, Numbers.INT_NULL))
                    ));

            final String sharedCteSql = """
                    WITH shared AS (SELECT c, k FROM t0)
                    SELECT s.c, s.k, t2.k AS rk FROM shared s RIGHT JOIN t2 ON t2.k = s.k WHERE s.c = $1
                    UNION ALL
                    SELECT c, k, -1 AS rk FROM shared
                    ORDER BY rk, k, c
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(sharedCteSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter")
                    .assertsPlanContaining("Conditional Filter");
            assertQuery(sharedCteSql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("1", """
                                    c\tk\trk
                                    1\t0\t-1
                                    2\t1\t-1
                                    null\t2\t-1
                                    1\t3\t-1
                                    1\t0\t0
                                    """, s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", """
                                    c\tk\trk
                                    1\t0\t-1
                                    2\t1\t-1
                                    null\t2\t-1
                                    1\t3\t-1
                                    null\t2\t2
                                    null\tnull\t9
                                    """, s -> s.setInt(0, Numbers.INT_NULL)),
                            BindVarTuple.ok("2", """
                                    c\tk\trk
                                    1\t0\t-1
                                    2\t1\t-1
                                    null\t2\t-1
                                    1\t3\t-1
                                    2\t1\t1
                                    """, s -> s.setInt(0, 2))
                    ));

            final String pushedSubq = "SELECT sub.c, sub.k, sub.rk FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS rk FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k"
                    + ") sub WHERE sub.c = $1 ORDER BY sub.k, sub.rk";
            final String pushedSubqRef = "SELECT sub.c, sub.k, sub.rk FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS rk FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") sub WHERE sub.c = $1 ORDER BY sub.k, sub.rk";
            assertConditionalPlanAndMatchesReference(pushedSubq, pushedSubqRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );
        });
    }

    @Test
    public void testInvalidCastAndLiveView() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE e0 (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE e2 (k INT)");
            final String emptySql = "SELECT count(*) FROM e0 RIGHT JOIN e2 ON e2.k = e0.k WHERE e0.ts >= $1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            assertQuery(emptySql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Group By", "Conditional Filter", "guard: null::TIMESTAMP >= timestamp_text_ceil($1, TIMESTAMP)", "Interval Scan")
                    .assertsPlanContaining("Async Hash Join Group By", "Conditional Filter guard: null>=$0::string", "Interval forward scan on: e0");
            assertQuery(emptySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases(
                            BindVarTuple.ok("valid timestamp on empty tables", "count\n0\n", s -> s.setStr(0, "2024-01-05"))
                    ));
            assertFailsAsInnerJoin(emptySql, "inconvertible value: `not-a-timestamp`", s -> s.setStr(0, "not-a-timestamp"));

            execute("INSERT INTO e2 VALUES (1)");
            assertQuery(emptySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases(
                            BindVarTuple.ok("valid timestamp on non-empty table", "count\n0\n", s -> s.setStr(0, "2024-01-05")),
                            BindVarTuple.fails("invalid timestamp on non-empty table", "inconvertible value", s -> s.setStr(0, "not-a-timestamp"))
                    ));

            execute("CREATE TABLE lv_base (c INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO lv_base VALUES
                    (1, 0, '2024-01-05T01:00:00.000000Z'),
                    (2, 1, '2024-01-05T02:00:00.000000Z'),
                    (NULL, 2, '2024-01-05T03:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE LIVE VIEW lv_src FLUSH EVERY 100ms START FROM '1970-01-01T00:00:00.000000000Z' AS"
                    + " SELECT ts, k, c, count(*) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM lv_base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_src");
                Assert.assertNotNull(instance);
                for (int i = 0; i < 16 && instance.getStateReader().getSeedState() == LiveViewState.SEED_STATE_SEEDING; i++) {
                    setCurrentMicros(currentMicros + 200_000L);
                    job.run();
                    drainWalQueue();
                }
                Assert.assertNotEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
            }
            final String lvSql = "SELECT lv.c, lv.k, t2.k FROM lv_src lv RIGHT JOIN t2 ON t2.k = lv.k WHERE lv.c = $1 ORDER BY lv.k, t2.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(lvSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter")
                    .assertsPlanContaining("Conditional Filter");
            assertQuery(lvSql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("1", "c\tk\tk1\n1\t0\t0\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", "c\tk\tk1\nnull\tnull\t9\nnull\t2\t2\n", s -> s.setInt(0, Numbers.INT_NULL)),
                            BindVarTuple.ok("2", "c\tk\tk1\n2\t1\t1\n", s -> s.setInt(0, 2))
                    ));
        });
    }

    @Test
    public void testSymbolCastOverNullExtendedRowBesideBind() throws Exception {
        // over a NULL-extended row the SYMBOL cast is a NULL constant, so the comparison with the bind variable no
        // longer reads a SYMBOL call and may run on several threads, as the function built for it does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (sym SYMBOL, k INT, vk VARCHAR, c1 BYTE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t1 (sym SYMBOL, k INT, vk VARCHAR, c4 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t0 VALUES
                    ('A', 1, 'x', 81::BYTE, '2024-01-01T00:00:00.000000Z'),
                    ('B', 2, 'y', 3::BYTE, '2024-01-01T01:00:00.000000Z'),
                    ('C', 3, null, 0::BYTE, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t1 VALUES
                    ('A', 1, 'x', 1.5, '2024-01-01T00:30:00.000000Z'),
                    ('Z', 4, 'q', null, '2024-01-01T02:00:00.000000Z'),
                    (null, 5, 'y', 2.0, '2024-01-02T00:30:00.000000Z'),
                    ('1.5', 2, 'x', 1.5, '2024-01-02T03:00:00.000000Z')
                    """);
            // b.k 1 and 2 join a.c1 81 and 3; b.k 4 and 5 join no row, so their a.c1 is NULL, which differs from any text
            bindVariableService.clear();
            bindVariableService.setStr(0, "Q");
            assertQuery("SELECT b.k FROM t0 a RIGHT JOIN t1 b ON a.k = b.k WHERE $1 != cast(a.c1 AS SYMBOL) ORDER BY b.k")
                    .noLeakCheck()
                    .returns("k\n1\n2\n4\n5\n");
            assertQuery("SELECT a.k FROM t1 b LEFT JOIN t0 a ON a.k = b.k WHERE cast(a.c1 AS SYMBOL) != $1 ORDER BY b.k")
                    .noLeakCheck()
                    .returns("k\n1\n2\nnull\nnull\n");
            bindVariableService.setStr(0, "81");
            assertQuery("SELECT b.k FROM t0 a RIGHT JOIN t1 b ON a.k = b.k WHERE $1 != cast(a.c1 AS SYMBOL) ORDER BY b.k")
                    .noLeakCheck()
                    .returns("k\n2\n4\n5\n");
            // a.k 1 joins b.c4 1.5 twice, as '1.5', below 'A' and equal to '1.5'; a.k 2 joins b.sym NULL; a.k 3 joins no
            // row, so both texts are NULL; a comparison with a NULL text is false
            bindVariableService.clear();
            bindVariableService.setBoolean(0, true);
            assertQuery("SELECT a.k FROM t0 a LEFT JOIN t1 b ON a.vk = b.vk WHERE (b.c4::SYMBOL > b.sym) = $1 ORDER BY a.k")
                    .noLeakCheck()
                    .returns("k\n");
            bindVariableService.setBoolean(0, false);
            assertQuery("SELECT a.k FROM t0 a LEFT JOIN t1 b ON a.vk = b.vk WHERE (b.c4::SYMBOL > b.sym) = $1 ORDER BY a.k")
                    .noLeakCheck()
                    .returns("k\n1\n1\n2\n3\n");
        });
    }

    @Test
    public void testTextCastOverNullExtendedRowIsNull() throws Exception {
        // the text cast of the NULL a NULL-extended row reads is NULL, so IS NULL keeps that row and so does <= a.vk,
        // which compares two NULLs; the joined row holds values whose text sorts below 'zzz'
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ta (k INT, l LONG, d DATE, t TIMESTAMP, ip IPv4, f FLOAT, c0 DOUBLE, vk VARCHAR, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY""");
            execute("CREATE TABLE tb (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ta VALUES (1, 2, '2024-01-01', '2024-01-01', '1.1.1.1', 1.5, 2.5, 'zzz', '2024-01-01')");
            execute("INSERT INTO tb VALUES (1, '2024-01-01'), (4, '2024-01-02')");
            final String[] columns = {"k", "l", "d", "t", "ip", "f", "c0"};
            final String[] types = {"STRING", "VARCHAR", "SYMBOL"};
            for (String column : columns) {
                for (String type : types) {
                    if ("ip".equals(column) && "SYMBOL".equals(type)) {
                        continue;
                    }
                    final String cast = "a." + column + "::" + type;
                    final String from = "SELECT a.k, b.k FROM ta a RIGHT JOIN tb b ON a.k = b.k WHERE ";
                    assertQuery(from + cast + " IS NULL ORDER BY b.k")
                            .noLeakCheck()
                            .returns("k\tk1\nnull\t4\n");
                    assertQuery(from + cast + " <= a.vk ORDER BY b.k")
                            .noLeakCheck()
                            .returns("k\tk1\n1\t1\nnull\t4\n");
                }
            }
        });
    }

    @Test
    public void testTwoRightJoins() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT)");
            execute("INSERT INTO t3 VALUES (1), (2), (NULL), (NULL)");
            final String sql = "SELECT t0.c, t0.k, t0.s, t1.k, t3.k FROM t0"
                    + " RIGHT JOIN t1 ON t1.k = t0.k"
                    + " RIGHT JOIN t3 ON t3.k = t0.c"
                    + " WHERE t0.c = $1 ORDER BY t0.k, t1.k, t3.k";
            final String refSql = "SELECT t0.c, t0.k, t0.s, t0.k1, t0.k2 FROM ("
                    + "SELECT t0.c, t0.k, t0.s, t1.k AS k1, t3.k AS k2 FROM t0"
                    + " RIGHT JOIN t1 ON t1.k = t0.k"
                    + " RIGHT JOIN t3 ON t3.k = t0.c LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.c = $1 ORDER BY t0.k, t0.k1, t0.k2";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $1, t0.c = $1)", "Conditional Filter", "guard: null = $1")
                    .assertsPlanContaining(
                            "(t0.c=$0::int unless null=$0::int)",
                            "Conditional Filter guard: null=$0::int"
                    );
            final String plan = explainPlan(sql);
            Assert.assertEquals(plan, 1, countOccurrences(plan, "Conditional Filter"));
            // Batch prints guarded_filter(...) where legacy prints " unless ".
            Assert.assertEquals(plan, 1, countOccurrences(plan, isBatchEngine() ? "guarded_filter(" : " unless "));
            assertMatchesReferenceForBinds(sql, refSql,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2),
                    s -> s.setInt(0, 99),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            final String rangeMultiSql = "SELECT t0.c, t0.k, t1.k, t3.k FROM t0"
                    + " RIGHT JOIN t1 ON t1.k = t0.k"
                    + " RIGHT JOIN t3 ON t3.k = t0.c"
                    + " WHERE t0.ts >= $1 AND t0.ts <= $2 ORDER BY t0.k, t1.k, t3.k";
            final String rangeMultiRefSql = "SELECT t0.c, t0.k, t0.k1, t0.k2 FROM ("
                    + "SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2, t0.ts FROM t0"
                    + " RIGHT JOIN t1 ON t1.k = t0.k"
                    + " RIGHT JOIN t3 ON t3.k = t0.c LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.ts >= $1 AND t0.ts <= $2 ORDER BY t0.k, t0.k1, t0.k2";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            bindVariableService.setStr(1, "2024-01-05T02:00:00.000000Z");
            final String rangeMultiPlan = explainPlan(rangeMultiSql);
            Assert.assertEquals(rangeMultiPlan, 1, countOccurrences(rangeMultiPlan, "Conditional Filter"));
            // Batch prints guarded_filter(...) with timestamp_text_ceil/floor and 1-based binds.
            Assert.assertTrue(rangeMultiPlan, rangeMultiPlan.contains(isBatchEngine()
                    ? "guarded_filter("
                    : "((t0.ts>=$0::string and $1::string>=t0.ts) unless (null>=$0::string and $1::string>=null))"));
            assertMatchesReferenceForBinds(rangeMultiSql, rangeMultiRefSql,
                    s -> {
                        s.setStr(0, "2024-01-05");
                        s.setStr(1, "2024-01-05T02:00:00.000000Z");
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setStr(1, "2024-01-05T02:00:00.000000Z");
                    },
                    s -> {
                        s.setStr(0, "2024-01-05");
                        s.setStr(1, null);
                    }
            );
        });
    }

    @Test
    public void testExpensiveConjunctsOverSeveralOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s0 (id INT, s VARCHAR, s_str STRING, c INT)");
            execute("""
                    INSERT INTO s0 VALUES
                    (1, 'Alpha_1', 'Alpha_1', 1),
                    (2, 'Beta_2', 'Beta_2', 2),
                    (3, 'Alpha_3', 'Alpha_3', 1),
                    (4, NULL, NULL, NULL)
                    """);
            execute("CREATE TABLE s1 (id INT, v INT)");
            execute("INSERT INTO s1 VALUES (1, 10), (2, 20), (5, 50), (NULL, 90)");
            execute("CREATE TABLE s2 (id INT, v INT)");
            execute("INSERT INTO s2 VALUES (1, 100), (3, 300), (6, 600), (NULL, 900)");
            execute("CREATE TABLE s3 (id INT, v INT)");
            execute("INSERT INTO s3 VALUES (1, 1000), (2, 2000), (7, 7000), (NULL, 9000)");
            execute("""
                    CREATE VIEW v_star AS (
                        SELECT s0.id, s0.s, s1.v AS v1, s2.v AS v2
                        FROM s0
                        FULL JOIN s1 ON s1.id = s0.id
                        FULL JOIN s2 ON s2.id = s0.id
                    )
                    """);

            final String[][] ilikeCases = {
                    {
                            "SELECT s0.id, s1.v, s2.v FROM s0 FULL JOIN s1 ON s1.id = s0.id FULL JOIN s2 ON s2.id = s0.id WHERE s0.s ILIKE $1 ORDER BY s0.id, s1.v, s2.v",
                            "SELECT id, v, v1 FROM (SELECT s0.id, s0.s, s1.v, s2.v AS v1 FROM s0 FULL JOIN s1 ON s1.id = s0.id FULL JOIN s2 ON s2.id = s0.id LIMIT 1_000_000_000) WHERE s ILIKE $1 ORDER BY id, v, v1"
                    },
                    {
                            "SELECT s0.id, s1.v, s2.v FROM s0 FULL JOIN s1 ON s1.id = s0.id FULL JOIN s2 ON s2.id = s0.id WHERE s0.s_str ILIKE $1 ORDER BY s0.id, s1.v, s2.v",
                            "SELECT id, v, v1 FROM (SELECT s0.id, s0.s_str, s1.v, s2.v AS v1 FROM s0 FULL JOIN s1 ON s1.id = s0.id FULL JOIN s2 ON s2.id = s0.id LIMIT 1_000_000_000) WHERE s_str ILIKE $1 ORDER BY id, v, v1"
                    },
                    {
                            "SELECT s0.id, s1.v, s2.v FROM s0 RIGHT JOIN s1 ON s1.id = s0.id RIGHT JOIN s2 ON s2.id = s0.id WHERE s0.s ILIKE $1 ORDER BY s0.id, s1.v, s2.v",
                            "SELECT id, v, v1 FROM (SELECT s0.id, s0.s, s1.v, s2.v AS v1 FROM s0 RIGHT JOIN s1 ON s1.id = s0.id RIGHT JOIN s2 ON s2.id = s0.id LIMIT 1_000_000_000) WHERE s ILIKE $1 ORDER BY id, v, v1"
                    },
                    {
                            "SELECT id, v1, v2 FROM v_star WHERE s ILIKE $1 ORDER BY id, v1, v2",
                            "SELECT id, v1, v2 FROM (SELECT id, s, v1, v2 FROM v_star LIMIT 1_000_000_000) WHERE s ILIKE $1 ORDER BY id, v1, v2"
                    },
            };
            for (String[] pair : ilikeCases) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "alpha%");
                assertQuery(pair[0])
                        .noLeakCheck()
                        .withBatchPlanNotContaining("guarded_filter(", "Hash Right Join", "Hash Full Join", "Nested Loop Right Join", "Nested Loop Full Join")
                        .assertsPlanNotContaining(" unless ", "Right Outer Join", "Full Outer Join");
                assertQuery(pair[0])
                        .noLeakCheck()
                        .withBatchPlanNotContaining("Conditional Filter")
                        .assertsPlanNotContaining("Conditional Filter");
                assertMatchesReferenceForBinds(pair[0], pair[1],
                        s -> s.setStr(0, "alpha%"),
                        s -> s.setStr(0, null),
                        s -> s.setStr(0, "beta%"),
                        s -> s.setStr(0, "no_match%")
                );
            }

            final String multiLowerSql = """
                    SELECT s0.id, s1.v, s2.v, s3.v
                    FROM s0
                    FULL JOIN s1 ON s1.id = s0.id
                    FULL JOIN s2 ON s2.id = s0.id
                    FULL JOIN s3 ON s3.id = s0.id
                    WHERE lower(s0.s) = $1 AND lower(s0.s_str) = $2
                    ORDER BY s0.id, s1.v, s2.v, s3.v
                    """;
            final String multiLowerRef = """
                    SELECT id, v, v1, v2 FROM (
                        SELECT s0.id, s0.s, s0.s_str, s1.v, s2.v AS v1, s3.v AS v2
                        FROM s0
                        FULL JOIN s1 ON s1.id = s0.id
                        FULL JOIN s2 ON s2.id = s0.id
                        FULL JOIN s3 ON s3.id = s0.id
                        LIMIT 1_000_000_000
                    ) WHERE lower(s) = $1 AND lower(s_str) = $2
                    ORDER BY id, v, v1, v2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha_1");
            bindVariableService.setStr(1, "alpha_1");
            assertQuery(multiLowerSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(", "Conditional Filter")
                    .assertsPlanNotContaining(" unless ", "Conditional Filter");
            assertQuery(multiLowerSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(multiLowerSql, multiLowerRef,
                    s -> {
                        s.setStr(0, "alpha_1");
                        s.setStr(1, "alpha_1");
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setStr(1, "alpha_1");
                    }
            );

            final String guardedLowerSql = """
                    SELECT s0.id, s1.v, s2.v
                    FROM s0
                    FULL JOIN s1 ON s1.id = s0.id
                    FULL JOIN s2 ON s2.id = s0.id
                    WHERE s1.v = $1 AND lower(s0.s) = $2
                    ORDER BY s0.id, s1.v, s2.v
                    """;
            final String guardedLowerRef = """
                    SELECT id, v, v1 FROM (
                        SELECT s0.id, s0.s, s1.v, s2.v AS v1
                        FROM s0
                        FULL JOIN s1 ON s1.id = s0.id
                        FULL JOIN s2 ON s2.id = s0.id
                        LIMIT 1_000_000_000
                    ) WHERE v = $1 AND lower(s) = $2
                    ORDER BY id, v, v1
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            bindVariableService.setStr(1, "alpha_1");
            assertQuery(guardedLowerSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $1, s1.v = $1)")
                    .assertsPlanContaining("(s1.v=$0::int unless null=$0::int)");
            assertQuery(guardedLowerSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "guard: null = $1")
                    .assertsPlanContaining("Conditional Filter guard: null=$0::int");
            assertMatchesReferenceForBinds(guardedLowerSql, guardedLowerRef,
                    s -> {
                        s.setInt(0, 10);
                        s.setStr(1, "alpha_1");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setInt(0, 90);
                        s.setStr(1, null);
                    }
            );

            final String chainEndStarSql = """
                    SELECT s0.id, s1.v, s2.v, s3.v
                    FROM s0
                    FULL JOIN s1 ON s1.id = s0.id
                    FULL JOIN s2 ON s2.id = s1.id
                    FULL JOIN s3 ON s3.id = s0.id AND s3.v > s1.v
                    WHERE lower(s0.s) = $1
                    ORDER BY s0.id, s1.v, s2.v, s3.v
                    """;
            final String chainEndStarRef = """
                    SELECT id, v, v1, v2 FROM (
                        SELECT s0.id, s0.s, s1.v, s2.v AS v1, s3.v AS v2
                        FROM s0
                        FULL JOIN s1 ON s1.id = s0.id
                        FULL JOIN s2 ON s2.id = s1.id
                        FULL JOIN s3 ON s3.id = s0.id AND s3.v > s1.v
                        LIMIT 1_000_000_000
                    ) WHERE lower(s) = $1
                    ORDER BY id, v, v1, v2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha_1");
            assertQuery(chainEndStarSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(", "Conditional Filter")
                    .assertsPlanNotContaining(" unless ", "Conditional Filter");
            assertQuery(chainEndStarSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter")
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(chainEndStarSql, chainEndStarRef,
                    s -> s.setStr(0, "alpha_1"),
                    s -> s.setStr(0, null)
            );

            final String chainEndStarGuardedIlikeSql = """
                    SELECT s0.id, s1.v, s2.v, s3.v
                    FROM s0
                    FULL JOIN s1 ON s1.id = s0.id
                    FULL JOIN s2 ON s2.id = s1.id
                    FULL JOIN s3 ON s3.id = s0.id AND s3.v > s1.v
                    WHERE s0.s ILIKE $1
                    ORDER BY s0.id, s1.v, s2.v, s3.v
                    """;
            final String chainEndStarGuardedIlikeRef = """
                    SELECT id, v, v1, v2 FROM (
                        SELECT s0.id, s0.s, s1.v, s2.v AS v1, s3.v AS v2
                        FROM s0
                        FULL JOIN s1 ON s1.id = s0.id
                        FULL JOIN s2 ON s2.id = s1.id
                        FULL JOIN s3 ON s3.id = s0.id AND s3.v > s1.v
                        LIMIT 1_000_000_000
                    ) WHERE s ILIKE $1
                    ORDER BY id, v, v1, v2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha%");
            assertQuery(chainEndStarGuardedIlikeSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            assertMatchesReferenceForBinds(chainEndStarGuardedIlikeSql, chainEndStarGuardedIlikeRef,
                    s -> s.setStr(0, "alpha%"),
                    s -> s.setStr(0, null)
            );

            execute("CREATE TABLE nf0 (id INT, k INT, s VARCHAR)");
            execute("INSERT INTO nf0 SELECT x::int, (x % 5)::int, 'Alpha_' || x FROM long_sequence(20)");
            execute("CREATE TABLE nf1 (id INT, v INT)");
            execute("INSERT INTO nf1 SELECT (1000 + x)::int, x::int FROM long_sequence(500)");
            execute("INSERT INTO nf1 VALUES (1, 10)");
            execute("CREATE TABLE nf2 (id INT, v INT)");
            execute("INSERT INTO nf2 SELECT NULL::int, x::int FROM long_sequence(500)");
            execute("INSERT INTO nf2 VALUES (1, 20)");

            final String fanoutIlikeSql = """
                    SELECT nf0.id, nf1.v, nf2.v
                    FROM nf0
                    FULL JOIN nf1 ON nf1.id = nf0.id
                    FULL JOIN nf2 ON nf2.id = nf0.id
                    WHERE nf0.s ILIKE $1
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha%");
            try (RecordCursorFactory factory = select(fanoutIlikeSql)) {
                final CountingSqlExecutionCircuitBreaker breaker =
                        new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                    int rows = 0;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            rows++;
                        }
                    }
                    Assert.assertEquals(20, rows);
                }
                Assert.assertTrue("Expected O(U + N) checks (< 10_000), got " + breaker.getCheckCount(),
                        breaker.getCheckCount() < 10_000);
            }

            execute("CREATE TABLE ne0 (id INT, k INT)");
            execute("INSERT INTO ne0 SELECT (1000 + x)::int, (x % 5)::int FROM long_sequence(20)");
            execute("CREATE TABLE ne1 (id INT, v INT)");
            execute("INSERT INTO ne1 SELECT x::int, x::int FROM long_sequence(500)");
            execute("INSERT INTO ne1 VALUES (2000, 99)");
            final String fanoutNonEquiSql = """
                    SELECT ne0.id, ne1.v, nf2.v
                    FROM ne0
                    RIGHT JOIN ne1 ON ne0.id < ne1.id
                    RIGHT JOIN nf2 ON ne0.id = nf2.id
                    WHERE ne0.k = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try (RecordCursorFactory factory = select(fanoutNonEquiSql)) {
                final CountingSqlExecutionCircuitBreaker breaker =
                        new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                    }
                }
                Assert.assertTrue("Expected non-equi O(|ne0|*|ne1| + N) checks (< 30_000), got " + breaker.getCheckCount(),
                        breaker.getCheckCount() < 30_000);
            }
        });
    }

    @Test
    public void testConjunctsOnSeveralTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m0 (id INT, c INT, s VARCHAR)");
            execute("""
                    INSERT INTO m0 VALUES
                    (1, 1, 'Alpha'),
                    (2, 2, 'Beta'),
                    (3, NULL, 'Alpha'),
                    (4, NULL, NULL)
                    """);
            execute("CREATE TABLE m1 (id INT, v INT)");
            execute("INSERT INTO m1 VALUES (1, 10), (2, 20), (3, 30), (5, 10), (6, NULL), (NULL, 10)");
            execute("CREATE TABLE m2 (id INT, w INT)");
            execute("INSERT INTO m2 VALUES (1, 100), (3, 300), (5, 500), (NULL, 900), (NULL, 901)");
            execute("CREATE TABLE m3 (id INT, z INT)");
            execute("INSERT INTO m3 VALUES (1, 1000), (5, 5000), (NULL, 9000)");

            final String mixedSql = """
                    SELECT m0.id, m1.v, m2.w
                    FROM m0
                    FULL JOIN m1 ON m1.id = m0.id
                    FULL JOIN m2 ON m2.id = m0.id
                    WHERE m0.c = $1 AND lower(m0.s) = $2
                    ORDER BY m0.id, m1.v, m2.w
                    """;
            final String mixedRef = """
                    SELECT id, v, w FROM (
                        SELECT m0.id, m0.c, m0.s, m1.v, m2.w
                        FROM m0
                        FULL JOIN m1 ON m1.id = m0.id
                        FULL JOIN m2 ON m2.id = m0.id
                        LIMIT 1_000_000_000
                    ) WHERE c = $1 AND lower(s) = $2
                    ORDER BY id, v, w
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "alpha");
            final String mixedPlan = explainPlan(mixedSql);
            Assert.assertEquals(mixedPlan, 1, countOccurrences(mixedPlan, "Conditional Filter"));
            // Batch prints guarded_filter(...) and Hash Full Join where legacy prints " unless " and Hash Full Outer Join Light.
            Assert.assertEquals(mixedPlan, 1, countOccurrences(mixedPlan, isBatchEngine() ? "guarded_filter(" : " unless "));
            final String belowTopFilter = planFrom(mixedSql, isBatchEngine() ? "Hash Full Join" : "Hash Full Outer Join Light");
            Assert.assertTrue(belowTopFilter, belowTopFilter.contains(isBatchEngine()
                    ? "guarded_filter(null = $1, m0.c = $1)"
                    : "(m0.c=$0::int unless null=$0::int)"));
            Assert.assertFalse(belowTopFilter, belowTopFilter.contains(isBatchEngine()
                    ? "lower("
                    : "filter: (m0.c=$0::int and to_lowercase"));
            assertMatchesReferenceForBinds(mixedSql, mixedRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, "alpha");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, "alpha");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, null);
                    }
            );

            final String multiTableSql = """
                    SELECT m0.id, m1.v, m2.w, m3.z
                    FROM m0
                    INNER JOIN m1 ON m1.id = m0.id
                    RIGHT JOIN m2 ON m2.id = m0.id
                    RIGHT JOIN m3 ON m3.id = m0.id
                    WHERE m0.c = $1 AND m1.v = $2
                    ORDER BY m0.id, m1.v, m2.w, m3.z
                    """;
            final String multiTableRef = """
                    SELECT id, v, w, z FROM (
                        SELECT m0.id, m0.c, m1.v, m2.w, m3.z
                        FROM m0
                        INNER JOIN m1 ON m1.id = m0.id
                        RIGHT JOIN m2 ON m2.id = m0.id
                        RIGHT JOIN m3 ON m3.id = m0.id
                        LIMIT 1_000_000_000
                    ) WHERE c = $1 AND v = $2
                    ORDER BY id, v, w, z
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 10);
            assertQuery(multiTableSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $1, m0.c = $1) AND guarded_filter(null = $2, m1.v = $2)")
                    .assertsPlanContaining(
                            "((m0.c=$0::int unless null=$0::int) and (m1.v=$1::int unless null=$1::int))"
                    );
            assertMatchesReferenceForBinds(multiTableSql, multiTableRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 10);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 10);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, Numbers.INT_NULL);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );

            final String onePrunedOneSurvivedSql = """
                    SELECT m0.id, m1.v, m2.w, m3.z
                    FROM m0
                    INNER JOIN m1 ON m1.id = m0.id
                    RIGHT JOIN m2 ON m2.id = m0.id
                    RIGHT JOIN m3 ON m3.id = m0.id
                    WHERE m0.s ILIKE $1 AND m1.v = $2
                    ORDER BY m0.id, m1.v, m2.w, m3.z
                    """;
            final String onePrunedOneSurvivedRef = """
                    SELECT id, v, w, z FROM (
                        SELECT m0.id, m0.s, m1.v, m2.w, m3.z
                        FROM m0
                        INNER JOIN m1 ON m1.id = m0.id
                        RIGHT JOIN m2 ON m2.id = m0.id
                        RIGHT JOIN m3 ON m3.id = m0.id
                        LIMIT 1_000_000_000
                    ) WHERE s ILIKE $1 AND v = $2
                    ORDER BY id, v, w, z
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha%");
            bindVariableService.setInt(1, 10);
            final String onePrunedPlan = explainPlan(onePrunedOneSurvivedSql);
            // Batch uses Hash Right Join / Hash Full Join for outer joins and spaced filter syntax.
            Assert.assertFalse(onePrunedPlan, isBatchEngine()
                    ? (onePrunedPlan.contains("Right Join") || onePrunedPlan.contains("Full Join"))
                    : onePrunedPlan.contains("Outer Join"));
            Assert.assertTrue(onePrunedPlan, onePrunedPlan.contains(isBatchEngine() ? "v = $2" : "filter: v=$1::int"));
            assertMatchesReferenceForBinds(onePrunedOneSurvivedSql, onePrunedOneSurvivedRef,
                    s -> {
                        s.setStr(0, "alpha%");
                        s.setInt(1, 10);
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setInt(1, 10);
                    },
                    s -> {
                        s.setStr(0, "alpha%");
                        s.setInt(1, Numbers.INT_NULL);
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );
        });
    }

    @Test
    public void testImpliedKeyOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ik0 (k INT, c INT, v INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ik0
                    SELECT x::int,
                           CASE WHEN x = 1 THEN NULL WHEN x % 2 = 0 THEN 1 ELSE 2 END::int,
                           1000::int,
                           'row_' || x,
                           timestamp_sequence('2024-01-05T00:00:00.000000Z', 1_000_000L)
                    FROM long_sequence(200)
                    """);
            execute("CREATE TABLE ik1 (k INT, v INT)");
            execute("""
                    INSERT INTO ik1
                    SELECT CASE WHEN x <= 100 THEN x::int ELSE NULL::int END,
                           CASE WHEN x <= 100 THEN 2000::int ELSE 0::int END
                    FROM long_sequence(200)
                    """);
            execute("CREATE TABLE ik2 (k INT)");
            execute("INSERT INTO ik2 SELECT x::int FROM long_sequence(20)");
            execute("CREATE TABLE ik3 (k INT)");
            execute("INSERT INTO ik3 SELECT CASE WHEN x <= 9 THEN x::int ELSE NULL::int END FROM long_sequence(10)");

            // ik0.c = $1, ik0.s = $1 and ik0.ts >= $2 hold on the NULL row of ik0 when they bind NULL, so the outer
            // joins stay outer and key on the equalities that the INNER join implies
            final String[] queries = {
                    """
                    SELECT ik0.c, ik0.k, ik1.k, ik2.k, ik3.k
                    FROM ik0
                    RIGHT JOIN ik1 ON ik1.v > ik0.v
                    INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                    RIGHT JOIN ik3 ON ik3.k = ik0.k
                    WHERE ik0.c = $1
                    ORDER BY ik0.k, ik1.k, ik2.k, ik3.k
                    """,
                    """
                    SELECT ik0.c, ik0.k, ik1.k, ik2.k, ik3.k
                    FROM ik0
                    FULL JOIN ik1 ON ik1.v > ik0.v
                    INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                    FULL JOIN ik3 ON ik3.k = ik0.k
                    WHERE ik0.c = $1
                    ORDER BY ik0.k, ik1.k, ik2.k, ik3.k
                    """,
                    """
                    SELECT ik0.c, ik0.k, ik1.k, ik2.k, ik3.k
                    FROM ik0
                    RIGHT JOIN ik1 ON ik1.v > ik0.v
                    INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                    RIGHT JOIN ik3 ON ik3.k = ik0.k
                    WHERE ik0.s = $1 AND ik0.ts >= $2
                    ORDER BY ik0.k, ik1.k, ik2.k, ik3.k
                    """,
                    """
                    SELECT ik0.c, ik0.k, ik1.k, ik2.k, ik3.k
                    FROM ik0
                    FULL JOIN ik1 ON ik1.v > ik0.v
                    INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                    FULL JOIN ik3 ON ik3.k = ik0.k
                    WHERE ik0.s = $1 AND ik0.ts >= $2
                    ORDER BY ik0.k, ik1.k, ik2.k, ik3.k
                    """,
            };
            final String[] refQueries = {
                    """
                    SELECT c, k, k1, k2, k3 FROM (
                        SELECT ik0.c, ik0.k, ik1.k AS k1, ik2.k AS k2, ik3.k AS k3
                        FROM ik0
                        RIGHT JOIN ik1 ON ik1.v > ik0.v
                        INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                        RIGHT JOIN ik3 ON ik3.k = ik0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2, k3
                    """,
                    """
                    SELECT c, k, k1, k2, k3 FROM (
                        SELECT ik0.c, ik0.k, ik1.k AS k1, ik2.k AS k2, ik3.k AS k3
                        FROM ik0
                        FULL JOIN ik1 ON ik1.v > ik0.v
                        INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                        FULL JOIN ik3 ON ik3.k = ik0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2, k3
                    """,
                    """
                    SELECT c, k, k1, k2, k3 FROM (
                        SELECT ik0.c, ik0.k, ik0.s, ik0.ts, ik1.k AS k1, ik2.k AS k2, ik3.k AS k3
                        FROM ik0
                        RIGHT JOIN ik1 ON ik1.v > ik0.v
                        INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                        RIGHT JOIN ik3 ON ik3.k = ik0.k
                        LIMIT 1_000_000_000
                    ) WHERE s = $1 AND ts >= $2
                    ORDER BY k, k1, k2, k3
                    """,
                    """
                    SELECT c, k, k1, k2, k3 FROM (
                        SELECT ik0.c, ik0.k, ik0.s, ik0.ts, ik1.k AS k1, ik2.k AS k2, ik3.k AS k3
                        FROM ik0
                        FULL JOIN ik1 ON ik1.v > ik0.v
                        INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                        FULL JOIN ik3 ON ik3.k = ik0.k
                        LIMIT 1_000_000_000
                    ) WHERE s = $1 AND ts >= $2
                    ORDER BY k, k1, k2, k3
                    """,
            };

            // ILIKE is false on the NULL row of ik0 whatever $1 binds, so WHERE drops every row that the RIGHT JOINs
            // NULL-extend, and they run as the INNER joins of the INNER JOIN spelling
            bindVariableService.clear();
            bindVariableService.setStr(0, "row_%");
            bindVariableService.setTimestamp(1, 1_704_412_800_000_000L);
            final String innerJoinSpelling = """
                    SELECT ik0.c, ik0.k, ik1.k, ik2.k, ik3.k
                    FROM ik0
                    JOIN ik1 ON ik1.v > ik0.v
                    INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                    JOIN ik3 ON ik3.k = ik0.k
                    WHERE ik0.s ILIKE $1 AND ik0.ts >= $2
                    ORDER BY ik0.k, ik1.k, ik2.k, ik3.k
                    """;
            assertQuery(innerJoinSpelling.replace("\nJOIN ik", "\nRIGHT JOIN ik"))
                    .noLeakCheck()
                    .withBatchPlanOf(innerJoinSpelling)
                    .assertsPlanOf(innerJoinSpelling);
            // the FULL JOINs run as LEFT joins: WHERE drops the rows that NULL-extend ik0, while those that NULL-extend
            // ik1 and ik3 stay, as ik1.k = ik0.k holds when both are NULL
            assertQuery(innerJoinSpelling.replace("\nJOIN ik", "\nFULL JOIN ik"))
                    .noLeakCheck()
                    .withBatchPlanOf(innerJoinSpelling.replace("\nJOIN ik", "\nLEFT JOIN ik"))
                    .assertsPlanOf(innerJoinSpelling.replace("\nJOIN ik", "\nLEFT JOIN ik"));

            for (int q = 0; q < queries.length; q++) {
                final boolean isTwoBind = q >= 2;
                bindVariableService.clear();
                if (isTwoBind) {
                    bindVariableService.setStr(0, "row_2");
                    bindVariableService.setTimestamp(1, 1_704_412_800_000_000L);
                } else {
                    bindVariableService.setInt(0, 1);
                }
                assertQuery(queries[q])
                        .noLeakCheck()
                        .withBatchPlanContaining("Conditional Filter", "guarded_filter(")
                        .assertsPlanContaining("impliedKey: true", " unless ");

                try (RecordCursorFactory factory = select(queries[q])) {
                    for (int pass = 0; pass < 2; pass++) {
                        bindVariableService.clear();
                        if (isTwoBind) {
                            bindVariableService.setStr(0, pass == 0 ? "row_2" : null);
                            bindVariableService.setTimestamp(1, pass == 0 ? 1_704_412_800_000_000L : Numbers.LONG_NULL);
                        } else {
                            bindVariableService.setInt(0, pass == 0 ? 1 : Numbers.INT_NULL);
                        }
                        final CountingSqlExecutionCircuitBreaker breaker =
                                new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                            ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                while (cursor.hasNext()) {
                                    // drain
                                }
                            }
                        }
                        Assert.assertTrue(
                                "Expected the join key to prune the nested loop (< 2_000 checks) on query #" + q + " pass=" + pass + ", got " + breaker.getCheckCount(),
                                breaker.getCheckCount() < 2_000
                        );
                    }
                }

                if (isTwoBind) {
                    assertMatchesReferenceForBinds(queries[q], refQueries[q],
                            s -> {
                                s.setStr(0, "row_2");
                                s.setTimestamp(1, 1_704_412_800_000_000L);
                            },
                            s -> {
                                s.setStr(0, null);
                                s.setTimestamp(1, Numbers.LONG_NULL);
                            }
                    );
                } else {
                    assertMatchesReferenceForBinds(queries[q], refQueries[q],
                            s -> s.setInt(0, 1),
                            s -> s.setInt(0, Numbers.INT_NULL)
                    );
                }
            }
        });
    }

    @Test
    public void testJoinedSubQueryAndView() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT)");
            execute("INSERT INTO t3 VALUES (0), (1), (NULL), (NULL)");
            execute("""
                    CREATE VIEW v_joined_sub AS (
                        SELECT t0.k, t0.c
                        FROM t0 INNER JOIN t2 ON t2.k = t0.k
                    )
                    """);

            final String subSql = """
                    SELECT sub.k, sub.c, t1.k, t3.k
                    FROM (SELECT t0.k, t0.c FROM t0 INNER JOIN t2 ON t2.k = t0.k) sub
                    RIGHT JOIN t1 ON t1.k = sub.k
                    RIGHT JOIN t3 ON t3.k = sub.k
                    WHERE sub.c = $1
                    ORDER BY sub.k, t1.k, t3.k
                    """;
            final String subRef = """
                    SELECT k, c, k1, k2 FROM (
                        SELECT sub.k, sub.c, t1.k AS k1, t3.k AS k2
                        FROM (SELECT t0.k, t0.c FROM t0 INNER JOIN t2 ON t2.k = t0.k) sub
                        RIGHT JOIN t1 ON t1.k = sub.k
                        RIGHT JOIN t3 ON t3.k = sub.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(subSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Conditional Filter")
                    .assertsPlanContaining(" unless ", "Conditional Filter");
            assertMatchesReferenceForBinds(subSql, subRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            final String viewSql = """
                    SELECT v.k, v.c, t1.k, t3.k
                    FROM v_joined_sub v
                    FULL JOIN t1 ON t1.k = v.k
                    FULL JOIN t3 ON t3.k = v.k
                    WHERE v.c = $1
                    ORDER BY v.k, t1.k, t3.k
                    """;
            final String viewRef = """
                    SELECT k, c, k1, k2 FROM (
                        SELECT v.k, v.c, t1.k AS k1, t3.k AS k2
                        FROM v_joined_sub v
                        FULL JOIN t1 ON t1.k = v.k
                        FULL JOIN t3 ON t3.k = v.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(viewSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(")
                    .assertsPlanContaining(" unless ");
            assertMatchesReferenceForBinds(viewSql, viewRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            final String innerAndOuterSql = """
                    SELECT sub.k, t1.k, t3.k
                    FROM (
                        SELECT t0.k
                        FROM t0 RIGHT JOIN t2 ON t2.k = t0.k
                        WHERE t0.c = $1
                    ) sub
                    RIGHT JOIN t1 ON t1.k = sub.k
                    RIGHT JOIN t3 ON t3.k = sub.k
                    WHERE sub.k = $2
                    ORDER BY sub.k, t1.k, t3.k
                    """;
            final String innerAndOuterRef = """
                    SELECT k, k1, k2 FROM (
                        SELECT sub.k, t1.k AS k1, t3.k AS k2
                        FROM (
                            SELECT k FROM (
                                SELECT t0.k, t0.c
                                FROM t0 RIGHT JOIN t2 ON t2.k = t0.k
                                LIMIT 1_000_000_000
                            ) WHERE c = $1
                        ) sub
                        RIGHT JOIN t1 ON t1.k = sub.k
                        RIGHT JOIN t3 ON t3.k = sub.k
                        LIMIT 1_000_000_000
                    ) WHERE k = $2
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 0);
            assertQuery(innerAndOuterSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $2, sub.k = $2)")
                    .assertsPlanContaining("(sub.k=$1::int unless null=$1::int)");
            assertMatchesReferenceForBinds(innerAndOuterSql, innerAndOuterRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, Numbers.INT_NULL);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );
        });
    }

    @Test
    public void testLinearAndStarJoinsOnOneCompiler() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT)");
            execute("INSERT INTO t3 VALUES (0), (1), (9), (NULL), (NULL)");
            execute("CREATE TABLE t4 (k INT)");
            execute("INSERT INTO t4 VALUES (0), (2), (NULL), (NULL)");

            final String linearPoison3Sql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t1.k
                    WHERE t0.c > 0
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String linearPoison4Sql = """
                    SELECT t0.c, t0.k, t1.k, t2.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t2 ON t2.k = t1.k
                    RIGHT JOIN t3 ON t3.k = t2.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t2.k, t3.k
                    """;
            final String star4RightSql = """
                    SELECT t0.c, t0.k, t1.k, t2.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t2 ON t2.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t2.k, t3.k
                    """;
            final String star4RightRef = """
                    SELECT c, k, k1, k2, k3 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2, t3.k AS k3
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t2 ON t2.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2, k3
                    """;
            final String star4FullSql = """
                    SELECT t0.c, t0.k, t1.k, t2.k, t3.k
                    FROM t0
                    FULL JOIN t1 ON t1.k = t0.k
                    FULL JOIN t2 ON t2.k = t0.k
                    FULL JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t2.k, t3.k
                    """;
            final String star4FullRef = """
                    SELECT c, k, k1, k2, k3 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2, t3.k AS k3
                        FROM t0
                        FULL JOIN t1 ON t1.k = t0.k
                        FULL JOIN t2 ON t2.k = t0.k
                        FULL JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2, k3
                    """;

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            explainPlan(linearPoison3Sql);
            explainPlan(linearPoison4Sql);
            final String star4RightPlan = explainPlan(star4RightSql);
            Assert.assertEquals(star4RightPlan, 1, countOccurrences(star4RightPlan, "Conditional Filter"));
            // Batch prints guarded_filter(...) where legacy prints " unless ".
            Assert.assertEquals(star4RightPlan, 2, countOccurrences(star4RightPlan, isBatchEngine() ? "guarded_filter(" : " unless "));
            assertMatchesReferenceForBinds(star4RightSql, star4RightRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2),
                    s -> s.setInt(0, 99)
            );

            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            explainPlan(linearPoison4Sql);
            final String star4FullPlan = explainPlan(star4FullSql);
            Assert.assertEquals(star4FullPlan, 1, countOccurrences(star4FullPlan, "Conditional Filter"));
            Assert.assertEquals(star4FullPlan, 2, countOccurrences(star4FullPlan, isBatchEngine() ? "guarded_filter(" : " unless "));
            assertMatchesReferenceForBinds(star4FullSql, star4FullRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            final String unionLinearThenStarSql = """
                    SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t1.k
                    WHERE t0.c = $1
                    UNION ALL
                    SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY k, k1, k2
                    """;
            final String unionStarThenLinearSql = """
                    SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    UNION ALL
                    SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t1.k
                    WHERE t0.c = $1
                    ORDER BY k, k1, k2
                    """;
            final String unionLinearThenStarRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t1.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    UNION ALL
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String linStarPlan = explainPlan(unionLinearThenStarSql);
            Assert.assertEquals(linStarPlan, 2, countOccurrences(linStarPlan, isBatchEngine() ? "guarded_filter(" : " unless "));
            final String starLinPlan = explainPlan(unionStarThenLinearSql);
            Assert.assertEquals(starLinPlan, 2, countOccurrences(starLinPlan, isBatchEngine() ? "guarded_filter(" : " unless "));
            assertMatchesReferenceForBinds(unionLinearThenStarSql, unionLinearThenStarRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );
            assertMatchesReferenceForBinds(unionStarThenLinearSql, unionLinearThenStarRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );
        });
    }

    @Test
    public void testFailingConjunctsOnSeveralTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ce0 (id INT, c INT)");
            execute("CREATE TABLE ce1 (id INT, v INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ce2 (id INT)");
            execute("INSERT INTO ce2 VALUES (1)");
            execute("CREATE TABLE ce3 (id INT)");

            final String[] dateaddQueries = {
                    """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0.c = $3
                    """,
                    """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce1
                    INNER JOIN ce0 ON ce0.id = ce1.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0.c = $3
                    """,
                    """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    FULL JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0.c = $3
                    """,
                    """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    CROSS JOIN ce1
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0.c = $3
                    """,
                    """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id > ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0.c = $3
                    """,
                    """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE ((ce1.id > 0 AND false) OR dateadd($1, $2, '2024-01-01'::TIMESTAMP) >= '2024-01-01'::TIMESTAMP) AND ce0.c = $3
                    """,
            };

            for (String sql : dateaddQueries) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setInt(2, 1);
                try (RecordCursorFactory factory = select(sql)) {

                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, Numbers.INT_NULL);
                    bindVariableService.setInt(2, 1);
                    if (sql.contains("ce1.ts")) {
                        assertReturnsNoRowsAsInnerJoin(factory, sql);
                    } else {
                        // the INNER spelling evaluates the conjunct that reads no column before it reads a row
                        Assert.assertEquals(0, countFactoryRows(factory));
                    }
                }
            }

            final String foldedPlusThrowingSql = """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ((ce0.c = $3 AND false) OR false)
                    """;
            final String foldedPlusThrowingRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT ce0.id, ce0.c, ce1.id AS id1, ce1.ts, ce2.id AS id2, ce3.id AS id3
                        FROM ce0
                        INNER JOIN ce1 ON ce1.id = ce0.id
                        RIGHT JOIN ce2 ON ce2.id = ce0.id
                        FULL JOIN ce3 ON ce3.id = ce0.id
                        LIMIT 1_000_000_000
                    ) WHERE dateadd($1, $2, ts) >= '2024-01-01'::TIMESTAMP AND ((c = $3 AND false) OR false)
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertMatchesReferenceForBinds(foldedPlusThrowingSql, foldedPlusThrowingRef,
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setInt(2, 1);
                    },
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, Numbers.INT_NULL);
                        s.setInt(2, 1);
                    }
            );

            execute("CREATE TABLE pfx0 (id INT, c INT)");
            execute("INSERT INTO pfx0 VALUES (1, 2)");
            execute("CREATE TABLE pfx0_empty (id INT, c INT)");
            execute("CREATE TABLE pfx1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO pfx1 VALUES (NULL, '2024-01-05T00:00:00.000000Z')");
            execute("CREATE TABLE pfx2 (id INT)");
            execute("INSERT INTO pfx2 VALUES (1)");
            execute("CREATE TABLE pfx3 (id INT)");
            execute("CREATE TABLE pfx4 (id INT)");
            final String prefixThrowTrailingSql = """
                    SELECT pfx0.id, pfx2.id, pfx1.id, pfx3.id
                    FROM pfx0
                    RIGHT JOIN pfx2 ON pfx2.id = pfx0.id
                    INNER JOIN pfx1 ON pfx1.id = pfx0.id
                    FULL JOIN pfx3 ON pfx3.id = pfx2.id
                    WHERE dateadd($1, $2, pfx1.ts) >= '2024-01-01'::TIMESTAMP AND pfx0.c = $3
                    """;
            final String prefixThrowTrailingRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT pfx0.id, pfx0.c, pfx2.id AS id1, pfx1.id AS id2, pfx1.ts, pfx3.id AS id3
                        FROM pfx0
                        RIGHT JOIN pfx2 ON pfx2.id = pfx0.id
                        INNER JOIN pfx1 ON pfx1.id = pfx0.id
                        FULL JOIN pfx3 ON pfx3.id = pfx2.id
                        LIMIT 1_000_000_000
                    ) WHERE dateadd($1, $2, ts) >= '2024-01-01'::TIMESTAMP AND c = $3
                    """;
            assertMatchesReferenceForBinds(prefixThrowTrailingSql, prefixThrowTrailingRef,
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, Numbers.INT_NULL);
                        s.setInt(2, 1);
                    },
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setInt(2, 1);
                    }
            );

            final String prefixThrowTwoWrappersSql = """
                    SELECT pfx0.id, pfx2.id, pfx1.id, pfx3.id, pfx4.id
                    FROM pfx0
                    RIGHT JOIN pfx2 ON pfx2.id = pfx0.id
                    INNER JOIN pfx1 ON pfx1.id = pfx0.id
                    FULL JOIN pfx3 ON pfx3.id = pfx2.id
                    FULL JOIN pfx4 ON pfx4.id = pfx2.id
                    WHERE dateadd($1, $2, pfx1.ts) >= '2024-01-01'::TIMESTAMP AND pfx0.c = $3
                    """;
            final String prefixThrowTwoWrappersRef = """
                    SELECT id, id1, id2, id3, id4 FROM (
                        SELECT pfx0.id, pfx0.c, pfx2.id AS id1, pfx1.id AS id2, pfx1.ts, pfx3.id AS id3, pfx4.id AS id4
                        FROM pfx0
                        RIGHT JOIN pfx2 ON pfx2.id = pfx0.id
                        INNER JOIN pfx1 ON pfx1.id = pfx0.id
                        FULL JOIN pfx3 ON pfx3.id = pfx2.id
                        FULL JOIN pfx4 ON pfx4.id = pfx2.id
                        LIMIT 1_000_000_000
                    ) WHERE dateadd($1, $2, ts) >= '2024-01-01'::TIMESTAMP AND c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertMatchesReferenceForBinds(prefixThrowTwoWrappersSql, prefixThrowTwoWrappersRef,
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, Numbers.INT_NULL);
                        s.setInt(2, 1);
                    },
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setInt(2, 1);
                    }
            );

            final String prefixThrowEmptySql = prefixThrowTwoWrappersSql.replace("pfx0", "pfx0_empty");
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(prefixThrowEmptySql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                assertReturnsNoRowsAsInnerJoin(factory, prefixThrowEmptySql);
            }

            execute("CREATE TABLE ce4 (id INT)");
            final String stackedPrunedThrowSql = """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id, ce4.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id > ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    FULL JOIN ce4 ON ce4.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(stackedPrunedThrowSql)) {

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                assertReturnsNoRowsAsInnerJoin(factory, stackedPrunedThrowSql);
            }

            execute("CREATE TABLE ce0_ts (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String twoThrowingGuardsDateaddSql = """
                    SELECT ce0_ts.id, ce1.id, ce2.id, ce3.id
                    FROM ce0_ts
                    INNER JOIN ce1 ON ce1.id = ce0_ts.id
                    RIGHT JOIN ce2 ON ce2.id = ce0_ts.id
                    FULL JOIN ce3 ON ce3.id = ce0_ts.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0_ts.ts >= $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setStr(2, "2024-01-01");
            try (RecordCursorFactory factory = select(twoThrowingGuardsDateaddSql)) {

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "2024-01-01");
                assertReturnsNoRowsAsInnerJoin(factory, twoThrowingGuardsDateaddSql);
            }

            final String twoThrowingGuardsTsSql = """
                    SELECT ce0_ts.id, ce1.id, ce2.id, ce3.id
                    FROM ce0_ts
                    INNER JOIN ce1 ON ce1.id = ce0_ts.id
                    RIGHT JOIN ce2 ON ce2.id = ce0_ts.id
                    FULL JOIN ce3 ON ce3.id = ce0_ts.id
                    WHERE ce1.ts >= $1 AND ce0_ts.ts >= $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01");
            bindVariableService.setStr(1, "2024-01-01");
            try (RecordCursorFactory factory = select(twoThrowingGuardsTsSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-a-timestamp");
                bindVariableService.setStr(1, "2024-01-01");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String straddlingMultiConjunctSql = """
                    SELECT ce0_ts.id, ce1.id, ce2.id, ce3.id
                    FROM ce0_ts
                    INNER JOIN ce1 ON ce1.id = ce0_ts.id
                    RIGHT JOIN ce2 ON ce2.id = ce0_ts.id
                    FULL JOIN ce3 ON ce3.id = ce0_ts.id
                    WHERE (dateadd($1, $2, ce0_ts.ts) >= '2024-01-01'::TIMESTAMP OR ce0_ts.ts IS NULL)
                      AND dateadd($3, $4, ce1.ts) >= '2024-01-01'::TIMESTAMP
                      AND ce0_ts.id = $5
                      AND ce1.v = $6
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setChar(2, 'd');
            bindVariableService.setInt(3, 1);
            bindVariableService.setInt(4, 1);
            bindVariableService.setInt(5, 1);
            try (RecordCursorFactory factory = select(straddlingMultiConjunctSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setChar(2, 'd');
                bindVariableService.setInt(3, Numbers.INT_NULL);
                bindVariableService.setInt(4, 1);
                bindVariableService.setInt(5, 1);
                assertReturnsNoRowsAsInnerJoin(factory, straddlingMultiConjunctSql);
            }

            execute("CREATE TABLE pfx1s (id INT, s VARCHAR)");
            final String trailingPrunedNonThrowingSql = """
                    SELECT pfx0.id, pfx2.id, pfx1s.id, pfx3.id
                    FROM pfx0
                    RIGHT JOIN pfx2 ON pfx2.id = pfx0.id
                    INNER JOIN pfx1s ON pfx1s.id = pfx0.id
                    FULL JOIN pfx3 ON pfx3.id = pfx2.id
                    WHERE pfx0.c = $1 AND lower(pfx1s.s) = $2
                    """;
            final String trailingPrunedNonThrowingRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT pfx0.id, pfx0.c, pfx2.id AS id1, pfx1s.id AS id2, pfx1s.s, pfx3.id AS id3
                        FROM pfx0
                        RIGHT JOIN pfx2 ON pfx2.id = pfx0.id
                        INNER JOIN pfx1s ON pfx1s.id = pfx0.id
                        FULL JOIN pfx3 ON pfx3.id = pfx2.id
                        LIMIT 1_000_000_000
                    ) WHERE c = $1 AND lower(s) = $2
                    """;
            assertMatchesReferenceForBinds(trailingPrunedNonThrowingSql, trailingPrunedNonThrowingRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, "a");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    }
            );

            final String uncondPlusPrunedArraySql = """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id > ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE ((ce0.c = $1 AND false) OR false)
                      AND (ce1.s = $2 OR array_position(ARRAY[1.0, 2.0], ce1.id::double) > 0)
                    """;
            final String uncondPlusPrunedArrayRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT ce0.id, ce0.c, ce1.id AS id1, ce1.s, ce2.id AS id2, ce3.id AS id3
                        FROM ce0
                        INNER JOIN ce1 ON ce1.id > ce0.id
                        RIGHT JOIN ce2 ON ce2.id = ce0.id
                        FULL JOIN ce3 ON ce3.id = ce0.id
                        LIMIT 1_000_000_000
                    ) WHERE ((c = $1 AND false) OR false)
                      AND (s = $2 OR array_position(ARRAY[1.0, 2.0], id1::double) > 0)
                    """;
            assertMatchesReferenceForBinds(uncondPlusPrunedArraySql, uncondPlusPrunedArrayRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, "a");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    }
            );

            final String badTsSql = """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE ce1.ts >= $1 AND ce0.c = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory factory = select(badTsSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-a-timestamp");
                bindVariableService.setInt(1, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String badIntSql = """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE ce1.v = $1 AND ce0.c = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "1");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory factory = select(badIntSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-an-int");
                bindVariableService.setInt(1, 1);
                assertReturnsNoRowsAsInnerJoin(factory, badIntSql);
            }

            final String prunedNonThrowingSql = """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE lower(ce1.s) = $1 AND ce0.c = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            bindVariableService.setInt(1, 1);
            final String foldedTruePlusRegexSql = """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id = ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE ((ce1.id > 0 AND false) OR true) AND ce1.s ~ $1 AND ce0.c = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory factory = select(foldedTruePlusRegexSql)) {

                bindVariableService.clear();
                bindVariableService.setStr(0, "[");
                bindVariableService.setInt(1, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected SqlException");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Unclosed character class");
                }
            }
        });
    }

    @Test
    public void testFailingConjunctsWithConstantFalseJoinAndNestedLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE v1_t0 (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE v1_t0b (bid INT)");
            execute("CREATE TABLE v1_t1 (id INT)");
            execute("INSERT INTO v1_t1 VALUES (1)");
            execute("CREATE TABLE v1_t2 (id INT, c INT)");
            execute("INSERT INTO v1_t2 VALUES (1, 1)");
            execute("CREATE TABLE v1_t3 (id INT)");
            execute("INSERT INTO v1_t3 VALUES (99)");
            execute("CREATE TABLE v1_t4 (id INT)");
            execute("INSERT INTO v1_t4 VALUES (99)");

            final String[] constFalseThrowDateadd = {
                    """
                    SELECT v1_t0.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM v1_t0
                    RIGHT JOIN v1_t1 ON v1_t1.id = v1_t0.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE dateadd($1, $2, v1_t0.ts) >= '2024-01-01'::TIMESTAMP AND v1_t2.c = $3
                    """,
                    """
                    SELECT v1_t0.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM v1_t0b
                    INNER JOIN v1_t0 ON v1_t0.id > v1_t0b.bid
                    RIGHT JOIN v1_t1 ON v1_t1.id = v1_t0.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE dateadd($1, $2, v1_t0.ts) >= '2024-01-01'::TIMESTAMP AND v1_t2.c = $3
                    """,
                    """
                    SELECT sub.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM (SELECT * FROM v1_t0 a JOIN v1_t0b b ON b.bid = a.id) sub
                    RIGHT JOIN v1_t1 ON v1_t1.id = sub.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE dateadd($1, $2, sub.ts) >= '2024-01-01'::TIMESTAMP AND v1_t2.c = $3
                    """,
                    """
                    SELECT sub.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM v1_t0b outer_b
                    INNER JOIN (SELECT * FROM v1_t0 a JOIN v1_t0b b ON b.bid = a.id) sub ON sub.id > outer_b.bid
                    RIGHT JOIN v1_t1 ON v1_t1.id = sub.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE dateadd($1, $2, sub.ts) >= '2024-01-01'::TIMESTAMP AND v1_t2.c = $3
                    """,
            };
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertQuery(constFalseThrowDateadd[0])
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $3, v1_t2.c = $3)")
                    .assertsPlanContaining("(v1_t2.c=$2::int unless null=$2::int)");
            for (String sql : constFalseThrowDateadd) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setInt(2, 1);
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertEquals(sql, 0, countFactoryRows(factory));

                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, Numbers.INT_NULL);
                    bindVariableService.setInt(2, 1);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("Expected CairoException on NULL stride for: " + sql);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                    }
                }
            }

            final String constFalseBadTsSql = """
                    SELECT v1_t0.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM v1_t0
                    RIGHT JOIN v1_t1 ON v1_t1.id = v1_t0.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE v1_t0.ts >= $1 AND v1_t2.c = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory factory = select(constFalseBadTsSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-a-timestamp");
                bindVariableService.setInt(1, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String constFalseReversedSql = """
                    SELECT v1_t0.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM v1_t0
                    RIGHT JOIN v1_t1 ON v1_t1.id = v1_t0.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE v1_t2.c = $3 AND dateadd($1, $2, v1_t0.ts) >= '2024-01-01'::TIMESTAMP
                    """;
            final String constFalseReversedRef = """
                    SELECT id, id1, id2, id3, id4 FROM (
                        SELECT v1_t0.id, v1_t0.ts, v1_t1.id AS id1, v1_t2.id AS id2, v1_t2.c, v1_t3.id AS id3, v1_t4.id AS id4
                        FROM v1_t0
                        RIGHT JOIN v1_t1 ON v1_t1.id = v1_t0.id AND 1 = 0
                        INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                        RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                        FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                        LIMIT 1_000_000_000
                    ) WHERE c = $3 AND dateadd($1, $2, ts) >= '2024-01-01'::TIMESTAMP
                    """;
            assertMatchesReferenceForBinds(constFalseReversedSql, constFalseReversedRef,
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, Numbers.INT_NULL);
                        s.setInt(2, 1);
                    },
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setInt(2, 1);
                    }
            );

            execute("CREATE TABLE v2_p0 (id INT, c INT, ts TIMESTAMP)");
            execute("INSERT INTO v2_p0 VALUES (1, 2, '2024-01-05T00:00:00.000000Z')");
            execute("CREATE TABLE v2_p0_empty (id INT, c INT, ts TIMESTAMP)");
            execute("CREATE TABLE v2_p1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO v2_p1 VALUES (NULL, '2024-01-05T00:00:00.000000Z')");
            execute("CREATE TABLE v2_p2 (id INT)");
            execute("INSERT INTO v2_p2 VALUES (1)");
            execute("CREATE TABLE v2_p3 (id INT, s VARCHAR)");
            execute("INSERT INTO v2_p3 VALUES (NULL, 'not-a-timestamp')");
            execute("CREATE TABLE v2_p4 (id INT)");

            final String normalOrderNoThrowSql = """
                    SELECT v2_p0.id, v2_p2.id, v2_p3.id, v2_p4.id
                    FROM v2_p0
                    RIGHT JOIN v2_p2 ON v2_p2.id = v2_p0.id
                    INNER JOIN v2_p3 ON v2_p3.id = v2_p0.id AND v2_p0.ts <= v2_p3.s
                    INNER JOIN v2_p1 ON v2_p1.id = v2_p0.id
                    FULL JOIN v2_p4 ON v2_p4.id = v2_p0.id
                    WHERE v2_p0.c = $2 AND v2_p1.ts >= $1
                    """;
            final String normalOrderNoThrowRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT v2_p0.id, v2_p0.c, v2_p2.id AS id1, v2_p3.id AS id2, v2_p1.ts, v2_p4.id AS id3
                        FROM v2_p0
                        RIGHT JOIN v2_p2 ON v2_p2.id = v2_p0.id
                        INNER JOIN v2_p3 ON v2_p3.id = v2_p0.id AND v2_p0.ts <= v2_p3.s
                        INNER JOIN v2_p1 ON v2_p1.id = v2_p0.id
                        FULL JOIN v2_p4 ON v2_p4.id = v2_p0.id
                        LIMIT 1_000_000_000
                    ) WHERE c = $2 AND ts >= $1
                    """;
            assertMatchesReferenceForBinds(normalOrderNoThrowSql, normalOrderNoThrowRef,
                    s -> {
                        s.setStr(0, "2024-01-01");
                        s.setInt(1, 1);
                    }
            );
            assertFailsAsInnerJoin(normalOrderNoThrowSql, "inconvertible value: `not-a-timestamp`", s -> {
                s.setStr(0, "not-a-timestamp");
                s.setInt(1, 1);
            });

            execute("CREATE TABLE v2_f0 (id INT, c INT)");
            execute("CREATE TABLE v2_f1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE v2_f2 (id INT)");
            execute("INSERT INTO v2_f2 SELECT x::int FROM long_sequence(100)");
            execute("CREATE TABLE v2_f3 (id INT)");
            execute("INSERT INTO v2_f3 SELECT NULL::int FROM long_sequence(100)");
            execute("CREATE TABLE v2_f4 (id INT)");
            final String normalOrderFanoutSql = """
                    SELECT v2_f0.id, v2_f2.id, v2_f3.id, v2_f4.id
                    FROM v2_f0
                    RIGHT JOIN v2_f2 ON v2_f2.id = v2_f0.id
                    INNER JOIN v2_f3 ON v2_f3.id = v2_f0.id
                    INNER JOIN v2_f1 ON v2_f1.id = v2_f0.id
                    FULL JOIN v2_f4 ON v2_f4.id = v2_f0.id
                    WHERE v2_f0.c = $3 AND dateadd($1, $2, v2_f1.ts) >= '2024-01-01'::TIMESTAMP
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(normalOrderFanoutSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                final CountingSqlExecutionCircuitBreaker breaker =
                        new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                    int rows = 0;
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            rows++;
                        }
                    }
                    Assert.assertEquals(0, rows);
                }
                Assert.assertTrue("Expected linear checks (< 3_000), got " + breaker.getCheckCount(),
                        breaker.getCheckCount() < 3_000);
            }

            final String reversedOrderDisableScanSql = """
                    SELECT v2_p0.id, v2_p2.id, v2_p3.id, v2_p4.id
                    FROM v2_p0
                    RIGHT JOIN v2_p2 ON v2_p2.id = v2_p0.id
                    INNER JOIN v2_p3 ON v2_p3.id = v2_p0.id AND v2_p0.ts <= v2_p3.s
                    INNER JOIN v2_p1 ON v2_p1.id = v2_p0.id
                    FULL JOIN v2_p4 ON v2_p4.id = v2_p0.id
                    WHERE dateadd($1, $2, v2_p1.ts) >= '2024-01-01'::TIMESTAMP AND v2_p0.c = $3
                    """;
            final String reversedOrderDisableScanRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT v2_p0.id, v2_p0.c, v2_p2.id AS id1, v2_p3.id AS id2, v2_p1.ts, v2_p4.id AS id3
                        FROM v2_p0
                        RIGHT JOIN v2_p2 ON v2_p2.id = v2_p0.id
                        INNER JOIN v2_p3 ON v2_p3.id = v2_p0.id AND v2_p0.ts <= v2_p3.s
                        INNER JOIN v2_p1 ON v2_p1.id = v2_p0.id
                        FULL JOIN v2_p4 ON v2_p4.id = v2_p0.id
                        LIMIT 1_000_000_000
                    ) WHERE dateadd($1, $2, ts) >= '2024-01-01'::TIMESTAMP AND c = $3
                    """;
            assertMatchesReferenceForBinds(reversedOrderDisableScanSql, reversedOrderDisableScanRef,
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setInt(2, 999);
                    },
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, Numbers.INT_NULL);
                        s.setInt(2, 999);
                    }
            );

            final String nonConstFoldedProbeSql = """
                    SELECT v2_p0.id, v2_p2.id, v2_p1.id, v2_p4.id
                    FROM v2_p0
                    RIGHT JOIN v2_p2 ON v2_p2.id = v2_p0.id
                    INNER JOIN v2_p1 ON v2_p1.id = v2_p0.id
                    FULL JOIN v2_p4 ON v2_p4.id = v2_p2.id
                    WHERE dateadd($1, $2, v2_p1.ts) >= '2024-01-01'::TIMESTAMP
                      AND ((v2_p0.c = $3 AND v2_p0.id = 1) OR false)
                    """;
            final String nonConstFoldedProbeRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT v2_p0.id, v2_p0.c, v2_p2.id AS id1, v2_p1.id AS id2, v2_p1.ts, v2_p4.id AS id3
                        FROM v2_p0
                        RIGHT JOIN v2_p2 ON v2_p2.id = v2_p0.id
                        INNER JOIN v2_p1 ON v2_p1.id = v2_p0.id
                        FULL JOIN v2_p4 ON v2_p4.id = v2_p2.id
                        LIMIT 1_000_000_000
                    ) WHERE dateadd($1, $2, ts) >= '2024-01-01'::TIMESTAMP
                      AND ((c = $3 AND id = 1) OR false)
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertQuery(nonConstFoldedProbeSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(", "Conditional Filter")
                    .assertsPlanNotContaining(" unless ", "Conditional Filter");
            assertMatchesReferenceForBinds(nonConstFoldedProbeSql, nonConstFoldedProbeRef,
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setInt(2, 1);
                    }
            );
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, Numbers.INT_NULL);
            bindVariableService.setInt(2, 1);
            // the joins keep no row, so the query as written evaluates the WHERE on none, and the FULL JOIN that the
            // WHERE reduces keeps dateadd(), which may fail, above the join
            assertQuery(nonConstFoldedProbeSql).noLeakCheck().noRandomAccess().returns("id\tid1\tid2\tid3\n");
            assertQuery(nonConstFoldedProbeSql.replace("RIGHT JOIN", "INNER JOIN")).noLeakCheck().noRandomAccess().returns("id\tid1\tid2\tid3\n");
            final String nonConstFoldedProbeEmptySql = nonConstFoldedProbeSql.replace("v2_p0", "v2_p0_empty");
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(nonConstFoldedProbeEmptySql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                // v2_p0.c = $3 drops the row that v2_p1 joins with the NULL of v2_p0, so the WHERE reduces the RIGHT
                // JOIN to INNER, which joins no row, and dateadd(), which may fail, stays above the FULL JOIN
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertFalse(cursor.hasNext());
                }
            }

            execute("CREATE TABLE v3_t0 (id INT, c INT)");
            execute("CREATE TABLE v3_t1 (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE v3_t2 (id INT)");
            execute("INSERT INTO v3_t2 VALUES (1)");
            execute("CREATE TABLE v3_t3 (id INT)");
            execute("INSERT INTO v3_t3 VALUES (1)");

            final String nestedLimitThrowSql = """
                    SELECT v3_t1.ts, v3_t1.v, v3_t1.id, v3_t0.id, v3_t2.id, v3_t3.id
                    FROM v3_t1
                    INNER JOIN v3_t0 ON v3_t0.id = v3_t1.id
                    RIGHT JOIN v3_t2 ON v3_t2.id = v3_t0.id
                    FULL JOIN v3_t3 ON v3_t3.id = v3_t0.id
                    WHERE dateadd($1, $2, v3_t1.ts) >= '2024-01-01'::TIMESTAMP AND v3_t0.c = $3
                    ORDER BY ts, v
                    LIMIT -(CASE WHEN NOT (SELECT count(*) = 0 FROM v3_t2 a CROSS JOIN v3_t3 b) THEN 10 ELSE 10 END)
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertQuery(nestedLimitThrowSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Top K")
                    .assertsPlanContaining(" unless ", "Encode sort lo:");
            try (RecordCursorFactory factory = select(nestedLimitThrowSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            final String nestedLimitGuardSql = """
                    SELECT v3_t1.ts, v3_t1.v, v3_t1.id, v3_t2.id, v3_t3.id
                    FROM v3_t1
                    RIGHT JOIN v3_t2 ON v3_t2.id = v3_t1.id
                    FULL JOIN v3_t3 ON v3_t3.id = v3_t1.id
                    WHERE v3_t1.v = $1
                    ORDER BY ts, v
                    LIMIT -(CASE WHEN NOT (SELECT count(*) = 0 FROM v3_t2 a CROSS JOIN v3_t3 b) THEN 10 ELSE 10 END)
                    """;
            final String nestedLimitGuardRef = """
                    SELECT ts, v, id, id1, id2 FROM (
                        SELECT v3_t1.ts, v3_t1.v, v3_t1.id, v3_t2.id AS id1, v3_t3.id AS id2
                        FROM v3_t1
                        RIGHT JOIN v3_t2 ON v3_t2.id = v3_t1.id
                        FULL JOIN v3_t3 ON v3_t3.id = v3_t1.id
                        LIMIT 1_000_000_000
                    ) WHERE v = $1
                    ORDER BY ts, v
                    LIMIT -10
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(nestedLimitGuardSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Top K")
                    .assertsPlanContaining(" unless ", "Encode sort lo:");
            assertMatchesReferenceForBinds(nestedLimitGuardSql, nestedLimitGuardRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            execute("CREATE TABLE v3_s (id INT, s VARCHAR)");
            execute("INSERT INTO v3_s VALUES (1, 'Alpha'), (2, NULL)");
            final String prunedFoldedTrueSql = """
                    SELECT v3_s.id, v3_t2.id, v3_t3.id
                    FROM v3_s
                    RIGHT JOIN v3_t2 ON v3_t2.id > v3_s.id
                    FULL JOIN v3_t3 ON v3_t3.id = v3_s.id
                    WHERE (v3_s.s = $1 OR true)
                    ORDER BY v3_s.id, v3_t2.id, v3_t3.id
                    """;
            final String prunedFoldedTrueRef = """
                    SELECT id, id1, id2 FROM (
                        SELECT v3_s.id, v3_s.s, v3_t2.id AS id1, v3_t3.id AS id2
                        FROM v3_s
                        RIGHT JOIN v3_t2 ON v3_t2.id > v3_s.id
                        FULL JOIN v3_t3 ON v3_t3.id = v3_s.id
                        LIMIT 1_000_000_000
                    ) WHERE (s = $1 OR true)
                    ORDER BY id, id1, id2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "Alpha");
            assertQuery(prunedFoldedTrueSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            assertMatchesReferenceForBinds(prunedFoldedTrueSql, prunedFoldedTrueRef,
                    s -> s.setStr(0, "Alpha"),
                    s -> s.setStr(0, null)
            );

            final String rollbackThrowingOnlySql = """
                    SELECT v1_t0.id, v1_t1.id, v3_s.id, v1_t3.id, v1_t4.id
                    FROM v1_t0
                    RIGHT JOIN v1_t1 ON v1_t1.id = v1_t0.id AND 1 = 0
                    INNER JOIN v3_s ON v3_s.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id > v3_s.id
                    FULL JOIN v1_t4 ON v1_t4.id = v3_s.id
                    WHERE dateadd($1, $2, v1_t0.ts) >= '2024-01-01'::TIMESTAMP
                      AND (v3_s.s = $3 OR true)
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setStr(2, "Alpha");
            assertQuery(rollbackThrowingOnlySql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(rollbackThrowingOnlySql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "Alpha");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }
        });
    }

    @Test
    public void testFailingConjunctsOverEmptyInputAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g0 (id INT, a INT, v INT, ts TIMESTAMP, s STRING)");
            execute("INSERT INTO g0 VALUES (1, 1, 1, '2024-01-02T00:00:00.000000Z', 'abc')");
            execute("CREATE TABLE g0_ts (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO g0_ts VALUES (1, 1, '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE g0_empty (id INT, a INT, v INT, ts TIMESTAMP, s STRING)");
            execute("CREATE TABLE g0_ts_empty (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE g1 (id INT, v INT, ts TIMESTAMP, s STRING)");
            execute("INSERT INTO g1 VALUES (1, 1, '2024-01-02T00:00:00.000000Z', '1.00'), (2, 2, '2024-01-02T00:00:00.000000Z', 'bad')");
            execute("CREATE TABLE g2 (id INT)");
            execute("CREATE TABLE g_extra (id INT, c INT)");
            execute("INSERT INTO g_extra VALUES (1, 1), (2, 1)");
            execute("CREATE TABLE g3 (id INT)");

            final String[] p1aDateaddQueries = {
                    """
                    SELECT g0_empty.id, g1.id, g2.id FROM g0_empty
                    RIGHT JOIN g1 ON g1.id = g0_empty.id
                    FULL JOIN g2 ON g2.id = g0_empty.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP AND g0_empty.v = $3
                    """,
                    """
                    SELECT g0_empty.id, g1.id, g2.id FROM g0_empty
                    RIGHT JOIN g1 ON g1.id = g0_empty.id
                    FULL JOIN g2 ON g2.id = g0_empty.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP AND g0_empty.ts >= $3
                    """,
                    """
                    SELECT g0_empty.id, g1.id, g2.id FROM g0_empty
                    RIGHT JOIN g1 ON g1.id = g0_empty.id
                    FULL JOIN g2 ON g2.id = g0_empty.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP AND (g0_empty.s ~ $3 OR $3 IS NULL)
                    """,
                    """
                    SELECT g0_empty.id, g1.id, g2.id FROM g0_empty
                    RIGHT JOIN g1 ON g1.id = g0_empty.id
                    FULL JOIN g2 ON g2.id = g0_empty.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP AND g0_empty.s ILIKE $3
                    """,
                    """
                    SELECT g0_empty.id, g1.id, g2.id FROM g0_empty
                    RIGHT JOIN g1 ON g1.id > g0_empty.id
                    RIGHT JOIN g1 g1b ON g1b.id = g1.id
                    FULL JOIN g2 ON g2.id = g0_empty.id
                    WHERE dateadd($1, $2, g1b.ts) >= '2024-01-01'::TIMESTAMP AND g0_empty.v = $3
                    """,
            };
            final String[] p1aCompileStrBinds = {"1", "2024-01-01", "a", "abc%", "1"};
            for (int q = 0; q < p1aDateaddQueries.length; q++) {
                final String sql = p1aDateaddQueries[q];
                final String bind3 = p1aCompileStrBinds[q];
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setStr(2, bind3);
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("dateadd(")
                        .assertsPlanContaining("dateadd(");
                try (RecordCursorFactory factory = select(sql)) {
                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, Numbers.INT_NULL);
                    bindVariableService.setStr(2, bind3);
                    if (!sql.contains("g0_empty.s ~")) {
                        Assert.assertEquals(0, countFactoryRows(factory));
                    } else {
                        try {
                            countFactoryRows(factory);
                            Assert.fail("Expected CairoException for: " + sql);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                        }
                    }
                }
            }

            final String p1aDecimalSql = """
                    SELECT g0.id, g1.id, g2.id FROM g0
                    RIGHT JOIN g1 ON g1.id = g0.id
                    FULL JOIN g2 ON g2.id = g0.id
                    WHERE (cast(g1.s as decimal(10, 2)) = 1.00m OR $1 = 0) AND g0.v = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "1");
            assertQuery(p1aDecimalSql).noLeakCheck().noRandomAccess().returns("""
                    id\tid1\tid2
                    1\t1\tnull
                    """);

            final String p2DateaddSql = """
                    SELECT g0_ts_empty.id, g1.id, g2.id FROM g0_ts_empty
                    RIGHT JOIN g1 ON g1.id = g0_ts_empty.id
                    FULL JOIN g2 ON g2.id = g0_ts_empty.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP AND g0_ts_empty.ts >= $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setStr(2, "2024-01-01");
            assertQuery(p2DateaddSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null::TIMESTAMP >= timestamp_text_ceil($3, TIMESTAMP), g0_ts_empty.ts >= timestamp_text_ceil($3, TIMESTAMP))")
                    .assertsPlanContaining("(g0_ts_empty.ts>=$2::string unless null>=$2::string)");
            try (RecordCursorFactory factory = select(p2DateaddSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "2024-01-01");
                assertReturnsNoRowsAsInnerJoin(factory, p2DateaddSql);
            }

            final String p2WithLaterActivatorSql = """
                    SELECT g0_ts_empty.id, g1.id, g_extra.id, g2.id, g3.id
                    FROM g0_ts_empty
                    RIGHT JOIN g1 ON g1.id = g0_ts_empty.id
                    INNER JOIN g_extra ON g_extra.id = g1.id
                    FULL JOIN g2 ON g2.id = g0_ts_empty.id
                    FULL JOIN g3 ON g3.id = g0_ts_empty.id
                    WHERE (cast(g1.s as decimal(10, 2)) = 1.00m OR $1 = 0) AND g0_ts_empty.ts >= $2 AND g_extra.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "2024-01-01");
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(p2WithLaterActivatorSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 0);
                bindVariableService.setStr(1, "not-a-timestamp");
                bindVariableService.setInt(2, 99);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }

                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setStr(1, "2024-01-01");
                bindVariableService.setInt(2, Numbers.INT_NULL);
                assertReturnsNoRowsAsInnerJoin(factory, p2WithLaterActivatorSql);
            }

            final String laterOnThrowingWithActivatorSql = """
                    SELECT g0.id, g_extra.id, g1.id, g3.id
                    FROM g0
                    INNER JOIN g_extra ON g_extra.id = g0.id
                    RIGHT JOIN g1 ON g1.id = g0.id
                    FULL JOIN g3 ON g3.id = g0.id AND g3.id > g1.v
                    WHERE dateadd($1, $2, g0.ts) >= '2024-01-01'::TIMESTAMP
                      AND g_extra.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 99);
            try (RecordCursorFactory factory = select(laterOnThrowingWithActivatorSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 99);
                assertReturnsNoRowsAsInnerJoin(factory, laterOnThrowingWithActivatorSql);
            }

            final String p3Sql = """
                    SELECT g0_empty.id, g1.id, g2.id FROM g0_empty
                    RIGHT JOIN g1 ON g1.id = g0_empty.id
                    FULL JOIN g2 ON g2.id = g0_empty.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP
                      AND ((g0_empty.a > 0 AND false) OR ($3 = 1))
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertQuery(p3Sql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(p3Sql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 0);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            final String p4ForwardSql = """
                    SELECT g0.id, g1.id, g2.id FROM g0
                    RIGHT JOIN g1 ON g1.id = g0.id
                    FULL JOIN g2 ON g2.id = g0.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP
                      AND g0.a = $3
                      AND g0.v = $4
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            bindVariableService.setStr(3, "1");
            assertQuery(p4ForwardSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter", "guard: null = $4 AND null = $3")
                    .assertsPlanContaining("Conditional Filter guard: (null=$3::string and null=$2::int)");
            try (RecordCursorFactory factory = select(p4ForwardSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "1");
                assertReturnsNoRowsAsInnerJoin(factory, p4ForwardSql);

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 99);
                bindVariableService.setStr(3, "1");
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            final String p4ReversedSql = """
                    SELECT g0.id, g1.id, g2.id FROM g0
                    RIGHT JOIN g1 ON g1.id = g0.id
                    FULL JOIN g2 ON g2.id = g0.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP
                      AND g0.v = $4
                      AND g0.a = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            bindVariableService.setStr(3, "1");
            try (RecordCursorFactory factory = select(p4ReversedSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setInt(2, 99);
                bindVariableService.setStr(3, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "1");
                assertReturnsNoRowsAsInnerJoin(factory, p4ReversedSql);
            }

            final String p4TableQuerySql = """
                    SELECT g0_ts.id, g1.id, g2.id FROM g0_ts
                    RIGHT JOIN g1 ON g1.id = g0_ts.id
                    FULL JOIN g2 ON g2.id = g0_ts.id
                    WHERE dateadd($1, $2, g1.ts) >= '2024-01-01'::TIMESTAMP
                      AND g0_ts.ts >= $3
                      AND g0_ts.v = $4
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setTimestamp(2, 1_704_067_200_000_000L);
            bindVariableService.setStr(3, "1");
            try (RecordCursorFactory factory = select(p4TableQuerySql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setTimestamp(2, Numbers.LONG_NULL);
                bindVariableService.setStr(3, "1");
                assertReturnsNoRowsAsInnerJoin(factory, p4TableQuerySql);
            }

            final String p1bHashSql = """
                    SELECT g0.id, g1.id, g2.id FROM g0
                    RIGHT JOIN g1 ON g1.id = g0.id
                    FULL JOIN g2 ON g2.id = g0.id
                    WHERE g1.v = $1 AND json_extract($2, '$.a') = g0.s
                    """;
            final String bigJson = "{\"a\":\"" + "x".repeat(600_000) + "\"}";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "{\"a\":\"abc\"}");
            assertQuery(p1bHashSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(p1bHashSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 999);
                    bindVariableService.setStr(1, bigJson);
                    Assert.assertEquals(0, countFactoryRows(factory));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }

            execute("CREATE TABLE g1_nl (id INT, v INT)");
            execute("INSERT INTO g1_nl VALUES (2, 2)");
            final String p1bNestedLoopSql = """
                    SELECT g0.id, g1_nl.id, g2.id FROM g0
                    RIGHT JOIN g1_nl ON g1_nl.id > g0.id
                    FULL JOIN g2 ON g2.id > g0.id
                    WHERE g1_nl.v = $1 AND json_extract(coalesce(g0.s, $2), '$.a') = 'match'
                    """;
            final String smallBigJson = "{\"a\":\"" + "x".repeat(8_000) + "\"}";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "{\"a\":\"abc\"}");
            assertQuery(p1bNestedLoopSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(p1bNestedLoopSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4_096L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 999);
                    bindVariableService.setStr(1, smallBigJson);
                    Assert.assertEquals(0, countFactoryRows(factory));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
        });
    }

    @Test
    public void testArraysFoldedConjunctsAndSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pa0 (id INT, c INT)");
            execute("CREATE TABLE pa1 (id INT)");
            execute("INSERT INTO pa1 VALUES (1)");
            execute("CREATE TABLE pa2 (id INT, c INT)");
            execute("INSERT INTO pa2 VALUES (1, 1)");
            execute("CREATE TABLE pa3 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO pa3 VALUES (1, '2024-01-10T00:00:00.000000Z')");
            execute("CREATE TABLE pa4 (id INT)");
            execute("INSERT INTO pa4 VALUES (1)");
            execute("CREATE TABLE pa5 (id INT)");
            execute("INSERT INTO pa5 VALUES (99)");

            final String p6aSql = """
                    SELECT pa0.id, pa1.id, pa2.id, pa3.id, pa4.id, pa5.id
                    FROM pa0
                    RIGHT JOIN pa1 ON pa1.id = pa0.id
                    INNER JOIN pa2 ON pa2.id = pa1.id
                    RIGHT JOIN pa4 ON pa4.id = pa2.id
                    INNER JOIN pa3 ON pa3.id = pa4.id
                    FULL JOIN pa5 ON pa5.id = pa0.id
                    WHERE pa2.c = $1 AND pa0.c = $2 AND dateadd($3, $4, pa3.ts) >= '2024-01-01'::TIMESTAMP
                    """;
            final String p6aRef = """
                    SELECT id, id1, id2, id3, id4, id5 FROM (
                        SELECT pa0.id, pa0.c AS c0, pa1.id AS id1, pa2.id AS id2, pa2.c AS c2,
                               pa3.id AS id3, pa3.ts AS ts3, pa4.id AS id4, pa5.id AS id5
                        FROM pa0
                        RIGHT JOIN pa1 ON pa1.id = pa0.id
                        INNER JOIN pa2 ON pa2.id = pa1.id
                        RIGHT JOIN pa4 ON pa4.id = pa2.id
                        INNER JOIN pa3 ON pa3.id = pa4.id
                        FULL JOIN pa5 ON pa5.id = pa0.id
                        LIMIT 1_000_000_000
                    ) WHERE c2 = $1 AND c0 = $2 AND dateadd($3, $4, ts3) >= '2024-01-01'::TIMESTAMP
                    """;
            assertMatchesReferenceForBinds(p6aSql, p6aRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, Numbers.INT_NULL);
                        s.setChar(2, 'd');
                        s.setInt(3, 1);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 1);
                        s.setChar(2, 'd');
                        s.setInt(3, 1);
                    }
            );

            execute("CREATE TABLE tr0 (id INT, c INT)");
            execute("CREATE TABLE tr1 (id INT)");
            execute("INSERT INTO tr1 VALUES (1)");
            execute("CREATE TABLE tr2 (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tr2 VALUES (1, ARRAY[1.0, 2.0], '2024-01-10T00:00:00.000000Z')");
            execute("CREATE TABLE tr3 (id INT)");
            execute("INSERT INTO tr3 VALUES (1)");

            final String p6bSql = """
                    SELECT tr0.id, tr1.id, tr2.id, tr3.id
                    FROM tr0
                    RIGHT JOIN tr1 ON tr1.id = tr0.id
                    INNER JOIN tr2 ON tr2.id = tr1.id
                    RIGHT JOIN tr3 ON tr3.id = tr0.id
                    WHERE (dateadd($1, $2, tr2.ts) >= '2024-01-01'::TIMESTAMP OR tr2.arr = ARRAY[1.0, 2.0])
                      AND tr0.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertQuery(p6bSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(")
                    .assertsPlanContaining(" unless ");
            try (RecordCursorFactory factory = select(p6bSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            execute("CREATE TABLE pc0 (id INT, c INT, ts TIMESTAMP)");
            execute("CREATE TABLE pc0t (id INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE pc1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO pc1 VALUES (NULL, '2024-01-05T00:00:00.000000Z')");
            execute("CREATE TABLE pc2 (id INT)");
            execute("INSERT INTO pc2 VALUES (1)");
            execute("CREATE TABLE pc4 (id INT)");
            execute("CREATE TABLE pc5 (id INT)");
            execute("INSERT INTO pc5 VALUES (99)");

            final String p6cOverFactorySql = """
                    SELECT sub.id, sub.id2, pc5.id
                    FROM (
                        SELECT pc0.id, pc0.c AS c0, pc2.id AS id2, pc1.id AS id1, pc4.id AS id4
                        FROM pc0
                        RIGHT JOIN pc2 ON pc2.id = pc0.id
                        INNER JOIN pc1 ON pc1.id = pc0.id
                        FULL JOIN pc4 ON pc4.id = pc2.id
                        WHERE dateadd($1, $2, pc1.ts) >= '2024-01-01'::TIMESTAMP
                          AND pc0.c = $3
                    ) sub
                    RIGHT JOIN pc5 ON pc5.id > sub.id2
                    WHERE sub.id2 IS NOT NULL
                      AND ((sub.c0 = $4 AND false) OR false)
                    """;
            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                for (boolean parallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelFilterEnabled(parallel);
                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, 1);
                    bindVariableService.setInt(2, 1);
                    bindVariableService.setInt(3, 1);
                    try (RecordCursorFactory factory = select(p6cOverFactorySql)) {
                        Assert.assertEquals(0, countFactoryRows(factory));

                        bindVariableService.clear();
                        bindVariableService.setChar(0, 'd');
                        bindVariableService.setInt(1, Numbers.INT_NULL);
                        bindVariableService.setInt(2, 1);
                        bindVariableService.setInt(3, 1);
                        assertReturnsNoRowsAsInnerJoin(factory, p6cOverFactorySql);
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
            }

            final String p6cTableQuerySql = """
                    SELECT sub.id, sub.id2, pc5.id
                    FROM (
                        SELECT pc0t.id, pc0t.c AS c0, pc2.id AS id2, pc1.id AS id1, pc4.id AS id4
                        FROM pc0t
                        RIGHT JOIN pc2 ON pc2.id = pc0t.id
                        INNER JOIN pc1 ON pc1.id = pc0t.id
                        FULL JOIN pc4 ON pc4.id = pc2.id
                        WHERE dateadd($1, $2, pc1.ts) >= '2024-01-01'::TIMESTAMP
                          AND pc0t.ts >= $3
                    ) sub
                    RIGHT JOIN pc5 ON pc5.id > sub.id2
                    WHERE sub.id2 IS NOT NULL
                      AND ((sub.c0 = $4 AND false) OR false)
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setTimestamp(2, 1_704_067_200_000_000L);
            bindVariableService.setInt(3, 1);
            try (RecordCursorFactory factory = select(p6cTableQuerySql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setTimestamp(2, 1_704_067_200_000_000L);
                bindVariableService.setInt(3, 1);
                assertReturnsNoRowsAsInnerJoin(factory, p6cTableQuerySql);
            }

            execute("CREATE TABLE d0 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d1 (id INT, a INT, v INT)");
            execute("CREATE TABLE d2 (id INT, a INT, v INT)");
            execute("CREATE TABLE df (id INT, c INT)");
            execute("CREATE TABLE dr (id INT)");
            execute("INSERT INTO dr VALUES (1)");
            execute("CREATE TABLE dfull (id INT)");

            final String p6dSql = """
                    SELECT d0.id, d1.id, d2.id, df.id, dr.id, dfull.id
                    FROM d0
                    INNER JOIN d1 ON d1.id = d0.id
                    INNER JOIN d2 ON d2.id = d1.id
                    INNER JOIN df ON df.id = d2.id
                    RIGHT JOIN dr ON dr.id = d0.id
                    FULL JOIN dfull ON dfull.id = d0.id
                    WHERE dateadd($1, $2, d0.ts) = NULL
                      AND d2.v = $3 AND d2.a = $4
                      AND df.c = $5
                      AND d1.v = $6 AND d1.a = $7
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setStr(2, "1");
            bindVariableService.setInt(3, Numbers.INT_NULL);
            bindVariableService.setInt(4, 1);
            bindVariableService.setStr(5, "1");
            bindVariableService.setInt(6, Numbers.INT_NULL);
            try (RecordCursorFactory factory = select(p6dSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setStr(2, "not-an-int");
                bindVariableService.setInt(3, 1);
                bindVariableService.setInt(4, 1);
                bindVariableService.setStr(5, "1");
                bindVariableService.setInt(6, Numbers.INT_NULL);
                assertReturnsNoRowsAsInnerJoin(factory, p6dSql);
            }

            execute("CREATE TABLE e0 (id INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE e1 (id INT, s STRING)");
            execute("CREATE TABLE e2 (id INT, s STRING)");
            execute("CREATE TABLE er1 (id INT)");
            execute("INSERT INTO er1 VALUES (1)");
            execute("CREATE TABLE er2 (id INT)");
            execute("INSERT INTO er2 VALUES (2)");

            final String p8aSql = """
                    SELECT e0.id, e1.id, e2.id, er1.id, er2.id
                    FROM e0
                    INNER JOIN e1 ON e1.id = e0.id
                    INNER JOIN e2 ON e2.id = e1.id
                    RIGHT JOIN er1 ON er1.id = e0.id
                    FULL JOIN er2 ON er2.id = e0.id
                    WHERE dateadd($1, $2, e0.ts) >= '2024-01-01'::TIMESTAMP
                      AND lower(e1.s) = $3
                      AND lower(e2.s) = $3
                      AND e0.c = $4
                    """;
            final String p8aRef = """
                    SELECT id, id1, id2, id3, id4 FROM (
                        SELECT e0.id, e0.c, e0.ts, e1.id AS id1, e1.s AS s1, e2.id AS id2, e2.s AS s2,
                               er1.id AS id3, er2.id AS id4
                        FROM e0
                        INNER JOIN e1 ON e1.id = e0.id
                        INNER JOIN e2 ON e2.id = e1.id
                        RIGHT JOIN er1 ON er1.id = e0.id
                        FULL JOIN er2 ON er2.id = e0.id
                        LIMIT 1_000_000_000
                    ) WHERE dateadd($1, $2, ts) >= '2024-01-01'::TIMESTAMP
                      AND lower(s1) = $3
                      AND lower(s2) = $3
                      AND c = $4
                    """;
            assertMatchesReferenceForBinds(p8aSql, p8aRef,
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setStr(2, null);
                        s.setInt(3, 1);
                    },
                    s -> {
                        s.setChar(0, 'd');
                        s.setInt(1, 1);
                        s.setStr(2, "abc");
                        s.setInt(3, Numbers.INT_NULL);
                    }
            );

            final String p8cSql = """
                    SELECT e0.id, e1.id, er1.id, er2.id
                    FROM e0
                    INNER JOIN e1 ON e1.id = e0.id
                    RIGHT JOIN er1 ON er1.id = e0.id
                    FULL JOIN er2 ON er2.id = e0.id
                    WHERE ((e0.c = $1 AND false) OR false)
                      AND lower(e1.s) = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "abc");
            assertQuery(p8cSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Empty Scan")
                    .assertsPlanContaining("Empty table");
            try (RecordCursorFactory factory = select(p8cSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            final String p8dSql = """
                    SELECT e0.id, er1.id, e2.id, er2.id
                    FROM e0
                    RIGHT JOIN er1 ON er1.id = e0.id AND 1 = 0
                    INNER JOIN e2 ON e2.id = er1.id
                    RIGHT JOIN er2 ON er2.id > e2.id
                    WHERE dateadd($1, $2, e0.ts) >= '2024-01-01'::TIMESTAMP
                      AND (e2.s = $3 OR true)
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setStr(2, "abc");
            assertQuery(p8dSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(p8dSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "abc");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }
        });
    }

    @Test
    public void testCompoundConjunctsUnderLaterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE la0 (id INT, a INT, b INT, v INT, v2 INT, s STRING)");
            execute("INSERT INTO la0 VALUES (1, 10, 20, 1, 2, 'abc')");
            execute("CREATE TABLE la1 (id INT, k INT, v INT)");
            execute("INSERT INTO la1 VALUES (2, 2, 200)");
            execute("CREATE TABLE la2 (id INT, k INT)");
            execute("CREATE TABLE la_in (id INT, a INT, s STRING)");
            execute("INSERT INTO la_in VALUES (1, 10, 'xyz')");

            final String laterOnThrowBeforeFilterSql = """
                    SELECT la0.id, la1.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id AND la2.k > la0.a
                    WHERE la0.v = $2 AND lower(la0.s) = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "nope");
            bindVariableService.setStr(1, "1");
            assertQuery(laterOnThrowBeforeFilterSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $2, la0.v = $2)")
                    .assertsPlanContaining(" unless null=$1::string)");
            try (RecordCursorFactory factory = select(laterOnThrowBeforeFilterSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setStr(0, "nope");
                bindVariableService.setStr(1, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }

                bindVariableService.clear();
                bindVariableService.setStr(0, null);
                bindVariableService.setStr(1, "1");
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            execute("CREATE TABLE la2_bad (id INT, k STRING)");
            execute("INSERT INTO la2_bad VALUES (2, 'not-an-int')");
            final String laterOnThrowBeforeFilterBadOnSql = """
                    SELECT la0.id, la1.id, la2_bad.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2_bad ON la2_bad.id = la1.id AND (cast(la2_bad.k as decimal(10, 2)) = 1.00m OR la2_bad.id > la0.a)
                    WHERE la0.v = $2 AND lower(la0.s) = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "nope");
            bindVariableService.setStr(1, "1");
            try (RecordCursorFactory factory = select(laterOnThrowBeforeFilterBadOnSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, null);
                bindVariableService.setStr(1, "1");
                assertReturnsNoRowsAsInnerJoin(factory, laterOnThrowBeforeFilterBadOnSql);
            }

            final String laterOnSubquerySql = """
                    SELECT * FROM (
                        SELECT la0.id, la0.v, la0.s, la1.id AS id1, la2.id AS id2
                        FROM la0
                        RIGHT JOIN la1 ON la1.id = la0.id
                        FULL JOIN la2 ON la2.id = la0.id AND la2.k > la0.a
                    ) WHERE lower(s) = $1 AND v = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "nope");
            bindVariableService.setStr(1, "not-an-int");
            try (RecordCursorFactory factory = select(laterOnSubquerySql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            final String laterOnSubqueryThrowFirstSql = """
                    SELECT * FROM (
                        SELECT la0.id, la0.v, la0.s, la1.id AS id1, la2.id AS id2
                        FROM la0
                        RIGHT JOIN la1 ON la1.id = la0.id
                        FULL JOIN la2 ON la2.id = la0.id AND la2.k > la0.a
                    ) WHERE v = $2 AND lower(s) = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "nope");
            bindVariableService.setStr(1, "1");
            assertQuery(laterOnSubqueryThrowFirstSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $2, la0.v = $2)")
                    .assertsPlanContaining(" unless null=$1::string)");
            try (RecordCursorFactory factory = select(laterOnSubqueryThrowFirstSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "nope");
                bindVariableService.setStr(1, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String laterOnPass2Sql = """
                    SELECT la0.id, la_in.id, la1.id, la2.id
                    FROM la_in
                    INNER JOIN la0 ON la0.id = la_in.id
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id AND la2.k > la0.a
                    WHERE la0.v = $2 AND lower(la0.s) = $1 AND la_in.a = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "nope");
            bindVariableService.setStr(1, "1");
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(laterOnPass2Sql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setStr(0, "nope");
                bindVariableService.setStr(1, "not-an-int");
                bindVariableService.setInt(2, 1);
                assertReturnsNoRowsAsInnerJoin(factory, laterOnPass2Sql);
            }

            final String balancedAndSql = """
                    SELECT la0.id, la1.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE ((lower(la0.s) = $1 AND la0.a = $2) AND (la0.b = $3 AND la0.v = $4))
                      AND la1.v = $5
                      AND (la0.a = $2 AND (la0.b = $3 AND la0.v2 = $6))
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "nope");
            bindVariableService.setInt(1, 10);
            bindVariableService.setInt(2, 20);
            bindVariableService.setStr(3, "1");
            bindVariableService.setStr(4, "200");
            bindVariableService.setStr(5, "2");
            try (RecordCursorFactory factory = select(balancedAndSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setStr(0, null);
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "not-an-int");
                bindVariableService.setStr(4, "200");
                bindVariableService.setStr(5, "2");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String unguardedPlusWhereGuardedSql = """
                    SELECT la0.id, la1.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE la0.v = $1 AND la1.v = $2 AND la0.a = $3 AND la0.b = $4 AND la0.v2 = $5
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "1");
            bindVariableService.setStr(1, "200");
            bindVariableService.setInt(2, 10);
            bindVariableService.setInt(3, 20);
            bindVariableService.setStr(4, "2");
            try (RecordCursorFactory factory = select(unguardedPlusWhereGuardedSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setStr(0, "not-an-int");
                bindVariableService.setStr(1, "200");
                bindVariableService.setInt(2, 10);
                bindVariableService.setInt(3, 20);
                bindVariableService.setStr(4, "2");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String twoKeptOneDroppedSql = """
                    SELECT la0.id, la1.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE la1.v = $1 AND lower(la0.s) = $2 AND lower(la0.s) = $3 AND la0.v = $4
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "200");
            bindVariableService.setStr(1, "nope");
            bindVariableService.setStr(2, "nope");
            bindVariableService.setStr(3, "1");
            assertQuery(twoKeptOneDroppedSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(")
                    .assertsPlanContaining(" unless ");
            try (RecordCursorFactory factory = select(twoKeptOneDroppedSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            final String[] allDroppedMultiLeafQueries = {
                    """
                    SELECT la0.id, la1.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE la1.v = $1 AND la0.v = $2 AND la0.v2 = $3
                    """,
                    """
                    SELECT la0.id, la1.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id > la0.id
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE la1.v = $1 AND la0.v = $2 AND la0.v2 = $3
                    """,
            };
            for (String sql : allDroppedMultiLeafQueries) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "200");
                bindVariableService.setStr(1, "1");
                bindVariableService.setStr(2, "2");
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("guarded_filter(")
                        .assertsPlanContaining(" unless ");
                try (RecordCursorFactory factory = select(sql)) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "not-an-int");
                    bindVariableService.setStr(1, "1");
                    bindVariableService.setStr(2, "2");
                    if (sql.contains("la1.id = la0.id")) {
                        assertReturnsNoRowsAsInnerJoin(factory, sql);
                    } else {
                        try {
                            countFactoryRows(factory);
                            Assert.fail("Expected ImplicitCastException for: " + sql);
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                        }
                    }
                }
            }

            final String rtConstPlusPrunedSql = """
                    SELECT la0.id, la1.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE ((la0.a > 0 AND false) OR ($1 = 1)) AND lower(la0.s) = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "nope");
            assertQuery(rtConstPlusPrunedSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(rtConstPlusPrunedSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            final String pass1CompactionSql = """
                    SELECT la0.id, la_in.id, la1.id, la2.id
                    FROM la0
                    INNER JOIN la_in ON la_in.id = la0.id
                    RIGHT JOIN la1 ON la1.id = la0.id
                    FULL JOIN la2 ON la2.id = la0.id AND la2.k > la0.a
                    WHERE la_in.a = $2 AND lower(la0.s) = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "nope");
            bindVariableService.setStr(1, "10");
            assertQuery(pass1CompactionSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(")
                    .assertsPlanContaining(" unless ");
            try (RecordCursorFactory factory = select(pass1CompactionSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setStr(0, "nope");
                bindVariableService.setStr(1, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String singleLeafRescannedGuardedSql = """
                    SELECT la0.id, la_in.id, la1.id, la2.id
                    FROM la0
                    INNER JOIN la_in ON la_in.id = la0.id
                    RIGHT JOIN la1 ON la1.id > la0.id
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE la1.v = $1 AND la0.v = $2 AND la_in.a = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 200);
            bindVariableService.setStr(1, "1");
            bindVariableService.setInt(2, 99);
            assertQuery(singleLeafRescannedGuardedSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(")
                    .assertsPlanContaining(" unless ");
            try (RecordCursorFactory factory = select(singleLeafRescannedGuardedSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setInt(0, 200);
                bindVariableService.setStr(1, "not-an-int");
                bindVariableService.setInt(2, 99);
                assertReturnsNoRowsAsInnerJoin(factory, singleLeafRescannedGuardedSql);
            }

            execute("CREATE TABLE q0 (id INT, a INT, v INT, ts TIMESTAMP, s STRING)");
            execute("CREATE TABLE q_mid (id INT, c INT)");
            execute("CREATE TABLE q1 (id INT, v INT, ts TIMESTAMP, s STRING)");
            execute("INSERT INTO q1 VALUES (1, 2, '2024-06-01T00:00:00.000000Z', 'bad')");
            execute("CREATE TABLE q2 (id INT)");
            execute("CREATE TABLE q4_tail (id INT, x INT)");
            execute("INSERT INTO q4_tail VALUES (1, 1)");

            final String q1aCastSql = """
                    SELECT q0.id, q_mid.id, q1.id, q2.id
                    FROM q0
                    INNER JOIN q_mid ON q_mid.id = q0.id
                    RIGHT JOIN q1 ON q1.id = q0.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE q1.v = $1 AND q0.v = $2 AND q_mid.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            bindVariableService.setStr(1, "1");
            bindVariableService.setInt(2, 20);
            try (RecordCursorFactory factory = select(q1aCastSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 2);
                bindVariableService.setStr(1, "not-an-int");
                bindVariableService.setInt(2, 20);
                assertReturnsNoRowsAsInnerJoin(factory, q1aCastSql);
            }

            final String q1aDateaddSql = """
                    SELECT q0.id, q_mid.id, q1.id, q2.id
                    FROM q0
                    INNER JOIN q_mid ON q_mid.id = q0.id
                    RIGHT JOIN q1 ON q1.id = q0.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE (q1.id > 0 OR q1.id IS NULL)
                      AND dateadd($1, $2, q0.ts) >= '2024-01-01'::TIMESTAMP
                      AND q_mid.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 999);
            try (RecordCursorFactory factory = select(q1aDateaddSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 999);
                assertReturnsNoRowsAsInnerJoin(factory, q1aDateaddSql);
            }

            final String q1bDirectSql = """
                    SELECT q0.id, q1.id, q2.id
                    FROM q0
                    RIGHT JOIN q1 ON q1.id = q0.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE q1.v = $1 AND q0.v = $2 AND lower(q0.s) = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            bindVariableService.setStr(1, "1");
            bindVariableService.setStr(2, "nope");
            try (RecordCursorFactory factory = select(q1bDirectSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 2);
                bindVariableService.setStr(1, "not-an-int");
                bindVariableService.setStr(2, "nope");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String q1bRescannedSql = """
                    SELECT q0.id, q1.id, q2.id
                    FROM q0
                    RIGHT JOIN q1 ON q1.id > q0.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE dateadd($1, $2, q1.ts) >= '2024-01-01'::TIMESTAMP AND q0.v = $4 AND q0.a = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            bindVariableService.setStr(3, "1");
            try (RecordCursorFactory factory = select(q1bRescannedSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setInt(2, 99);
                bindVariableService.setStr(3, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String[] q2Queries = {
                    """
                    SELECT q0.id, q1.id, q2.id
                    FROM q0
                    RIGHT JOIN q1 ON q1.id = q0.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE dateadd($1, $2, q1.ts) >= '2024-01-01'::TIMESTAMP
                      AND q0.v = $4
                      AND ((q0.a > 0 AND false) OR ($3 = 1))
                    """,
                    """
                    SELECT q0.id, q1.id, q2.id
                    FROM q0
                    RIGHT JOIN q1 ON q1.id > q0.id
                    RIGHT JOIN q1 q1b ON q1b.id = q1.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE dateadd($1, $2, q1b.ts) >= '2024-01-01'::TIMESTAMP
                      AND q0.v = $4
                      AND ((q0.a > 0 AND false) OR ($3 = 1))
                    """,
            };
            for (String q2Sql : q2Queries) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setInt(2, 1);
                bindVariableService.setStr(3, "1");
                assertQuery(q2Sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("guarded_filter(")
                        .assertsPlanContaining(" unless ");
                try (RecordCursorFactory factory = select(q2Sql)) {
                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, Numbers.INT_NULL);
                    bindVariableService.setInt(2, 0);
                    bindVariableService.setStr(3, "1");
                    assertReturnsNoRowsAsInnerJoin(factory, q2Sql);

                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, 1);
                    bindVariableService.setInt(2, 0);
                    bindVariableService.setStr(3, "not-an-int");
                    try {
                        countFactoryRows(factory);
                        Assert.fail("Expected ImplicitCastException");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                    }
                }
            }

            final String q3Sql = """
                    SELECT q0.id, q_mid.id, q1.id, q2.id, q4_tail.id
                    FROM q0
                    INNER JOIN q_mid ON q_mid.id = q0.id
                    RIGHT JOIN q1 ON q1.id = q0.id
                    FULL JOIN q2 ON q2.id = q0.id
                    INNER JOIN q4_tail ON q4_tail.id = coalesce(q1.id, q2.id)
                    WHERE q0.v = $1 AND q_mid.c = $2 AND q4_tail.x = 1
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "1");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory factory = select(q3Sql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-an-int");
                bindVariableService.setInt(1, 99);
                assertReturnsNoRowsAsInnerJoin(factory, q3Sql);
            }

            execute("CREATE TABLE q4_0 (id INT, s STRING)");
            execute("INSERT INTO q4_0 VALUES (1, 'abc')");
            execute("CREATE TABLE q4_1_empty (id INT, s STRING)");
            final String bigJson = "{\"a\":\"" + "x".repeat(600_000) + "\"}";
            final String q4ThrowOnSql = """
                    SELECT q4_0.id, q1.id, q2.id
                    FROM q4_0
                    RIGHT JOIN q1 ON q1.id = q4_0.id AND (cast(q1.s as decimal(10, 2)) = 1.00m OR q4_0.id < 0)
                    FULL JOIN q2 ON q2.id = q4_0.id
                    WHERE json_extract($1, '$.a') = q4_0.s
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "{\"a\":\"abc\"}");
            assertQuery(q4ThrowOnSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(q4ThrowOnSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, bigJson);
                    try {
                        countFactoryRows(factory);
                        Assert.fail("Expected ImplicitCastException");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }

            final String q4EmptyOnSql = """
                    SELECT q4_0.id, q4_1_empty.id, q2.id
                    FROM q4_0
                    RIGHT JOIN q4_1_empty ON q4_1_empty.id = q4_0.id AND q4_1_empty.id > q4_0.id - 1
                    FULL JOIN q2 ON q2.id = q4_0.id
                    WHERE json_extract($1, '$.a') = q4_0.s
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "{\"a\":\"abc\"}");
            assertQuery(q4EmptyOnSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless ");
            try (RecordCursorFactory factory = select(q4EmptyOnSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, bigJson);
                    Assert.assertEquals(0, countFactoryRows(factory));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }

            final String innerBeforeOnGuardNonThrowingSql = """
                    SELECT la0.id, la_in.id, la1.id, la2.id
                    FROM la0
                    INNER JOIN la_in ON la_in.id = la0.id
                    RIGHT JOIN la1 ON la1.id = la0.id AND la1.k > la0.a
                    FULL JOIN la2 ON la2.id = la0.id
                    WHERE la0.a = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            assertQuery(innerBeforeOnGuardNonThrowingSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(")
                    .assertsPlanContaining(" unless ");
            try (RecordCursorFactory factory = select(innerBeforeOnGuardNonThrowingSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            final String trailingLaterOrderSql = """
                    SELECT la0.id, la1.id, la_in.id, la2.id
                    FROM la0
                    RIGHT JOIN la1 ON la1.id = la0.id
                    INNER JOIN la_in ON la_in.id = la1.id
                    RIGHT JOIN la2 ON la2.id = la0.id
                    WHERE la0.a = $1 AND lower(la_in.s) = $2 AND la_in.a = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            bindVariableService.setStr(1, "xyz");
            bindVariableService.setStr(2, "10");
            assertQuery(trailingLaterOrderSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(")
                    .assertsPlanContaining(" unless ");
            try (RecordCursorFactory factory = select(trailingLaterOrderSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            final String guardedThrowPlusConstTrueSql = """
                    SELECT q0.id, q_mid.id, q1.id, q2.id
                    FROM q0
                    INNER JOIN q_mid ON q_mid.id = q0.id
                    RIGHT JOIN q1 ON q1.id = q0.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE q1.v = $1 AND q0.v = $2 AND (q0.a = $3 OR true) AND q_mid.c = $4
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            bindVariableService.setStr(1, "1");
            bindVariableService.setInt(2, 1);
            bindVariableService.setInt(3, 99);
            try (RecordCursorFactory factory = select(guardedThrowPlusConstTrueSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 2);
                bindVariableService.setStr(1, "not-an-int");
                bindVariableService.setInt(2, 1);
                bindVariableService.setInt(3, 99);
                assertReturnsNoRowsAsInnerJoin(factory, guardedThrowPlusConstTrueSql);
            }

            final String constFalseAfterMarkedSql = """
                    SELECT q0.id, q_mid.id, q1.id, q2.id, q4_tail.id
                    FROM q0
                    INNER JOIN q_mid ON q_mid.id = q0.id
                    RIGHT JOIN q1 ON q1.id = q0.id
                    RIGHT JOIN q4_tail ON q4_tail.id = q0.id AND 1 = 0
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE q0.v = $1 AND q_mid.c = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "1");
            bindVariableService.setInt(1, 99);
            try (RecordCursorFactory factory = select(constFalseAfterMarkedSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-an-int");
                bindVariableService.setInt(1, 99);
                assertReturnsNoRowsAsInnerJoin(factory, constFalseAfterMarkedSql);
            }

            execute("CREATE TABLE q_ts_trail (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO q_ts_trail VALUES (1, '2024-06-01T00:00:00.000000Z')");
            final String trailingPrunedGuardSql = """
                    SELECT q0.id, q1.id, q_ts_trail.id, q2.id
                    FROM q0
                    RIGHT JOIN q1 ON q1.id = q0.id
                    INNER JOIN q_ts_trail ON q_ts_trail.id = q1.id
                    FULL JOIN q2 ON q2.id = q0.id
                    WHERE q1.v = $1 AND q_ts_trail.ts >= $2 AND q0.a = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            bindVariableService.setStr(1, "2024-01-01");
            bindVariableService.setInt(2, 99);
            try (RecordCursorFactory factory = select(trailingPrunedGuardSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 2);
                bindVariableService.setStr(1, "not-a-timestamp");
                bindVariableService.setInt(2, 99);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }
        });
    }

    @Test
    public void testConstantFalseJoinsAndRuntimeConstantGates() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT, v INT)");
            execute("INSERT INTO t3 VALUES (0, 10), (1, 20), (NULL, 30), (NULL, 40)");
            execute("CREATE TABLE t_gate (k INT)");
            execute("INSERT INTO t_gate VALUES (0), (1), (2), (3)");

            final String gatedMasterSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    INNER JOIN t_gate g ON g.k = t0.k AND $2 = 1
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String gatedMasterRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        INNER JOIN t_gate g ON g.k = t0.k AND $2 = 1
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            assertMatchesReferenceForBinds(gatedMasterSql, gatedMasterRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 1);
                    }
            );

            final String foldedUncondSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM (SELECT * FROM t0) t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE ((t0.c = $1 AND false) OR false)
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String foldedUncondRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM (SELECT * FROM t0) t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE ((c = $1 AND false) OR false)
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(foldedUncondSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Empty Scan")
                    .assertsPlanContaining("Empty table");
            assertQuery(foldedUncondSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter", "guarded_filter(")
                    .assertsPlanNotContaining("Conditional Filter", " unless ");
            assertMatchesReferenceForBinds(foldedUncondSql, foldedUncondRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            final String foldedTableUncondSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.ts >= $1 AND ((t0.c = $2 AND false) OR false)
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String foldedTableUncondRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t0.ts, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE ts >= $1 AND ((c = $2 AND false) OR false)
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            bindVariableService.setInt(1, 1);
            assertQuery(foldedTableUncondSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Empty Scan")
                    .assertsPlanContaining("Empty table");
            assertQuery(foldedTableUncondSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Conditional Filter", "guarded_filter(")
                    .assertsPlanNotContaining("Conditional Filter", " unless ");
            assertMatchesReferenceForBinds(foldedTableUncondSql, foldedTableUncondRef,
                    s -> {
                        s.setStr(0, "2024-01-05");
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setStr(0, null);
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );

            final String nlRightSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k > t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.ts >= $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String nlRightRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t0.ts, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k > t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE ts >= $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_499_200_000_000L);
            assertQuery(nlRightSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Nested Loop Left Join", "Interval Scan")
                    .assertsPlanContaining(" unless ", "Nested Loop Right Join", "Interval forward scan on: t0");
            assertMatchesReferenceForBinds(nlRightSql, nlRightRef,
                    s -> s.setTimestamp(0, 1_704_499_200_000_000L),
                    s -> s.setTimestamp(0, Numbers.LONG_NULL),
                    s -> s.setTimestamp(0, 1_704_412_800_000_000L)
            );

            final String nlFullSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    FULL JOIN t1 ON t1.k > t0.k
                    FULL JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String nlFullRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        FULL JOIN t1 ON t1.k > t0.k
                        FULL JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(nlFullSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Nested Loop Full Join")
                    .assertsPlanContaining(" unless ", "Nested Loop Full Join");
            assertMatchesReferenceForBinds(nlFullSql, nlFullRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            execute("CREATE TABLE t0_full (c INT, k INT)");
            execute("INSERT INTO t0_full VALUES (1, 0), (2, 1), (2, 99), (NULL, 2)");
            execute("CREATE TABLE t_big (k INT, v INT)");
            execute("INSERT INTO t_big SELECT (x % 15)::int, x::int FROM long_sequence(50)");
            execute("INSERT INTO t_big VALUES (NULL, 999)");
            final String swappedFullSql = """
                    SELECT f.c, f.k, b.v, t3.k
                    FROM t0_full f
                    FULL JOIN t_big b ON b.k = f.k
                    FULL JOIN t3 ON t3.k = f.k
                    WHERE f.c = $1
                    ORDER BY f.k, b.v, t3.k
                    """;
            final String swappedFullRef = """
                    SELECT c, k, v, k1 FROM (
                        SELECT f.c, f.k, b.v, t3.k AS k1
                        FROM t0_full f
                        FULL JOIN t_big b ON b.k = f.k
                        FULL JOIN t3 ON t3.k = f.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, v, k1
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            assertQuery(swappedFullSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Hash Full Join")
                    .assertsPlanContaining(" unless ", "Hash Full Outer Join Light");
            assertMatchesReferenceForBinds(swappedFullSql, swappedFullRef,
                    s -> s.setInt(0, 2),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 1)
            );

            final String constFalseRightSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k AND 1 = 0
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String constFalseRightRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k AND 1 = 0
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(constFalseRightSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $1, t0.c = $1)")
                    .assertsPlanContaining("(t0.c=$0::int unless null=$0::int)");
            assertMatchesReferenceForBinds(constFalseRightSql, constFalseRightRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            final String nestedIsolationSql = """
                    SELECT sub.k, t1.k, t3.k
                    FROM (
                        SELECT t0.k, t0.s
                        FROM t0 RIGHT JOIN t2 ON t2.k = t0.k
                        WHERE t0.c = $1
                    ) sub
                    FULL JOIN t1 ON t1.k = sub.k
                    FULL JOIN t3 ON t3.k = sub.k
                    WHERE lower(sub.s) = $2
                    ORDER BY sub.k, t1.k, t3.k
                    """;
            final String nestedIsolationRef = """
                    SELECT k, k1, k2 FROM (
                        SELECT sub.k, sub.s, t1.k AS k1, t3.k AS k2
                        FROM (
                            SELECT k, s FROM (
                                SELECT t0.k, t0.s, t0.c
                                FROM t0 RIGHT JOIN t2 ON t2.k = t0.k
                                LIMIT 1_000_000_000
                            ) WHERE c = $1
                        ) sub
                        FULL JOIN t1 ON t1.k = sub.k
                        FULL JOIN t3 ON t3.k = sub.k
                        LIMIT 1_000_000_000
                    ) WHERE lower(s) = $2
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "a");
            assertQuery(nestedIsolationSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: lower(sub.s) = $2")
                    .assertsPlanContaining("Filter filter: to_lowercase(sub.s)=$1::string");
            assertQuery(nestedIsolationSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("guarded_filter(")
                    .assertsPlanNotContaining(" unless  guard: c=$0::int");
            assertMatchesReferenceForBinds(nestedIsolationSql, nestedIsolationRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, "a");
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setStr(1, null);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setStr(1, null);
                    }
            );

            final String constFalseLeftSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    LEFT JOIN t_gate g ON g.k = t0.k AND 1 = 0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String constFalseLeftRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        LEFT JOIN t_gate g ON g.k = t0.k AND 1 = 0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            assertMatchesReferenceForBinds(constFalseLeftSql, constFalseLeftRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            final String postJoinGateOnIntermediateSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    INNER JOIN t_gate g ON g.k = t1.k AND ((t0.k = t1.k AND false) OR $2 = 1)
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String postJoinGateOnIntermediateRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        INNER JOIN t_gate g ON g.k = t1.k AND ((t0.k = t1.k AND false) OR $2 = 1)
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 0);
            final String postJoinGatePlan = explainPlan(postJoinGateOnIntermediateSql);
            // Batch uses 1-based bind variables ($2 = 1) in plan text.
            Assert.assertTrue(postJoinGatePlan, postJoinGatePlan.contains(isBatchEngine() ? "$2 = 1" : "$1::int=1"));
            assertMatchesReferenceForBinds(postJoinGateOnIntermediateSql, postJoinGateOnIntermediateRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 0);
                    }
            );

            final String nlRightPostJoinGateSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k > t0.k
                    INNER JOIN t_gate g ON g.k = t1.k AND ((t0.k = t1.k AND false) OR $2 = 1)
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.ts >= $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String nlRightPostJoinGateRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t0.ts, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k > t0.k
                        INNER JOIN t_gate g ON g.k = t1.k AND ((t0.k = t1.k AND false) OR $2 = 1)
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE ts >= $1
                    ORDER BY k, k1, k2
                    """;
            final long jan6Ts = 1_704_499_200_000_000L;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan6Ts);
            bindVariableService.setInt(1, 0);
            final String nlRightGatePlan = explainPlan(nlRightPostJoinGateSql);
            // Batch uses 1-based binds ($2 = 1) and flips non-equi RIGHT JOIN into Nested Loop Left Join.
            Assert.assertTrue(nlRightGatePlan, nlRightGatePlan.contains(isBatchEngine() ? "$2 = 1" : "$1::int=1"));
            Assert.assertTrue(nlRightGatePlan, nlRightGatePlan.contains(isBatchEngine() ? "Nested Loop Left Join" : "Nested Loop Right Join"));
            try (RecordCursorFactory factory = select(nlRightPostJoinGateSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }
            assertMatchesReferenceForBinds(nlRightPostJoinGateSql, nlRightPostJoinGateRef,
                    s -> {
                        s.setTimestamp(0, jan6Ts);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setTimestamp(0, jan6Ts);
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setTimestamp(0, Numbers.LONG_NULL);
                        s.setInt(1, 1);
                    }
            );

            final String nlFullPostJoinGateSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    FULL JOIN t1 ON t1.k > t0.k
                    INNER JOIN t_gate g ON g.k = t1.k AND ((t0.k = t1.k AND false) OR $2 = 1)
                    FULL JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String nlFullPostJoinGateRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        FULL JOIN t1 ON t1.k > t0.k
                        INNER JOIN t_gate g ON g.k = t1.k AND ((t0.k = t1.k AND false) OR $2 = 1)
                        FULL JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            assertMatchesReferenceForBinds(nlFullPostJoinGateSql, nlFullPostJoinGateRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 1);
                    }
            );

            final String nonEquiFinalSql = """
                    SELECT t0.c, t0.k, t0.s, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    FULL JOIN t3 ON t3.k > t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    LIMIT 2
                    """;
            final String nonEquiFinalRef = """
                    SELECT c, k, s, k1, k2 FROM (
                        SELECT t0.c, t0.k, t0.s, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        FULL JOIN t3 ON t3.k > t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    LIMIT 2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(nonEquiFinalSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Nested Loop Full Join")
                    .assertsPlanContaining(" unless ", "Nested Loop Full Join");
            assertMatchesReferenceForBinds(nonEquiFinalSql, nonEquiFinalRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            final String linearCheapSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t1.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String linearCheapRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t1.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(linearCheapSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Conditional Filter")
                    .assertsPlanContaining("Conditional Filter");
            assertQuery(linearCheapSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(null = $1, t0.c = $1)")
                    .assertsPlanContaining("(t0.c=$0::int unless null=$0::int)");
            assertMatchesReferenceForBinds(linearCheapSql, linearCheapRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            final String sharedCteSql = """
                    WITH cte AS (
                        SELECT t0.c, t0.k, t0.s, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        WHERE t0.c = $1
                    )
                    SELECT c, k, s, k1, k2 FROM cte
                    UNION ALL
                    SELECT c, k, s, k1, k2 FROM cte
                    ORDER BY k, k1, k2
                    """;
            final String sharedCteRef = """
                    WITH cte AS (
                        SELECT c, k, s, k1, k2 FROM (
                            SELECT t0.c, t0.k, t0.s, t1.k AS k1, t3.k AS k2
                            FROM t0
                            RIGHT JOIN t1 ON t1.k = t0.k
                            RIGHT JOIN t3 ON t3.k = t0.k
                            LIMIT 1_000_000_000
                        ) WHERE c = $1
                    )
                    SELECT c, k, s, k1, k2 FROM cte
                    UNION ALL
                    SELECT c, k, s, k1, k2 FROM cte
                    ORDER BY k, k1, k2
                    """;
            assertMatchesReferenceForBinds(sharedCteSql, sharedCteRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            final String outerWhereOverInnerCondSql = """
                    SELECT k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k = t0.k
                        WHERE t0.c = $1
                    ) WHERE k1 = $2
                    ORDER BY k, k1, k2
                    """;
            final String outerWhereOverInnerCondRef = """
                    SELECT k, k1, k2 FROM (
                        SELECT c, k, k1, k2 FROM (
                            SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                            FROM t0
                            RIGHT JOIN t1 ON t1.k = t0.k
                            RIGHT JOIN t3 ON t3.k = t0.k
                            LIMIT 1_000_000_000
                        ) WHERE c = $1
                        LIMIT 1_000_000_000
                    ) WHERE k1 = $2
                    ORDER BY k, k1, k2
                    """;
            assertMatchesReferenceForBinds(outerWhereOverInnerCondSql, outerWhereOverInnerCondRef,
                    s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 0);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 5);
                    }
            );

            final String crossPrefixSql = """
                    SELECT t0.c, t0.k, t1.k, t2.k, t3.k
                    FROM t0
                    CROSS JOIN t1
                    RIGHT JOIN t2 ON t2.k = t1.k
                    RIGHT JOIN t3 ON t3.k = t1.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t2.k, t3.k
                    """;
            final String crossPrefixRef = """
                    SELECT c, k, k1, k2, k3 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t2.k AS k2, t3.k AS k3
                        FROM t0
                        CROSS JOIN t1
                        RIGHT JOIN t2 ON t2.k = t1.k
                        RIGHT JOIN t3 ON t3.k = t1.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2, k3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(crossPrefixSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Conditional Filter")
                    .assertsPlanContaining(" unless ", "Conditional Filter");
            assertMatchesReferenceForBinds(crossPrefixSql, crossPrefixRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            final String limitNoOrderSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k > t0.k
                    WHERE t0.ts >= $1
                    LIMIT 2
                    """;
            final String limitNoOrderRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t0.ts, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        RIGHT JOIN t3 ON t3.k > t0.k
                        LIMIT 1_000_000_000
                    ) WHERE ts >= $1
                    LIMIT 2
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_412_800_000_000L);
            assertQuery(limitNoOrderSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("guarded_filter(", "Nested Loop Left Join")
                    .assertsPlanContaining(" unless ", "Nested Loop Right Join");
            assertMatchesReferenceForBinds(limitNoOrderSql, limitNoOrderRef,
                    s -> s.setTimestamp(0, 1_704_412_800_000_000L),
                    s -> s.setTimestamp(0, Numbers.LONG_NULL),
                    s -> s.setTimestamp(0, 1_704_499_200_000_000L)
            );
        });
    }

    @Test
    public void testNonNullableAndSpecialColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_types (
                        k INT,
                        b BOOLEAN,
                        by BYTE,
                        sh SHORT,
                        ch CHAR,
                        d DOUBLE,
                        f FLOAT,
                        v VARCHAR,
                        u UUID,
                        ip IPv4,
                        dec DECIMAL(18, 2),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t_types VALUES
                    (0, true,  1,  1,  'a', 1.5,  1.5,  'alpha', '11111111-1111-1111-1111-111111111111', '1.2.3.4', 1.25m, '2024-01-05T01:00:00.000000Z'),
                    (1, false, 0,  0,  '\0', NaN, NaN,  NULL,    NULL,                                   NULL,      NULL,  '2024-01-05T02:00:00.000000Z'),
                    (2, true,  -1, -1, 'z', -2.5, -2.5, 'zeta',  '22222222-2222-2222-2222-222222222222', '5.6.7.8', 9.99m, '2024-01-05T03:00:00.000000Z')
                    """);
            execute("CREATE TABLE t1 (k INT)");
            execute("INSERT INTO t1 VALUES (0), (1)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (0), (1), (2), (9)");

            assertTypedColumnMatchesReference("b",
                    s -> s.setBoolean(0, true),
                    s -> s.setBoolean(0, false),
                    s -> s.setBoolean(0, true)
            );
            assertTypedColumnMatchesReference("by",
                    s -> s.setByte(0, (byte) 1),
                    s -> s.setByte(0, (byte) 0),
                    s -> s.setByte(0, (byte) -1)
            );
            assertTypedColumnMatchesReference("sh",
                    s -> s.setShort(0, (short) 1),
                    s -> s.setShort(0, (short) 0),
                    s -> s.setShort(0, (short) -1)
            );
            assertTypedColumnMatchesReference("ch",
                    s -> s.setChar(0, 'a'),
                    s -> s.setChar(0, '\0'),
                    s -> s.setChar(0, 'z')
            );
            assertTypedColumnMatchesReference("d",
                    s -> s.setDouble(0, 1.5),
                    s -> s.setDouble(0, Double.NaN),
                    s -> s.setDouble(0, -2.5)
            );
            assertTypedColumnMatchesReference("f",
                    s -> s.setFloat(0, 1.5f),
                    s -> s.setFloat(0, Float.NaN),
                    s -> s.setFloat(0, -2.5f)
            );
            assertTypedColumnMatchesReference("v",
                    s -> s.setStr(0, "alpha"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "zeta")
            );
            assertTypedColumnMatchesReference("u",
                    s -> s.setStr(0, "11111111-1111-1111-1111-111111111111"),
                    s -> s.setStr(0, null)
            );
            assertTypedColumnMatchesReference("ip",
                    s -> s.setStr(0, "1.2.3.4"),
                    s -> s.setStr(0, null)
            );
            assertTypedColumnMatchesReference("dec",
                    s -> s.setDecimal(0, 0, 0, 0, 125, ColumnType.getDecimalType(18, 2)),
                    s -> s.setDecimal(0, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, ColumnType.getDecimalType(18, 2))
            );
        });
    }

    @Test
    public void testParquetPartitionsAndReadParquet() throws Exception {
        // Encode pq_nat's 500-row 2024-01-05 partition into 5 row groups of 100 rows so non-null
        // binds prune row groups while NULL binds fall back to the unfiltered scan.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        assertMemoryLeak(() -> {
            final String savedInputRoot = inputRoot;
            final boolean savedPruning = sqlExecutionContext.isParquetRowGroupPruningEnabled();
            final boolean savedParallelPq = sqlExecutionContext.isParallelReadParquetEnabled();
            try {
                inputRoot = root;
                sqlExecutionContext.setParquetRowGroupPruningEnabled(true);

                execute("CREATE TABLE pq_nat (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO pq_nat
                        SELECT CASE WHEN x = 450 THEN NULL ELSE x::INT END,
                               (x % 5)::INT,
                               timestamp_sequence('2024-01-05T00:00:00.000000Z', 60_000_000L)
                        FROM long_sequence(500)
                        """);
                // Insert into a second day partition so 2024-01-05 is non-active and actually converts to Parquet.
                execute("INSERT INTO pq_nat VALUES (501, 0, '2024-01-06T00:00:00.000000Z')");
                execute("ALTER TABLE pq_nat CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-05'");
                try (TableReader reader = engine.getReader("pq_nat")) {
                    Assert.assertTrue("expected at least one Parquet partition in pq_nat", reader.hasParquetPartitions());
                }
                execute("CREATE TABLE pq_t2 (k INT)");
                execute("INSERT INTO pq_t2 VALUES (0), (1), (9)");

                final String nativePqSql = "SELECT pq_nat.id, pq_t2.k FROM pq_nat RIGHT JOIN pq_t2 ON pq_t2.k = pq_nat.k"
                        + " WHERE pq_nat.id = $1 ORDER BY pq_nat.id, pq_t2.k";
                final String nativePqRefSql = "SELECT pq_nat.id, pq_nat.k FROM ("
                        + "SELECT pq_nat.id, pq_t2.k FROM pq_nat RIGHT JOIN pq_t2 ON pq_t2.k = pq_nat.k LIMIT 1_000_000_000"
                        + ") pq_nat WHERE pq_nat.id = $1 ORDER BY pq_nat.id, pq_nat.k";
                final int savedJit = sqlExecutionContext.getJitMode();
                try {
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                            continue;
                        }
                        sqlExecutionContext.setJitMode(jitMode);
                        bindVariableService.clear();
                        bindVariableService.setInt(0, 250);
                        final String nativePlan = planFrom(nativePqSql, isBatchEngine() ? "Hash Right Join" : "Hash Right Outer Join Light");
                        Assert.assertTrue(nativePlan, nativePlan.contains("Conditional Filter"));
                        // Batch uses native vectorized Table Scan rather than legacy Async JIT Filter / Async Filter.
                        if (isBatchEngine()) {
                            Assert.assertEquals(nativePlan, 2, countOccurrences(nativePlan, "Table Scan table: pq_nat"));
                        } else {
                            Assert.assertTrue(nativePlan, nativePlan.contains(
                                    jitMode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter"
                            ));
                            Assert.assertEquals(nativePlan, 2, countOccurrences(nativePlan, "Frame forward scan on: pq_nat"));
                        }

                        // Verify row-group pruning toggles on a single compiled factory:
                        // non-null binds prune 4/5 row groups (5/5 for 501), NULL binds skip 0.
                        try (RecordCursorFactory factory = select(nativePqSql)) {
                            Assert.assertEquals(4, countRowGroupsSkippedInSinglePass(factory));
                            bindVariableService.setInt(0, Numbers.INT_NULL);
                            Assert.assertEquals(0, countRowGroupsSkippedInSinglePass(factory));
                            bindVariableService.setInt(0, 5);
                            Assert.assertEquals(4, countRowGroupsSkippedInSinglePass(factory));
                            bindVariableService.setInt(0, 501);
                            Assert.assertEquals(5, countRowGroupsSkippedInSinglePass(factory));
                            bindVariableService.setInt(0, Numbers.INT_NULL);
                            Assert.assertEquals(0, countRowGroupsSkippedInSinglePass(factory));
                        }

                        assertMatchesReferenceForBinds(nativePqSql, nativePqRefSql,
                                s -> s.setInt(0, 250),
                                s -> s.setInt(0, Numbers.INT_NULL),
                                s -> s.setInt(0, 5),
                                s -> s.setInt(0, 501),
                                s -> s.setInt(0, Numbers.INT_NULL)
                        );
                    }
                } finally {
                    sqlExecutionContext.setJitMode(savedJit);
                }

                execute("CREATE TABLE pq_file_src (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO pq_file_src
                        SELECT CASE WHEN x = 450 THEN NULL ELSE x::INT END,
                               (x % 5)::INT,
                               timestamp_sequence('2024-01-05T00:00:00.000000Z', 60_000_000L)
                        FROM long_sequence(500)
                        """);
                try (
                        Path path = new Path();
                        PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                        TableReader reader = engine.getReader("pq_file_src");
                        DirectLongList bloomCols = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT)
                ) {
                    path.of(root).concat("cond_pq.parquet");
                    PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                    bloomCols.add(0);
                    PartitionEncoder.encodeWithOptions(
                            partitionDescriptor,
                            path,
                            ParquetCompression.COMPRESSION_UNCOMPRESSED,
                            true,
                            false,
                            100,
                            0,
                            ParquetVersion.PARQUET_VERSION_V1,
                            bloomCols.getAddress(),
                            (int) bloomCols.size(),
                            0.01,
                            0.0,
                            -1,
                            -1L,
                            -1L
                    );
                    Assert.assertTrue(Files.exists(path.$()));
                }

                for (boolean parallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelReadParquetEnabled(parallel);
                    final String readPqSql = "SELECT p.id, pq_t2.k FROM read_parquet('cond_pq.parquet') p"
                            + " RIGHT JOIN pq_t2 ON pq_t2.k = p.k WHERE p.id = $1 ORDER BY p.id, pq_t2.k";
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 250);
                    final String pqPlan = planFrom(readPqSql, isBatchEngine() ? "Hash Right Join" : "Hash Right Outer Join Light");
                    // Batch prints guarded_filter(null = $1, p.id = $1) in plan text.
                    Assert.assertTrue(pqPlan, pqPlan.contains(isBatchEngine() ? "guarded_filter(null = $1, p.id = $1)" : "(id=$0::int unless null=$0::int)"));

                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery(readPqSql)
                            .noLeakCheck()
                            .assertBinds(cases(
                                    BindVarTuple.ok("250", "id\tk\n250\t0\n", s -> s.setInt(0, 250)),
                                    // x=450 has id=NULL, k=0 (matches pq_t2 k=0) PLUS unmatched pq_t2 k=9
                                    BindVarTuple.ok("NULL", "id\tk\nnull\t0\nnull\t9\n", s -> s.setInt(0, Numbers.INT_NULL)),
                                    BindVarTuple.ok("1", "id\tk\n1\t1\n", s -> s.setInt(0, 1))
                            ));
                    Assert.assertEquals(0, ParquetRowGroupFilter.getRowGroupsSkipped());
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelReadParquetEnabled(savedParallelPq);
                sqlExecutionContext.setParquetRowGroupPruningEnabled(savedPruning);
                inputRoot = savedInputRoot;
            }
        });
    }

    @Test
    public void testNullStride() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ce0 (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ce2 (k INT)");
            final String dateAddSql = "SELECT ce0.k, ce2.k FROM ce0 RIGHT JOIN ce2 ON ce2.k = ce0.k"
                    + " WHERE dateadd($1, $2, ce0.ts) >= '2024-01-01'::TIMESTAMP";
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            assertQuery(dateAddSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: dateadd(")
                    .assertsPlanContaining("Filter filter: dateadd(");
            assertQuery(dateAddSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .assertBinds(cases(
                            BindVarTuple.ok("valid stride on empty tables", "k\tk1\n", s -> {
                                s.setChar(0, 'd');
                                s.setInt(1, 1);
                            }),
                            BindVarTuple.ok("NULL stride deferred on empty tables", "k\tk1\n", s -> {
                                s.setChar(0, 'd');
                                s.setInt(1, Numbers.INT_NULL);
                            })
                    ));

            execute("INSERT INTO ce2 VALUES (1)");
            assertQuery(dateAddSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .assertBinds(cases(
                            BindVarTuple.ok("valid stride on non-empty table", "k\tk1\n", s -> {
                                s.setChar(0, 'd');
                                s.setInt(1, 1);
                            }),
                            BindVarTuple.fails("NULL stride on non-empty table", "`null` is not a valid stride", s -> {
                                s.setChar(0, 'd');
                                s.setInt(1, Numbers.INT_NULL);
                            })
                    ));
        });
    }

    @Test
    public void testUnstableConjunctIsNotCopied() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, k INT, ts TIMESTAMP)");
            execute("CREATE TABLE b (id INT, k INT)");
            for (int i = 1; i <= 20; i++) {
                execute("INSERT INTO a VALUES (" + i + ", " + i + ", '2025-01-01T00:00:00.000000Z')");
                execute("INSERT INTO b VALUES (" + (100 + i) + ", " + i + ")");
            }

            final String[] queries = {
                    "SELECT a.id, b.id FROM a RIGHT JOIN b ON a.k = b.k"
                            + " WHERE coalesce(a.ts, '2001-01-01'::TIMESTAMP) < interval_start(rnd_interval())",
                    "SELECT a.id, b.id FROM a FULL JOIN b ON a.k = b.k"
                            + " WHERE coalesce(a.ts, '2001-01-01'::TIMESTAMP) < interval_start(rnd_interval())"
            };
            try {
                for (String sql : queries) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlanNotContaining("Conditional Filter")
                            .assertsPlanNotContaining("Conditional Filter");
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int seed = 1; seed <= 20; seed++) {
                            final long s0 = seed <= 10 ? seed : seed * 0x9e3779b97f4a7c15L;
                            final long s1 = seed <= 10 ? seed : seed * 0xbf58476d1ce4e5b9L;
                            sqlExecutionContext.setRandom(new Rnd(s0, s1));
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record rec = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    // Every b.k matches an a.k, so a NULL-extended (NULL, b.id) row is impossible.
                                    Assert.assertNotEquals(
                                            "fabricated phantom NULL-extended row for seed=" + seed + ": " + sql,
                                            Numbers.INT_NULL,
                                            rec.getInt(0)
                                    );
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWindowJoinAheadOfRightJoinDoesNotLeakConditionalInterval() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    (1, '2024-01-05T01:00:00.000000Z'),
                    (2, '2024-01-06T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE w (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w VALUES
                    (1, 10, '2024-01-05T01:00:30.000000Z'),
                    (2, 20, '2024-01-06T01:00:30.000000Z')
                    """);
            execute("CREATE TABLE r (k INT)");
            execute("INSERT INTO r VALUES (1), (2), (9)");

            // If m's conditional interval leaked to w via executionContext.pushIntervalModel(),
            // switching $1 from '2024-01-06' to NULL would drop w's 2024-01-05 row or vice versa.
            final String sql = "SELECT m.k, sum_v, r.k FROM ("
                    + "SELECT m.k, m.ts, sum(w.v) sum_v FROM m WINDOW JOIN w ON m.k = w.k RANGE BETWEEN 0 SECONDS PRECEDING AND 1 MINUTE FOLLOWING"
                    + ") m RIGHT JOIN r ON r.k = m.k WHERE m.ts >= $1 ORDER BY m.k, r.k";
            assertQuery(sql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("2024-01-06", "k\tsum_v\tk1\n2\t20\t2\n", s -> s.setStr(0, "2024-01-06")),
                            BindVarTuple.ok("NULL", "k\tsum_v\tk1\nnull\tnull\t9\n", s -> s.setStr(0, null)),
                            BindVarTuple.ok("2024-01-05", "k\tsum_v\tk1\n1\t10\t1\n2\t20\t2\n", s -> s.setStr(0, "2024-01-05"))
                    ));
        });
    }

    @Test
    public void testWindowJoinInterval() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    (1, '2024-01-05T01:00:00.000000Z'),
                    (2, '2024-01-06T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE w (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w VALUES
                    (1, 10, '2024-01-05T01:00:30.000000Z'),
                    (2, 20, '2024-01-06T01:00:30.000000Z')
                    """);
            execute("CREATE TABLE r (k INT)");
            execute("INSERT INTO r VALUES (1), (2), (9)");

            final String sql = "SELECT m.k, sum_v, r.k FROM ("
                    + "SELECT m.k, m.ts, sum(w.v) sum_v FROM m WINDOW JOIN w ON m.k = w.k RANGE BETWEEN 0 SECONDS PRECEDING AND 1 MINUTE FOLLOWING"
                    + ") m RIGHT JOIN r ON r.k = m.k WHERE m.ts >= $1 ORDER BY m.k, r.k";
            assertQuery(sql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("2024-01-06", "k\tsum_v\tk1\n2\t20\t2\n", s -> s.setStr(0, "2024-01-06")),
                            BindVarTuple.ok("NULL", "k\tsum_v\tk1\nnull\tnull\t9\n", s -> s.setStr(0, null)),
                            BindVarTuple.ok("2024-01-05", "k\tsum_v\tk1\n1\t10\t1\n2\t20\t2\n", s -> s.setStr(0, "2024-01-05"))
                    ));
        });
    }

    /**
     * The error of the query is the one the query with INNER joins in place of its RIGHT and FULL ones raises.
     */
    private void assertFailsAsInnerJoin(String sql, String message, BindVariableTestSetter bind) throws Exception {
        for (String query : new String[]{sql, innerJoinsOf(sql)}) {
            bindVariableService.clear();
            bind.assignBindVariables(bindVariableService);
            assertQuery(query).noLeakCheck().failsWith(message);
        }
    }

    private static void assertReferencePlanHasNoConditionalFilter(String refSql) throws SqlException {
        final String refPlan = explainPlan(refSql);
        // Batch uses guarded_filter(...), Empty Scan, and "limit: 1000000000" in inline planText output.
        Assert.assertFalse("Reference query must not take Conditional Filter path: " + refSql + '\n' + refPlan,
                refPlan.contains("Conditional Filter") || refPlan.contains(isBatchEngine() ? "guarded_filter(" : " unless "));
        if (refPlan.contains(isBatchEngine() ? "Empty Scan" : "Empty table")) {
            return;
        }
        final int limitIdx = refPlan.indexOf(isBatchEngine() ? "limit: 1000000000" : "Limit value: 1000000000");
        Assert.assertTrue("Reference query must carry post-join LIMIT fence: " + refSql + '\n' + refPlan,
                limitIdx >= 0);
        final int joinIdx = refPlan.indexOf("Join");
        Assert.assertTrue("Reference query LIMIT must sit above the join: " + refSql + '\n' + refPlan,
                joinIdx > limitIdx);
    }

    /**
     * A conjunct that would fail on a row of its input reads no row when another conjunct has dropped it, as in the query
     * with INNER joins in place of its RIGHT and FULL ones.
     */
    private static void assertReturnsNoRowsAsInnerJoin(RecordCursorFactory factory, String sql) throws SqlException {
        Assert.assertEquals(0, countFactoryRows(factory));
        try (RecordCursorFactory innerFactory = select(innerJoinsOf(sql))) {
            Assert.assertEquals(0, countFactoryRows(innerFactory));
        }
    }

    private static ObjList<BindVarTuple> cases(BindVarTuple... cases) {
        final ObjList<BindVarTuple> list = new ObjList<>(cases.length);
        for (BindVarTuple c : cases) {
            list.add(c);
        }
        return list;
    }

    private static int countFactoryRows(RecordCursorFactory factory) throws SqlException {
        int pass1 = 0;
        int pass2 = 0;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                pass1++;
            }
            cursor.toTop();
            while (cursor.hasNext()) {
                pass2++;
            }
        }
        Assert.assertEquals("Row count must be stable across toTop()", pass1, pass2);
        return pass1;
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int from = 0;
        while ((from = haystack.indexOf(needle, from)) >= 0) {
            count++;
            from += needle.length();
        }
        return count;
    }

    private static int countRowGroupsSkippedInSinglePass(RecordCursorFactory factory) throws SqlException {
        ParquetRowGroupFilter.resetRowGroupsSkipped();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // drain a single pass to measure exact row-group pruning count
            }
        }
        return ParquetRowGroupFilter.getRowGroupsSkipped();
    }

    private static void createCoreTables() throws SqlException {
        execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t0 VALUES
                (1, 0, 'a', '2024-01-05T01:00:00.000000Z'),
                (2, 1, 'b', '2024-01-05T02:00:00.000000Z'),
                (NULL, 2, NULL, '2024-01-05T03:00:00.000000Z'),
                (1, 3, 'a', '2024-01-06T01:00:00.000000Z')
                """);
        execute("CREATE TABLE t1 (k INT)");
        execute("INSERT INTO t1 VALUES (0), (1), (5)");
        execute("CREATE TABLE t2 (k INT)");
        execute("INSERT INTO t2 VALUES (0), (1), (2), (9)");
    }

    private static String explainPlan(String sql) throws SqlException {
        if (isBatchEngine()) {
            // Batch EXPLAIN separates the operator table from the predicate footer;
            // planText prints an inline top-down tree matching legacy EXPLAIN slicing.
            try (RecordCursorFactory factory = select(sql)) {
                return planText(factory);
            }
        }
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
    }

    private static String innerJoinsOf(String sql) {
        final String innerSql = sql.replaceAll("(RIGHT|FULL) JOIN", "INNER JOIN");
        Assert.assertNotEquals(innerSql, sql);
        return innerSql;
    }

    private static String planFrom(String sql, String marker) throws SqlException {
        final String plan = explainPlan(sql);
        final int idx = plan.indexOf(marker);
        Assert.assertTrue("Marker '" + marker + "' not found in plan for: " + sql + '\n' + plan, idx >= 0);
        return plan.substring(idx);
    }

    private void assertConditionalPlanAndMatchesReference(String sql, String refSql, BindVariableTestSetter... binds) throws Exception {
        bindVariableService.clear();
        binds[0].assignBindVariables(bindVariableService);
        assertQuery(sql)
                .noLeakCheck()
                .withBatchPlanContaining("Conditional Filter")
                .assertsPlanContaining("Conditional Filter");
        assertMatchesReferenceForBinds(sql, refSql, binds);
    }

    private void assertFactoryMatchesReference(RecordCursorFactory factory, String refSql) throws Exception {
        sink.clear();
        printSql(refSql);
        final String expected = sink.toString();
        assertFactory(factory)
                .withContext(sqlExecutionContext)
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .returns(expected);
    }

    private void assertMatchesReferenceForBinds(String sql, String refSql, BindVariableTestSetter... binds) throws Exception {
        Assert.assertNotEquals("Reference query must differ from query under test", sql, refSql);
        bindVariableService.clear();
        binds[0].assignBindVariables(bindVariableService);
        assertReferencePlanHasNoConditionalFilter(refSql);
        // Compile ONCE and execute across all bind values (switching filtered <-> unfiltered on the same factory!)
        try (RecordCursorFactory factory = select(sql)) {
            for (BindVariableTestSetter bind : binds) {
                bindVariableService.clear();
                bind.assignBindVariables(bindVariableService);
                assertFactoryMatchesReference(factory, refSql);
            }
        }
    }

    private void assertTypedColumnMatchesReference(String col, BindVariableTestSetter... binds) throws Exception {
        final String sql = "SELECT t_types.k, t2.k FROM t_types CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t_types.k"
                + " WHERE t_types." + col + " = $1 ORDER BY t_types.k, t2.k";
        final String refSql = "SELECT t_types.k, t_types.k1 FROM ("
                + "SELECT t_types.k, t2.k AS k1, t_types." + col
                + " FROM t_types CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t_types.k LIMIT 1_000_000_000"
                + ") t_types WHERE t_types." + col + " = $1 ORDER BY t_types.k, t_types.k1";
        assertConditionalPlanAndMatchesReference(sql, refSql, binds);
    }

    // the failures each come with the flag that stops the execution, in the order of EXECUTION_STOP_MESSAGES
    private static ObjList<Supplier<RuntimeException>> executionStops() {
        final ObjList<Supplier<RuntimeException>> stops = new ObjList<>();
        stops.add(CairoException::queryCancelled);
        stops.add(() -> CairoException.critical(5).put("guard read failed"));
        stops.add(() -> CairoException.authorization().put("guard denied"));
        return stops;
    }

    private static long frameRows(RecordCursorFactory factory) throws SqlException {
        long rows = 0;
        try (PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
            PageFrame frame;
            while ((frame = cursor.next()) != null) {
                rows += frame.getPartitionHi() - frame.getPartitionLo();
            }
        }
        return rows;
    }

    private static Function newGuardedFilter(Function guard, Function filter) throws SqlException {
        final ObjList<Function> args = new ObjList<>();
        args.add(guard);
        args.add(filter);
        final IntList positions = new IntList();
        positions.add(0);
        positions.add(0);
        return GuardedFilterFunctionFactory.DESCRIPTOR.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
    }

    private static ObjList<Supplier<RuntimeException>> valueFailures() {
        final ObjList<Supplier<RuntimeException>> failures = new ObjList<>();
        failures.add(() -> CairoException.nonCritical().put("`null` is not a valid stride"));
        failures.add(() -> ImplicitCastException.inconvertibleValue(0, "x", ColumnType.STRING, ColumnType.TIMESTAMP));
        failures.add(UnsupportedOperationException::new);
        failures.add(() -> CairoException.nonCritical().setOutOfMemory(true).put("guard out of memory"));
        return failures;
    }

    // the read reports only the properties both reads have
    private void assertConditionalFrames(String filteredSql, String openSql, boolean isPageFrameSupported, boolean isMaterialized,
                                         long filteredRows, long openRows) throws Exception {
        final TestBoolean guard = new TestBoolean(false);
        try (ConditionalFilterRecordCursorFactory factory = new ConditionalFilterRecordCursorFactory(select(filteredSql), select(openSql), guard)) {
            Assert.assertEquals(isPageFrameSupported, factory.supportsPageFrameCursor());
            if (!isPageFrameSupported) {
                Assert.assertNull(factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC));
                return;
            }
            Assert.assertEquals(isMaterialized, factory.producesMaterializedPageFrames());
            Assert.assertEquals(filteredRows, frameRows(factory));
            guard.value = true;
            Assert.assertEquals(openRows, frameRows(factory));
            guard.value = false;
            final ObjList<Supplier<RuntimeException>> valueFailures = valueFailures();
            for (int i = 0, n = valueFailures.size(); i < n; i++) {
                guard.failure = valueFailures.getQuick(i);
                Assert.assertEquals(openRows, frameRows(factory));
            }
            final ObjList<Supplier<RuntimeException>> stops = executionStops();
            for (int i = 0, n = stops.size(); i < n; i++) {
                guard.failure = stops.getQuick(i);
                final int cursorClosedCount = guard.cursorClosedCount;
                try (PageFrameCursor ignored = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                    Assert.fail("the guard failure must stop the execution");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), EXECUTION_STOP_MESSAGES[i]);
                }
                Assert.assertEquals(cursorClosedCount + 1, guard.cursorClosedCount);
            }
            guard.failure = null;
            Assert.assertEquals(filteredRows, frameRows(factory));
        }
        Assert.assertEquals(1, guard.closeCount);
    }

    private void assertConditionalRead(String filteredSql, String openSql, int timestampIndex, String filteredRows) throws Exception {
        final boolean isFilteredSizeKnown;
        try (
                RecordCursorFactory filtered = select(filteredSql);
                RecordCursor cursor = filtered.getCursor(sqlExecutionContext)
        ) {
            isFilteredSizeKnown = cursor.size() >= 0;
        }
        final TestBoolean guard = new TestBoolean(false);
        final RecordCursorFactory filtered = select(filteredSql);
        final RecordCursorFactory open = select(openSql);
        try (ConditionalFilterRecordCursorFactory factory = new ConditionalFilterRecordCursorFactory(filtered, open, guard)) {
            final int direction = open.getScanDirection();
            Assert.assertEquals(filtered.getScanDirection() == direction ? direction : RecordCursorFactory.SCAN_DIRECTION_OTHER, factory.getScanDirection());
            Assert.assertEquals(timestampIndex, factory.getMetadata().getTimestampIndex());
            Assert.assertEquals(
                    filtered.hasTableScanTimestamp() && open.hasTableScanTimestamp() && filtered.getScanDirection() == open.getScanDirection(),
                    factory.hasTableScanTimestamp()
            );
            Assert.assertEquals(filtered.usesIndex() || open.usesIndex(), factory.usesIndex());
            Assert.assertEquals(filtered.recordCursorSupportsRandomAccess() && open.recordCursorSupportsRandomAccess(), factory.recordCursorSupportsRandomAccess());
            Assert.assertEquals(filtered.isStableAcrossRewinds() && open.isStableAcrossRewinds(), factory.isStableAcrossRewinds());
            guard.isRandom = true;
            Assert.assertTrue(factory.isNonDeterministic());
            guard.isRandom = false;
            assertFactory(factory).withContext(sqlExecutionContext).expectSize(isFilteredSizeKnown).returns(filteredRows);
            guard.value = true;
            assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns("""
                    k\ts\tts
                    2\ta\t2024-01-05T01:00:00.000000Z
                    1\tb\t2024-01-06T01:00:00.000000Z
                    """);
        }
    }

    private static final class TestBoolean extends BooleanFunction {
        private final boolean isConstant;
        private int closeCount;
        private int cursorClosedCount;
        private Supplier<RuntimeException> failure;
        private boolean isRandom;
        private boolean value;

        private TestBoolean(boolean isConstant) {
            this.isConstant = isConstant;
        }

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }

        @Override
        public boolean getBool(Record rec) {
            if (failure != null) {
                throw failure.get();
            }
            return value;
        }

        @Override
        public boolean isConstant() {
            return isConstant;
        }

        @Override
        public boolean isRandom() {
            return isRandom;
        }
    }
}
