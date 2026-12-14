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
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.JsonPlanSink;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionResource;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.model.QueryModel;
import io.questdb.jit.JitUtil;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies runtime-guarded conditional scan-filter copies ({@link ConditionalScanFilterRecordCursorFactory})
 * ahead of RIGHT and FULL OUTER joins when a single-table WHERE conjunct depends on bind variables
 * or runtime constants (such as {@code col = $1}, {@code ts >= $1 AND ts <= $2}, {@code ts = now()}).
 */
public class RightJoinConditionalScanFilterTest extends AbstractCairoTest {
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
    public void testCombinedConjunctsAndRuntimeNow() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            // Two conditional conjuncts on t0: scan filters whenever EITHER $1 or $2 is non-null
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

            // Runtime conjunct + compile-time non-rejecting conjunct: both combined in conditional scan filter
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

            // Runtime constant now() without bind variables: ts = now() rejects NULL whenever now() is non-null
            setCurrentMicros(1_704_416_400_000_000L); // 2024-01-05T01:00:00.000000Z
            final String nowSql = "SELECT t0.c, t0.k, t2.k FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k"
                    + " WHERE t0.ts = now() ORDER BY t0.k, t2.k";
            final String nowRefSql = "SELECT t0.c, t0.k, t0.k1 FROM ("
                    + "SELECT t0.c, t0.k, t2.k AS k1, t0.ts FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k LIMIT 1_000_000_000"
                    + ") t0 WHERE t0.ts = now() ORDER BY t0.k, t0.k1";
            assertQuery(nowSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Filter", "Interval forward scan on: t0");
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
                    .assertsPlanNotContaining("Conditional Filter");
            assertMatchesReferenceForBinds(tableQueryProbeTrue, tableQueryProbeTrueRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );
        });
    }

    @Test
    public void testCostPruningRescannedAndExpensiveDirect() throws Exception {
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

            // RESCANNED (non-equi RIGHT JOIN / JOIN_CROSS_RIGHT): per-row a.c = $1 is stripped cleanly
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String rescannedPerRow = "SELECT a.id, b.k FROM a " + nonEquiJoin + " WHERE a.c = $1 ORDER BY a.id, b.k";
            final String rescannedPerRowRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.c FROM a " + nonEquiJoin + " LIMIT 1_000_000_000) a WHERE a.c = $1 ORDER BY a.id, a.k";
            final String rescannedPlan = planFrom(rescannedPerRow, "Nested Loop Right Join");
            Assert.assertFalse(rescannedPlan, rescannedPlan.contains("Conditional Filter"));
            Assert.assertFalse(rescannedPlan, rescannedPlan.contains("Filter"));
            assertMatchesReferenceForBinds(rescannedPerRow, rescannedPerRowRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // RESCANNED with timestamp interval: interval access path IS kept conditionally!
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-06");
            final String rescannedInterval = "SELECT a.id, b.k FROM a " + nonEquiJoin + " WHERE a.ts >= $1 ORDER BY a.id, b.k";
            final String rescannedIntervalRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.ts FROM a " + nonEquiJoin + " LIMIT 1_000_000_000) a WHERE a.ts >= $1 ORDER BY a.id, a.k";
            final String rescannedIntervalPlan = planFrom(rescannedInterval, "Nested Loop Right Join");
            Assert.assertTrue(rescannedIntervalPlan, rescannedIntervalPlan.contains("Conditional Filter"));
            Assert.assertTrue(rescannedIntervalPlan, rescannedIntervalPlan.contains("Interval forward scan on: a"));
            assertMatchesReferenceForBinds(rescannedInterval, rescannedIntervalRef,
                    s -> s.setStr(0, "2024-01-06"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "2024-01-05")
            );

            // Expensive DIRECT (md5(a.s) = $1): pruned completely (no Conditional Filter below RIGHT JOIN)
            bindVariableService.clear();
            bindVariableService.setStr(0, "abc");
            final String expensiveDirect = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE md5(a.s) = $1 ORDER BY a.id, b.k";
            final String expensiveDirectRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE md5(a.s) = $1 ORDER BY a.id, a.k";
            final String expensivePlan = planFrom(expensiveDirect, "Hash Right Outer Join Light");
            Assert.assertFalse(expensivePlan, expensivePlan.contains("Conditional Filter"));
            Assert.assertFalse(expensivePlan, expensivePlan.contains("md5("));
            assertMatchesReferenceForBinds(expensiveDirect, expensiveDirectRef,
                    s -> s.setStr(0, "abc"),
                    s -> s.setStr(0, null)
            );

            // Mixed cheap + expensive DIRECT: cheap a.c = $1 kept conditionally, expensive md5 dropped from scan,
            // while probe guard retains full conjunction (c = $1 and md5(s) = $2)
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "abc");
            final String mixedDirect = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE a.c = $1 AND md5(a.s) = $2 ORDER BY a.id, b.k";
            final String mixedDirectRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.c, a.s FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE a.c = $1 AND md5(a.s) = $2 ORDER BY a.id, a.k";
            final String mixedPlan = planFrom(mixedDirect, "Hash Right Outer Join Light");
            Assert.assertTrue(mixedPlan, mixedPlan.contains("Conditional Filter"));
            Assert.assertTrue(mixedPlan, mixedPlan.contains("filter: c=$0::int"));
            Assert.assertTrue(mixedPlan, mixedPlan.contains("guard: (c=$0::int and $1::string=md5(s))"));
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

            // Expensive string-op DIRECT (concat(a.s, '_x') = $1) alone: pruned completely (no Conditional Filter)
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha1_x");
            final String concatAlone = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE concat(a.s, '_x') = $1 ORDER BY a.id, b.k";
            final String concatAloneRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE concat(a.s, '_x') = $1 ORDER BY a.id, a.k";
            final String concatAlonePlan = planFrom(concatAlone, "Hash Right Outer Join Light");
            Assert.assertFalse(concatAlonePlan, concatAlonePlan.contains("Conditional Filter"));
            Assert.assertFalse(concatAlonePlan, concatAlonePlan.contains("concat("));
            assertMatchesReferenceForBinds(concatAlone, concatAloneRef,
                    s -> s.setStr(0, "alpha1_x"),
                    s -> s.setStr(0, null)
            );

            // Mixed cheap bind + concat/trim/substring on DIRECT RIGHT and FULL joins:
            // cheap c >= $1 stays on Conditional Filter with Async JIT Filter while string-op stays post-join only
            // (eliminating double evaluation on non-null executions) and probe guard retains full conjunction.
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
                final String below = planFrom(sql, triple[0]);
                Assert.assertTrue(sql + '\n' + below, below.contains("Conditional Filter"));
                Assert.assertTrue(sql + '\n' + below, below.contains(EXPECTED_ASYNC_FILTER) && below.contains("filter: c>=$0::int"));
                // The scan filter line itself must only carry c>=$0::int (guard retains full conjunction)
                Assert.assertFalse(sql + '\n' + below, below.contains("filter: (c>=$0::int and "));
                assertMatchesReferenceForBinds(sql, refSql,
                        s -> s.setInt(0, 1),
                        s -> s.setInt(0, Numbers.INT_NULL),
                        s -> s.setInt(0, 0),
                        s -> s.setInt(0, 2)
                );
            }

            // Runtime now() + concat on DIRECT RIGHT JOIN: concat dropped from scan filter, interval/cheap sibling kept
            setCurrentMicros(1_704_416_400_000_000L);
            final String nowConcat = "SELECT a.id, b.k FROM a " + equiRightJoin + " WHERE a.ts <= now() AND concat(a.s, '_x', a.s) != '' ORDER BY a.id, b.k";
            final String nowConcatRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s, a.ts FROM a " + equiRightJoin + " LIMIT 1_000_000_000) a WHERE a.ts <= now() AND concat(a.s, '_x', a.s) != '' ORDER BY a.id, a.k";
            final String nowConcatBelow = planFrom(nowConcat, "Hash Right Outer Join Light");
            Assert.assertTrue(nowConcatBelow, nowConcatBelow.contains("Conditional Filter"));
            Assert.assertFalse(nowConcatBelow, nowConcatBelow.contains("filter: (now()>=ts and "));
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
                        if (parallel) {
                            Assert.assertTrue(below, below.contains(jitMode == SqlJitMode.JIT_MODE_ENABLED ? EXPECTED_ASYNC_FILTER : "Async Filter"));
                        } else {
                            Assert.assertFalse(below, below.contains("Async"));
                        }
                        assertMatchesReferenceForBinds(sql, refSql,
                                s -> s.setInt(0, 1),
                                s -> s.setInt(0, Numbers.INT_NULL),
                                s -> s.setInt(0, 2)
                        );
                    }
                }

                // Positive and negative LIMIT above RIGHT JOIN with conditional scan filter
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
            Assert.assertTrue(coveringBelow, coveringBelow.contains("CoveringIndex"));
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
            Assert.assertTrue(indexedBelow, indexedBelow.contains("Index forward scan on: s"));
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

            // 1) t0 already carries an INNER JOIN ON predicate (t0.whereClause != null) alongside conditional WHERE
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

            // 2) LATEST ON t0: Conditional Filter must sit ABOVE LatestBy, never below it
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
            final String latestPlan = planFrom(latestSql, "Hash Right Outer Join Light");
            final int condIdx = latestPlan.indexOf("Conditional Filter");
            final int latestIdx = latestPlan.indexOf("LatestBy");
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

            // 3) SPLICE JOIN must NOT receive any Conditional Filter copy
            execute("CREATE TABLE ts_a (c INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ts_a VALUES (1, '2024-01-05T01:00:00.000000Z'), (NULL, '2024-01-05T02:00:00.000000Z')");
            execute("CREATE TABLE ts_b (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ts_b VALUES (10, '2024-01-05T01:30:00.000000Z'), (20, '2024-01-05T02:30:00.000000Z')");
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String spliceSql = "SELECT ts_a.c, ts_b.k FROM ts_a SPLICE JOIN ts_b WHERE ts_a.c = $1";
            assertQuery(spliceSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Conditional Filter");
            assertQuery(spliceSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .assertBinds(cases(
                            BindVarTuple.ok("1", "c\tk\n1\tnull\n1\t10\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", "c\tk\nnull\t10\nnull\t20\n", s -> s.setInt(0, Numbers.INT_NULL))
                    ));

            // 4) Shared CTE referenced both inside RIGHT JOIN (with conditional filter) and outside in UNION ALL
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

            // 5) Outer WHERE pushed into subquery containing RIGHT JOIN (moveWhereInsideSubQueries path)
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
    public void testInvalidCastRuntimeErrorDeferralAndLiveView() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            // Invalid timestamp bind on empty tables: probe catches cast error and falls back to unfiltered scan,
            // so the empty join returns 0 rows cleanly instead of throwing prematurely on the probe.
            execute("CREATE TABLE e0 (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE e2 (k INT)");
            final String emptySql = "SELECT count(*) FROM e0 RIGHT JOIN e2 ON e2.k = e0.k WHERE e0.ts >= $1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            assertQuery(emptySql)
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Filter");
            assertQuery(emptySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases(
                            BindVarTuple.ok("valid timestamp on empty tables", "count\n0\n", s -> s.setStr(0, "2024-01-05")),
                            BindVarTuple.ok("invalid timestamp on empty tables", "count\n0\n", s -> s.setStr(0, "not-a-timestamp"))
                    ));

            // Non-empty table with invalid timestamp bind still reports ImplicitCastException from the post-join filter.
            execute("INSERT INTO e2 VALUES (1)");
            assertQuery(emptySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases(
                            BindVarTuple.ok("valid timestamp on non-empty table", "count\n0\n", s -> s.setStr(0, "2024-01-05")),
                            BindVarTuple.fails("invalid timestamp on non-empty table", "inconvertible value", s -> s.setStr(0, "not-a-timestamp"))
                    ));

            // LiveView table read in RIGHT JOIN with conditional filter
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
    public void testMultiRightJoinConditionalNullExtensionFilters() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT)");
            execute("INSERT INTO t3 VALUES (1), (2), (NULL), (NULL)");
            // t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c
            // t0 scan gets Conditional Filter; intermediate t1 RIGHT JOIN gets O(1) Conditional Null-Extension Filter.
            // Project SYMBOL column t0.s to exercise symbol-table delegation through NullExtensionFilterRecordCursor.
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
                    .assertsPlanContaining(
                            "Conditional Null-Extension Filter guard: c=$0::int",
                            "Conditional Filter guard: c=$0::int"
                    );
            final String plan = explainPlan(sql);
            Assert.assertEquals(plan, 1, countOccurrences(plan, "Conditional Filter"));
            Assert.assertEquals(plan, 1, countOccurrences(plan, "Conditional Null-Extension Filter"));
            assertMatchesReferenceForBinds(sql, refSql,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2),
                    s -> s.setInt(0, 99),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            // Multi-RIGHT JOIN with two-bound predicate on t0: intermediate join uses O(1) Conditional Null-Extension Filter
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
            Assert.assertEquals(rangeMultiPlan, 1, countOccurrences(rangeMultiPlan, "Conditional Null-Extension Filter"));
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
    public void testMultiOuterJoinPrunedConditionalScanUsesNullExtensionFilter() throws Exception {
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

            // 1. Easiest trigger: 3-table star FULL/RIGHT joins with ILIKE on VARCHAR and STRING, plus VIEW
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
                        .assertsPlanContaining("Conditional Null-Extension Filter");
                assertQuery(pair[0])
                        .noLeakCheck()
                        .assertsPlanNotContaining("Conditional Filter");
                assertMatchesReferenceForBinds(pair[0], pair[1],
                        s -> s.setStr(0, "alpha%"),
                        s -> s.setStr(0, null),
                        s -> s.setStr(0, "beta%"),
                        s -> s.setStr(0, "no_match%")
                );
            }

            // 2. 4-table star FULL JOIN with multiple expensive lower() predicates (all pruned from s0 scan;
            //    intermediate joins use O(1) Conditional Null-Extension Filter instead of per-row Conditional Filter)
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            assertQuery(multiLowerSql)
                    .noLeakCheck()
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

            // 3. Guarded non-throwing expensive predicate: pruned from s0 scan (no Conditional Filter),
            //    while intermediate join uses O(1) Conditional Null-Extension Filter.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            assertQuery(guardedLowerSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Conditional Filter");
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

            // 4. Chain with final star (non-equi outerJoinExpression) exercises O(N) suffix-min isNullExtensionMatched:
            //    non-throwing pruned lower(s0.s) activates Conditional Null-Extension Filter; guarded potentially-throwing
            //    s0.s ILIKE $1 stays suppressed on intermediate joins (matching BASE guarded-throwing pruning).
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            assertQuery(chainEndStarSql)
                    .noLeakCheck()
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
            assertMatchesReferenceForBinds(chainEndStarGuardedIlikeSql, chainEndStarGuardedIlikeRef,
                    s -> s.setStr(0, "alpha%"),
                    s -> s.setStr(0, null)
            );

            // 5. Pruned ILIKE / non-equi predicates prevent O(U * N) NULL = NULL join blowup on unmatched intermediate rows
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
                // Without NullExtensionFilter on pruned ILIKE, 500 unmatched nf1 x 500 NULL nf2 executes > 250_000 checks.
                Assert.assertTrue("Expected O(U + N) checks (< 10_000), got " + breaker.getCheckCount(),
                        breaker.getCheckCount() < 10_000);
            }

            // Chained non-equi RIGHT JOIN with pruned a.k = $1 also prevents O(U * N) NULL = NULL blowup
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
    public void testMultiOuterJoinMixedAndMultiTableConditionalNullExtension() throws Exception {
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

            // 1. Mixed cheap + expensive on m0: m0 keeps only c=$0::int, m1 uses O(1) Conditional Null-Extension Filter.
            //    Critically, when $1=NULL and $2='alpha', m0's full guard rejects NULL and filters m0 on c=NULL,
            //    and m1's !hasMaster() drops NULL-extended rows (even though c=NULL would accept NULL).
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
            Assert.assertEquals(mixedPlan, 1, countOccurrences(mixedPlan, "Conditional Null-Extension Filter"));
            final String belowTopFilter = planFrom(mixedSql, "Hash Full Outer Join Light");
            Assert.assertTrue(belowTopFilter, belowTopFilter.contains("Conditional Null-Extension Filter guard: (c=$0::int and to_lowercase(s)=$1::string)"));
            Assert.assertFalse(belowTopFilter, belowTopFilter.contains("filter: (m0.c=$0::int and to_lowercase"));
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

            // 2. Multi-table upstream guards: both m0 and m1 (INNER JOIN ahead of RIGHT JOINs) filter conditionally.
            //    m2's wrapper must OR both guards (c=$0::int or v=$1::int), using each guard's own table metadata in EXPLAIN.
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
                    .assertsPlanContaining(
                            "Conditional Null-Extension Filter guard: c=$0::int or v=$1::int"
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

            // 3. One upstream table pruned (m0.s ILIKE $1) + one survived (m1.v = $2):
            //    m0 gets no Conditional Filter on its scan, while m2 gets an O(1) Conditional Null-Extension Filter
            //    combining m1's surviving guard and m0's pruned probe.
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
            Assert.assertEquals(onePrunedPlan, 1, countOccurrences(onePrunedPlan, "Conditional Filter"));
            Assert.assertEquals(onePrunedPlan, 1, countOccurrences(onePrunedPlan, "Conditional Null-Extension Filter"));
            Assert.assertTrue(onePrunedPlan, onePrunedPlan.contains("Conditional Null-Extension Filter guard: v=$1::int or "));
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
    public void testImpliedKeyOuterJoinPreservesJoinKeyFilterUnderNullExtensionFilter() throws Exception {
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
                    WHERE ik0.s ILIKE $1 AND ik0.ts >= $2
                    ORDER BY ik0.k, ik1.k, ik2.k, ik3.k
                    """,
                    """
                    SELECT ik0.c, ik0.k, ik1.k, ik2.k, ik3.k
                    FROM ik0
                    FULL JOIN ik1 ON ik1.v > ik0.v
                    INNER JOIN ik2 ON ik2.k = ik0.k AND ik1.k = ik0.k
                    FULL JOIN ik3 ON ik3.k = ik0.k
                    WHERE ik0.s ILIKE $1 AND ik0.ts >= $2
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
                    ) WHERE s ILIKE $1 AND ts >= $2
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
                    ) WHERE s ILIKE $1 AND ts >= $2
                    ORDER BY k, k1, k2, k3
                    """,
            };

            for (int q = 0; q < queries.length; q++) {
                final boolean isTwoBind = q >= 2;
                bindVariableService.clear();
                if (isTwoBind) {
                    bindVariableService.setStr(0, "row_%");
                    bindVariableService.setTimestamp(1, 1_704_412_800_000_000L);
                } else {
                    bindVariableService.setInt(0, 1);
                }
                assertQuery(queries[q])
                        .noLeakCheck()
                        .assertsPlanContaining("impliedKey: true", "Conditional Null-Extension Filter");

                // Without JoinKeyFilter, 100 NULL keys in ik1 x 200 rows in ik0 performs > 10_000 Phase 3 checks.
                // With impliedKeyJoinsMaster advanced across NullExtensionFilterRecordCursorFactory, Phase 3 is pruned (O(|M| + |S|)).
                try (RecordCursorFactory factory = select(queries[q])) {
                    for (int pass = 0; pass < 2; pass++) {
                        bindVariableService.clear();
                        if (isTwoBind) {
                            bindVariableService.setStr(0, pass == 0 ? "row_%" : null);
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
                                "Expected JoinKeyFilter Phase 3 pruning (< 2_000 checks) on query #" + q + " pass=" + pass + ", got " + breaker.getCheckCount(),
                                breaker.getCheckCount() < 2_000
                        );
                    }
                }

                if (isTwoBind) {
                    assertMatchesReferenceForBinds(queries[q], refQueries[q],
                            s -> {
                                s.setStr(0, "row_%");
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
    public void testNullExtensionProbeOrderConstFalseAndNestedIsolation() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Const-false RIGHT JOIN retains upstream throwing predicates (surviving, pruned, ImplicitCast,
            //    and JoinRecordMetadata subquery) as throwing-only probes while respecting WHERE short-circuit order.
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
                    // Surviving conditional scan filter on v1_t0 before const-false RIGHT JOIN
                    """
                    SELECT v1_t0.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM v1_t0
                    RIGHT JOIN v1_t1 ON v1_t1.id = v1_t0.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE dateadd($1, $2, v1_t0.ts) >= '2024-01-01'::TIMESTAMP AND v1_t2.c = $3
                    """,
                    // Pruned conditional scan filter on v1_t0 (non-equi join with v1_t0b) before const-false RIGHT JOIN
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
                    // Subquery JOIN before const-false RIGHT JOIN (projected through GenericRecordMetadata)
                    """
                    SELECT sub.id, v1_t1.id, v1_t2.id, v1_t3.id, v1_t4.id
                    FROM (SELECT * FROM v1_t0 a JOIN v1_t0b b ON b.bid = a.id) sub
                    RIGHT JOIN v1_t1 ON v1_t1.id = sub.id AND 1 = 0
                    INNER JOIN v1_t2 ON v1_t2.id = v1_t1.id
                    RIGHT JOIN v1_t3 ON v1_t3.id = v1_t2.id
                    FULL JOIN v1_t4 ON v1_t4.id = v1_t2.id
                    WHERE dateadd($1, $2, sub.ts) >= '2024-01-01'::TIMESTAMP AND v1_t2.c = $3
                    """,
                    // Subquery JOIN pruned via non-equi join before const-false RIGHT JOIN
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
            // Verify EXPLAIN skips throwing-only v1_t0 entry and prints only v1_t2's filter guard
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            assertQuery(constFalseThrowDateadd[0])
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Null-Extension Filter guard: c=$2::int");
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

            // ImplicitCastException on v1_t0.ts >= $1 before const-false RIGHT JOIN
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
                    Assert.fail("Expected ImplicitCastException after const-false RIGHT JOIN");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // Reversed WHERE order (v1_t2.c = $3 BEFORE dateadd): v1_t2.c = 1 short-circuits NULL -> 0 rows, no throw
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

            // 2. WHERE-order short-circuiting, abortLevel() disabling upstream scan filters, quadratic fanout guard,
            //    and non-constant filter with constant-false probe (coalesce(id, 0) = 1).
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

            // 2a. Normal WHERE order (v2_p0.c = $3 BEFORE v2_p1.ts >= $1): short-circuits before evaluating throwing
            //     v2_p1.ts >= 'not-a-timestamp', drops NULL-extended v2_p2(1), avoids leaking into INNER JOIN v2_p3.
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
                    },
                    s -> {
                        s.setStr(0, "not-a-timestamp");
                        s.setInt(1, 1);
                    }
            );

            // 2b. Normal WHERE order quadratic fanout guard: v2_f0.c = $3 short-circuits dateadd($1, $2, v2_f1.ts),
            //     dropping 100 unmatched v2_f2 rows before INNER JOIN v2_f3 (100 NULL rows) in O(N) checks.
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

            // 2c. Reversed WHERE order (dateadd BEFORE v2_p0.c = $3) with non-empty v2_p0=(1,2) matching v2_p2=(1):
            //     abortLevel() disables v2_p0's scan filter too so v2_p0 still matches v2_p2 and INNER JOIN v2_p3
            //     produces 0 rows without evaluating v2_p0.ts <= v2_p3.s ('not-a-timestamp').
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

            // 2d. Non-constant filter whose NullRecord probe folds to constant FALSE (((c = $3 AND id = 1) OR false)):
            //     stays wrapped in ConditionalScanFilterRecordCursorFactory so abortLevel() disables it when dateadd throws.
            //     - Non-empty v2_p0=(1,2): matches v2_p2=(1) -> 0 rows, NO spurious CairoException.
            //     - Empty v2_p0_empty: genuine unmatched v2_p2=(1) matches v2_p1=(NULL) -> throws CairoException.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Conditional Filter");
            assertMatchesReferenceForBinds(nonConstFoldedProbeSql, nonConstFoldedProbeRef,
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
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException with empty v2_p0_empty and non-constant const-false probe");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // 3. Nested generateJoins() inside a pushed negative LIMIT subquery must NOT clobber lastCondScan*.
            execute("CREATE TABLE v3_t0 (id INT, c INT)");
            execute("CREATE TABLE v3_t1 (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE v3_t2 (id INT)");
            execute("INSERT INTO v3_t2 VALUES (1)");
            execute("CREATE TABLE v3_t3 (id INT)");
            execute("INSERT INTO v3_t3 VALUES (1)");

            // 3a. Multi-table throwing v3_t1 + surviving v3_t0.c = $3: projecting ts, v with ORDER BY ts, v
            //     pushes Encode sort light lo: directly above v3_t1's Conditional Filter so generateJoins()
            //     runs nested inside generateQuery(v3_t1) after recordConditionalScanGuard().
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Encode sort light lo:");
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
                    Assert.fail("Expected CairoException when negative LIMIT subquery runs inside generateJoins");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // 3b. Single-table surviving v3_t1.v = $1 with pushed Encode sort light lo: subquery:
            //     Conditional Null-Extension Filter must be preserved (lastCondScan* not clobbered).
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Encode sort light lo:");
            assertMatchesReferenceForBinds(nestedLimitGuardSql, nestedLimitGuardRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            // 4. Pruned (RESCANNED via non-equi RIGHT JOIN) conditional scan whose probe folds to constant TRUE
            //    must NOT emit a useless Null-Extension Filter, and when paired with a retained throwing-only probe
            //    after const-false RIGHT JOIN it rolls back the compiled throwing-only probe cleanly without wrapping.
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
                    .assertsPlanNotContaining("Null-Extension Filter");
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
                    .assertsPlanNotContaining("Null-Extension Filter");
            try (RecordCursorFactory factory = select(rollbackThrowingOnlySql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "Alpha");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException after rollback of throwing-only probe with folded-true candidate");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }
        });
    }

    @Test
    public void testNullExtensionGuardedAndRuntimeConstProbesPreserveErrorsAndMemoryLimit() throws Exception {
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

            // 1. P1a: pruned guarded potentially-throwing predicates on g0_empty (STRING->INT, STRING->TIMESTAMP,
            //    regex, ILIKE, both Hash and NestedLoop) must NOT activate NullExtensionFilter on g1.
            //    Using empty g0_empty ensures all g1 rows are unmatched (!hasMaster()), so a wrongful wrapper would swallow the error.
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
                        .assertsPlanNotContaining("Conditional Null-Extension Filter");
                try (RecordCursorFactory factory = select(sql)) {
                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, Numbers.INT_NULL);
                    bindVariableService.setStr(2, bind3);
                    try {
                        countFactoryRows(factory);
                        Assert.fail("Expected CairoException on NULL stride for: " + sql);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                    }
                }
            }

            // Mixed matched + throwing unmatched row in g1 must still throw ImplicitCastException, not silently return 1 row
            final String p1aDecimalSql = """
                    SELECT g0.id, g1.id, g2.id FROM g0
                    RIGHT JOIN g1 ON g1.id = g0.id
                    FULL JOIN g2 ON g2.id = g0.id
                    WHERE (cast(g1.s as decimal(10, 2)) = 1.00m OR $1 = 0) AND g0.v = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "1");
            try (RecordCursorFactory factory = select(p1aDecimalSql)) {
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException for bad decimal row in g1");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 2. P2: guarded potentially-throwing access-path filter on designated-timestamp g0_ts_empty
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(p2DateaddSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "2024-01-01");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException on NULL stride for P2");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // P2 with a later non-throwing filter activator g_extra.c = $3:
            // g0_ts_empty stays throwing-only (never activates filtering even when its own probe returns PROBE_FILTER
            // while g_extra.c = NULL passes!) and still aborts g_extra when g0_ts_empty.ts >= 'bad-ts' throws.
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
                // Bad timestamp on g0_ts_empty (order 1) must NOT be swallowed by g_extra.c = 99 (order 2)
                bindVariableService.clear();
                bindVariableService.setInt(0, 0);
                bindVariableService.setStr(1, "not-a-timestamp");
                bindVariableService.setInt(2, 99);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from g0_ts_empty.ts >= 'not-a-timestamp'");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }

                // Candidate 6 (FLAG_THROWING_ONLY guard in NullExtensionProbeState.evaluateEntry):
                // g0_ts_empty.ts >= '2024-01-01' returns PROBE_FILTER on NULL while real activator g_extra.c = NULL
                // returns PROBE_PASS. Throwing-only entry must NOT set firstCachedFilterEntry and drop g1=(2,'bad')!
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setStr(1, "2024-01-01");
                bindVariableService.setInt(2, Numbers.INT_NULL);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from g1=(2,'bad') when real activator g_extra.c=NULL passes");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // Later non-equi ON guard on g3 after intermediate RIGHT JOIN g1:
            // g0's throwing dateadd (WHERE order 0) must stay throwing-only and still abort g_extra.c = $3 (order 1)
            // when $2 = INT_NULL, while g0's throwing predicate alone does not activate filtering on g1.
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException from g0 dateadd ahead of g_extra.c under later ON guard");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // 3. P3: guarded runtime-constant-folded predicate must NOT activate NullExtensionFilter on g1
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(p3Sql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 0);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException on NULL stride for P3");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // 4. P4: compound guarded AND (surviving non-throwing leaf + pruned guarded-throwing leaf), both orders
            //    and both over-factory and designated-timestamp table-query paths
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
                    .assertsPlanContaining("Conditional Null-Extension Filter guard: a=$2::int");
            try (RecordCursorFactory factory = select(p4ForwardSql)) {
                // $3 = INT_NULL passes stripped probe a=$2::int -> row reaches dateadd and throws
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "1");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException for P4 forward when $3=INT_NULL");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }

                // $3 = 99 rejects NULL on stripped probe a=$2::int -> filters !hasMaster() (matches BASE)
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 99);
                bindVariableService.setStr(3, "1");
                Assert.assertEquals(0, countFactoryRows(factory));

                // $4 = 'not-an-int' throws in guard probe -> abortLevel() preserves dateadd error
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException for P4 forward when $4='not-an-int'");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // Reversed P4: guarded-throwing g0.v = $4 BEFORE surviving non-throwing g0.a = $3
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
                // Valid dateadd, throwing $4='not-an-int', rejecting $3=99 -> guard returns PROBE_THREW -> throws ImplicitCastException
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setInt(2, 99);
                bindVariableService.setStr(3, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException for P4 reversed when $4='not-an-int'");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }

                // Throwing dateadd, valid $4='1', passing $3=INT_NULL -> stripped probe passes -> throws CairoException
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "1");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException for P4 reversed when $3=INT_NULL");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // Designated-timestamp table-query P4: non-throwing g0_ts.ts >= $3 (TIMESTAMP) + guarded-throwing g0_ts.v = $4 (STRING)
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException for table-query P4 when $3=LONG_NULL");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // 5. P1b: short-circuited guarded json_extract must NOT run during NullExtensionFilter probe and OOM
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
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

                // 1) Native Parquet partitions: filtered delegate prunes row groups for non-null $1,
                // while unfiltered delegate scans all row groups when $1 is NULL!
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
                        final String nativePlan = planFrom(nativePqSql, "Hash Right Outer Join Light");
                        Assert.assertTrue(nativePlan, nativePlan.contains("Conditional Filter"));
                        Assert.assertTrue(nativePlan, nativePlan.contains(
                                jitMode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter"
                        ));
                        // Two Frame forward scan children (filtered Parquet-pruned + unfiltered fallback)
                        // prove generateConditionalTableQuery() took the Parquet row-group pruning path.
                        Assert.assertEquals(nativePlan, 2, countOccurrences(nativePlan, "Frame forward scan on: pq_nat"));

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

                // 2) read_parquet(): must NOT mutate shared read_parquet pushdown state across non-null / NULL opens!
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
                    final String pqPlan = planFrom(readPqSql, "Hash Right Outer Join Light");
                    Assert.assertTrue(pqPlan, pqPlan.contains("Conditional Filter"));

                    // Verify on a single compiled factory: non-null -> NULL -> non-null produces exact rows
                    // and skips 0 row groups (proving read_parquet() did not mutate shared pushdown state).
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

    private static void assertReferencePlanHasNoConditionalFilter(String refSql) throws SqlException {
        final String refPlan = explainPlan(refSql);
        Assert.assertFalse("Reference query must not take Conditional Filter path: " + refSql + '\n' + refPlan,
                refPlan.contains("Conditional Filter") || refPlan.contains("Null-Extension Filter"));
        if (refPlan.contains("Empty table")) {
            return;
        }
        final int limitIdx = refPlan.indexOf("Limit value: 1000000000");
        Assert.assertTrue("Reference query must carry post-join LIMIT fence: " + refSql + '\n' + refPlan,
                limitIdx >= 0);
        final int joinIdx = refPlan.indexOf("Join");
        Assert.assertTrue("Reference query LIMIT must sit above the join: " + refSql + '\n' + refPlan,
                joinIdx > limitIdx);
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
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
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
}
