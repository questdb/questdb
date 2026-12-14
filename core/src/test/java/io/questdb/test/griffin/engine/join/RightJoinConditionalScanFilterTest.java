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
import io.questdb.griffin.engine.join.NullExtensionFilterRecordCursorFactory;
import io.questdb.griffin.engine.join.NullExtensionProbeScopeRecordCursorFactory;
import io.questdb.griffin.engine.join.NullExtensionProbeState;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.join.OuterJoinRecordSource;
import io.questdb.griffin.engine.table.ConditionalScanFilterRecordCursorFactory;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.QueryModelWrapper;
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
    public void testFactoryCapabilityContract() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL INDEX TYPE POSTING INCLUDE (k, c), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t0 VALUES (1, 0, 'a', '2024-01-05T01:00:00.000000Z'), (NULL, 1, NULL, '2024-01-06T01:00:00.000000Z')");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (0), (1), (9)");

            // 1) Pure interval conditional scan: exposes materialized page frames (supportsPageFrameCursor == true),
            //    never advertises filter stealing, time frames, or a table token.
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            bindVariableService.setStr(1, "2024-01-05T23:59:59.000000Z");
            try (RecordCursorFactory root = select("SELECT t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.ts >= $1 AND t0.ts <= $2")) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsFilterStealing());
                Assert.assertFalse(cond.supportsTimeFrameCursor());
                Assert.assertFalse(cond.supportsConcurrentTimeFrameCursor());
                Assert.assertNull(cond.getTableToken());
                Assert.assertNull(cond.getBaseFactory());
                Assert.assertTrue(cond.isStableWithinExecution());
                Assert.assertTrue(cond.supportsPageFrameCursor());
                Assert.assertTrue(cond.producesMaterializedPageFrames());
                Assert.assertFalse(cond.usesCompiledFilter());
                Assert.assertFalse(cond.usesIndex());
                cond.changePageFrameSizes(16, 64);
                try (PageFrameCursor pfc = cond.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                    Assert.assertNotNull(pfc);
                    Assert.assertNotNull(pfc.next());
                }
            }

            // 2) CoveringIndex conditional scan: producesMaterializedPageFrames == false -> supportsPageFrameCursor == false!
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            try (RecordCursorFactory root = select("SELECT t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.s = $1")) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsFilterStealing());
                Assert.assertFalse(cond.supportsTimeFrameCursor());
                Assert.assertFalse(cond.supportsPageFrameCursor());
                Assert.assertFalse(cond.producesMaterializedPageFrames());
                Assert.assertFalse(cond.usesCompiledFilter());
                Assert.assertFalse(cond.usesIndex());
                Assert.assertNull(cond.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC));
            }

            // 3) Async JIT conditional scan: supportsPageFrameCursor == false, usesCompiledFilter == true.
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try (RecordCursorFactory root = select("SELECT t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = $1")) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsFilterStealing());
                Assert.assertFalse(cond.supportsTimeFrameCursor());
                Assert.assertFalse(cond.supportsPageFrameCursor());
                Assert.assertEquals(JitUtil.isJitSupported(), cond.usesCompiledFilter());
                Assert.assertFalse(cond.usesIndex());
                Assert.assertNull(cond.getTableToken());
            }

            // 4) Serial fallback conditional scan: supportsPageFrameCursor == false, usesCompiledFilter == false.
            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                sqlExecutionContext.setParallelFilterEnabled(false);
                try (RecordCursorFactory root = select("SELECT t0.k, t2.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = $1")) {
                    final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                    Assert.assertNotNull(cond);
                    Assert.assertFalse(cond.supportsFilterStealing());
                    Assert.assertFalse(cond.supportsTimeFrameCursor());
                    Assert.assertFalse(cond.supportsPageFrameCursor());
                    Assert.assertFalse(cond.usesCompiledFilter());
                    Assert.assertFalse(cond.usesIndex());
                    Assert.assertNull(cond.getTableToken());
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
            }

            // 5) Two-branch non-covering indexed symbol scan: usesIndex == true, usesCompiledFilter == false.
            execute("CREATE TABLE t0_idx (c INT, k INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t0_idx VALUES (1, 0, 'a', '2024-01-05T01:00:00.000000Z'), (2, 1, 'b', '2024-01-06T01:00:00.000000Z')");
            execute("CREATE TABLE t1 (k INT)");
            execute("INSERT INTO t1 VALUES (0), (1)");
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            try (RecordCursorFactory root = select("SELECT t0_idx.k, t2.k FROM t0_idx RIGHT JOIN t2 ON t2.k = t0_idx.k WHERE t0_idx.s = $1")) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsFilterStealing());
                Assert.assertFalse(cond.supportsTimeFrameCursor());
                Assert.assertFalse(cond.supportsPageFrameCursor());
                Assert.assertFalse(cond.usesCompiledFilter());
                Assert.assertTrue(cond.usesIndex());
                Assert.assertNull(cond.getTableToken());
            }

            // 6) Serial conditional scan over indexed DeferredSingleSymbolFilterPageFrame base
            //    (INNER JOIN ON pushes t0_idx.s = 'a' into t0_idx.whereClause, so conditional WHERE
            //    wraps the indexed base in serial mode with filtered == null): must report usesIndex == true.
            final String serialIndexedOnSql = "SELECT t0_idx.k, t1.k, t2.k FROM t0_idx JOIN t1 ON t1.k = t0_idx.k AND t0_idx.s = 'a'"
                    + " RIGHT JOIN t2 ON t2.k = t0_idx.k WHERE t0_idx.c = $1 ORDER BY t2.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(serialIndexedOnSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Filter", "DeferredSingleSymbolFilterPageFrame");
            try (RecordCursorFactory root = select(serialIndexedOnSql)) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsFilterStealing());
                Assert.assertFalse(cond.supportsTimeFrameCursor());
                Assert.assertFalse(cond.supportsPageFrameCursor());
                Assert.assertFalse(cond.usesCompiledFilter());
                Assert.assertTrue(cond.usesIndex());
                Assert.assertNull(cond.getTableToken());
            }
            assertQuery(serialIndexedOnSql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("1", "k\tk1\tk2\n0\t0\t0\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", "k\tk1\tk2\nnull\tnull\t1\nnull\tnull\t9\n", s -> s.setInt(0, Numbers.INT_NULL)),
                            BindVarTuple.ok("1 again", "k\tk1\tk2\n0\t0\t0\n", s -> s.setInt(0, 1))
                    ));

            // 7) Serial conditional scan over indexed IN-list (FilterOnValues) and indexed LATEST ON bases.
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try (RecordCursorFactory root = select(
                    "SELECT sub.k, t2.k FROM (SELECT * FROM t0_idx WHERE s IN ('a', 'b')) sub"
                            + " RIGHT JOIN t2 ON t2.k = sub.k WHERE sub.c = $1"
            )) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsPageFrameCursor());
                Assert.assertFalse(cond.usesCompiledFilter());
                Assert.assertTrue(cond.usesIndex());
            }

            execute("CREATE TABLE tl_idx (c INT, k SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tl_idx VALUES (1, 'a', '2024-01-05T01:00:00.000000Z'), (2, 'b', '2024-01-05T02:00:00.000000Z')");
            execute("CREATE TABLE tr_idx (k SYMBOL)");
            execute("INSERT INTO tr_idx VALUES ('a'), ('b'), ('z')");
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try (RecordCursorFactory root = select(
                    "SELECT tl.c, tl.k, tr.k FROM (SELECT * FROM tl_idx LATEST ON ts PARTITION BY k) tl"
                            + " RIGHT JOIN tr_idx tr ON tr.k = tl.k WHERE tl.c = $1"
            )) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsPageFrameCursor());
                Assert.assertFalse(cond.usesCompiledFilter());
                Assert.assertTrue(cond.usesIndex());
            }

            // 8) Serial conditional scan over JIT-compiled subquery base: must propagate unfiltered.usesCompiledFilter().
            final String serialJitSubSql = "SELECT sub.k, t2.k FROM (SELECT * FROM t0_idx WHERE c > 0) sub"
                    + " RIGHT JOIN t2 ON t2.k = sub.k WHERE sub.k = $1 ORDER BY t2.k";
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            try (RecordCursorFactory root = select(serialJitSubSql)) {
                final ConditionalScanFilterRecordCursorFactory cond = findConditionalFactory(root);
                Assert.assertNotNull(cond);
                Assert.assertFalse(cond.supportsFilterStealing());
                Assert.assertFalse(cond.supportsTimeFrameCursor());
                Assert.assertFalse(cond.supportsPageFrameCursor());
                Assert.assertEquals(JitUtil.isJitSupported(), cond.usesCompiledFilter());
                Assert.assertFalse(cond.usesIndex());
                Assert.assertNull(cond.getTableToken());
            }
            assertQuery(serialJitSubSql)
                    .noLeakCheck()
                    .assertBinds(cases(
                            BindVarTuple.ok("0", "k\tk1\n0\t0\n", s -> s.setInt(0, 0)),
                            BindVarTuple.ok("NULL", "k\tk1\nnull\t9\n", s -> s.setInt(0, Numbers.INT_NULL)),
                            BindVarTuple.ok("0 again", "k\tk1\n0\t0\n", s -> s.setInt(0, 0))
                    ));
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
    public void testJoinedSubqueryAndViewWithSurvivingOuterConditionalFilter() throws Exception {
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

            // 1. Plain joined subquery ahead of star RIGHT JOINs with surviving outer conditional scan filter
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Conditional Filter");
            try (RecordCursorFactory factory = select(subSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                // t1 has (0), (1), (5); with c=1 only k=0 matches sub -> 1 matched row, 2 !hasMaster() dropped
                Assert.assertEquals(1, countFactoryRows(nefs.getQuick(0)));
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                Assert.assertEquals(3, countFactoryRows(nefs.getQuick(0)));
            }
            assertMatchesReferenceForBinds(subSql, subRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // 2. View wrapping inner join ahead of star FULL JOINs with surviving outer conditional filter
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            assertMatchesReferenceForBinds(viewSql, viewRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // 3. Joined subquery with BOTH its own inner conditional filter AND a surviving outer conditional filter:
            //    outer Null-Extension Filter must be guarded by the outer filter (k=$1::int), not the inner one (c=$0::int).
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
                    .assertsPlanContaining("Conditional Null-Extension Filter guard: k=$1::int");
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
    public void testMultiOuterJoinStackedWrappersAndCacheReset() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT)");
            execute("INSERT INTO t3 VALUES (0), (1), (9), (NULL), (NULL)");
            execute("CREATE TABLE t4 (k INT)");
            execute("INSERT INTO t4 VALUES (0), (2), (NULL), (NULL)");

            // 1. Poison pooled SqlOptimiser's nullExtensionMinRefByExecPos[1] = 1 via a 3-table linear RIGHT JOIN
            //    (with plain constant WHERE) and a 4-table linear RIGHT JOIN, then compile 4-table star RIGHT/FULL
            //    joins (B = 3) on the SAME compiler and verify BOTH stacked Conditional Null-Extension Filters survive.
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
            // Compile linear poison queries on the shared compiler before star4RightSql
            explainPlan(linearPoison3Sql);
            explainPlan(linearPoison4Sql);
            final String star4RightPlan = explainPlan(star4RightSql);
            Assert.assertEquals(star4RightPlan, 1, countOccurrences(star4RightPlan, "Conditional Filter"));
            Assert.assertEquals(star4RightPlan, 2, countOccurrences(star4RightPlan, "Conditional Null-Extension Filter"));
            try (RecordCursorFactory factory = select(star4RightSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(2, nefs.size());
                // With $1=1, t0 has k=0,3 -> t1 matches only k=0 (1 row), t2 matches only k=0 (1 row);
                // unmatched t1 (k=1,5) and t2 (k=1,2,9) must be dropped at both wrappers.
                Assert.assertEquals(1, countFactoryRows(nefs.getQuick(0)));
                Assert.assertEquals(1, countFactoryRows(nefs.getQuick(1)));
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                Assert.assertTrue(countFactoryRows(nefs.getQuick(0)) > 1);
                Assert.assertTrue(countFactoryRows(nefs.getQuick(1)) > 1);
            }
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
            Assert.assertEquals(star4FullPlan, 2, countOccurrences(star4FullPlan, "Conditional Null-Extension Filter"));
            assertMatchesReferenceForBinds(star4FullSql, star4FullRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // 2. Single-query multi-level UNION ALL combining linear and star 3-table RIGHT JOINs (both orders):
            //    verifies precomputeNullingJoinAnchors() invalidates nullExtensionMatchedAnchorPos between levels.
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
            Assert.assertEquals(linStarPlan, 1, countOccurrences(linStarPlan, "Conditional Null-Extension Filter"));
            final String starLinPlan = explainPlan(unionStarThenLinearSql);
            Assert.assertEquals(starLinPlan, 1, countOccurrences(starLinPlan, "Conditional Null-Extension Filter"));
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
    public void testMultiTableGuardErrorDeferralAndProbeMemoization() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ce0 (id INT, c INT)");
            execute("CREATE TABLE ce1 (id INT, v INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ce2 (id INT)");
            execute("INSERT INTO ce2 VALUES (1)");
            execute("CREATE TABLE ce3 (id INT)");

            // 1. Multi-table upstream guards where ce1 throws CairoException (NULL dateadd stride) while ce0 rejects NULL:
            //    both join orders (ce0 INNER ce1 and ce1 INNER ce0), intermediate FULL JOIN, CROSS JOIN, pruned non-equi ce1,
            //    and runtime-constant-folded throwing ce1 must defer to post-join WHERE and report the CairoException.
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
                    // Pruned non-equi ce1 scan filter + surviving ce0 scan filter: pruned throwing probe still defers error
                    """
                    SELECT ce0.id, ce1.id, ce2.id, ce3.id
                    FROM ce0
                    INNER JOIN ce1 ON ce1.id > ce0.id
                    RIGHT JOIN ce2 ON ce2.id = ce0.id
                    FULL JOIN ce3 ON ce3.id = ce0.id
                    WHERE dateadd($1, $2, ce1.ts) >= '2024-01-01'::TIMESTAMP AND ce0.c = $3
                    """,
                    // Runtime-constant-folded throwing ce1 predicate + surviving ce0 scan filter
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
                    // Valid stride -> actively filters !hasMaster() row from ce2 (0 rows out of NullExtensionFilter)
                    final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                    Assert.assertEquals(sql, 1, nefs.size());
                    Assert.assertEquals(sql, 0, countFactoryRows(nefs.getQuick(0)));

                    // NULL stride -> probe throws -> NullExtensionFilter aborts -> post-join WHERE throws CairoException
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

            // Unconditional folded-false ce0 + throwing ce1: Null-Extension Filter attaches probeState despite
            // isUnconditional=true, filtering on valid stride (0 rows) and aborting on NULL stride (1 row out of wrapper),
            // while the overall query matches reference (0 rows because AndFunctionFactory folds post-join WHERE to false).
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
            try (RecordCursorFactory factory = select(foldedPlusThrowingSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                Assert.assertEquals(1, countFactoryRows(nefs.getQuick(0)));
            }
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

            // Prefix-scoped throw deferral (both 1-wrapper trailing pruned probe and 2-wrapper intermediate stack):
            // 1) When pfx0=(1, 2) matches pfx2=(1), abortLevel() disables pfx0's scan filter too so pfx0 still
            //    matches pfx2 and INNER JOIN pfx1(NULL) produces 0 rows without throwing (matching reference).
            // 2) When pfx0 is empty, pfx2=(1) genuinely NULL-extends -> INNER JOIN pfx1(NULL) matches -> throws CairoException.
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
            try (RecordCursorFactory factory = select(prefixThrowTwoWrappersSql)) {
                Assert.assertEquals(2, findNullExtensionFilterFactories(factory).size());
            }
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

            // Empty pfx0_empty + same 2-wrapper query: NULL-extended pfx2=(1) genuinely matches pfx1(NULL) and throws
            final String prefixThrowEmptySql = prefixThrowTwoWrappersSql.replace("pfx0", "pfx0_empty");
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(prefixThrowEmptySql)) {
                Assert.assertEquals(2, findNullExtensionFilterFactories(factory).size());
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException on NULL stride with empty pfx0_empty");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // B = 3 stacked wrappers (nefs.size() == 2) with pruned throwing dateadd + surviving ce0.c = $3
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
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(2, nefs.size());
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException on NULL stride for stacked B=3 pruned throwing probe");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // Two potentially-throwing guards sharing one NullExtensionProbeState: guard0 throws while guard1 filters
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
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "2024-01-01");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException when first of two throwing guards throws");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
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
                    Assert.fail("Expected ImplicitCastException when first of two timestamp guards throws");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // Straddling multi-conjunct tables (ce0_ts has [min=0, max=2] and ce1 has [min=1, max=3]):
            // conjunct 0 passes on NULL (OR ce0_ts.ts IS NULL), conjunct 1 (ce1) throws on NULL stride,
            // conjunct 2 (ce0_ts.id = $5) rejects NULL, and conjunct 3 (ce1.v = $6) keeps ce1's maxWhereOrder
            // after ce0_ts. ce0_ts evaluates first (min=0 < 1) and returns PROBE_FILTER, then stays at the head
            // of filterEvalOrder with maxWhereOrder(2) >= ce1.minWhereOrder(1) so ce1 MUST still be checked and abort.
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
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected CairoException when middle throwing predicate straddles first table's WHERE span");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // Trailing non-throwing pruned probe after the last marked wrapper is freed and skipped at flush time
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

            // COND_SCAN_UNCONDITIONAL + non-throwing pruned ARRAY predicate (skipped at compile time when dominated)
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

            // 2. ImplicitCastException deferral on ce1.ts >= $1 and ce1.v = $1 paired with ce0.c = $2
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
                    Assert.fail("Expected ImplicitCastException on invalid timestamp string");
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
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected ImplicitCastException on invalid int string");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 3. Per-execution probe memoization: stacked NullExtensionFilterRecordCursorFactory wrappers + upstream
            //    ConditionalScanFilterRecordCursorFactory instances share one NullExtensionProbeState so each guard's
            //    probeFilter evaluates at most once per getCursor() across PASS, FILTER, and THREW outcomes.
            final AtomicInteger evals0 = new AtomicInteger();
            final AtomicInteger evals1 = new AtomicInteger();
            final AtomicInteger mode = new AtomicInteger(0); // 0=PASS, 1=FILTER, 2=THREW
            final BooleanFunction probe0 = new BooleanFunction() {
                @Override
                public boolean getBool(Record rec) {
                    evals0.incrementAndGet();
                    final int m = mode.get();
                    if (m == 2) {
                        throw ImplicitCastException.inconvertibleValue("bad", ColumnType.STRING, ColumnType.INT);
                    }
                    return m == 0; // true -> PROBE_PASS, false -> PROBE_FILTER
                }
            };
            final BooleanFunction probe1 = new BooleanFunction() {
                @Override
                public boolean getBool(Record rec) {
                    evals1.incrementAndGet();
                    return true; // PROBE_PASS
                }
            };
            execute("CREATE TABLE pm (k INT)");
            execute("INSERT INTO pm VALUES (1), (2)");
            try (
                    RecordCursorFactory scan0 = select("SELECT k FROM pm");
                    RecordCursorFactory scan1 = select("SELECT k FROM pm");
                    RecordCursorFactory joinBase = select("SELECT a.k, b.k FROM pm a RIGHT JOIN pm b ON b.k = a.k");
                    ConditionalScanFilterRecordCursorFactory guard0 = new ConditionalScanFilterRecordCursorFactory(
                            scan0,
                            new BooleanFunction() {
                                @Override
                                public boolean getBool(Record rec) {
                                    return true;
                                }
                            },
                            probe0,
                            NullRecordFactory.getInstance(scan0.getMetadata()),
                            false
                    );
                    ConditionalScanFilterRecordCursorFactory guard1 = new ConditionalScanFilterRecordCursorFactory(
                            scan1,
                            new BooleanFunction() {
                                @Override
                                public boolean getBool(Record rec) {
                                    return true;
                                }
                            },
                            probe1,
                            NullRecordFactory.getInstance(scan1.getMetadata()),
                            true
                    )
            ) {
                final OuterJoinRecordSource ojs = findOuterJoinSource(joinBase);
                Assert.assertNotNull(ojs);
                final NullExtensionProbeState state = new NullExtensionProbeState();
                state.addGuard(guard0, 0, 0);
                state.addGuard(guard1, 1, 1);

                // Wire guard0 and guard1 directly inside w1's base so w3.getCursor() exercises BOTH
                // wrapper memoization AND upstream ConditionalScanFilterRecordCursorFactory cachedProbeState reuse
                // (including guard0.disableForCurrentExecution() on THREW).
                final RecordCursorFactory wiredBase = new AbstractRecordCursorFactory(joinBase.getMetadata()) {
                    @Override
                    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
                        try (
                                RecordCursor c0 = guard0.getCursor(executionContext);
                                RecordCursor c1 = guard1.getCursor(executionContext)
                        ) {
                            while (c0.hasNext()) {
                                // drain
                            }
                            while (c1.hasNext()) {
                                // drain
                            }
                        }
                        return joinBase.getCursor(executionContext);
                    }

                    @Override
                    public boolean recordCursorSupportsRandomAccess() {
                        return false;
                    }
                };

                // Stack 3 wrappers sharing `state` (prefix lengths 1, 2, 2)
                final NullExtensionFilterRecordCursorFactory w1 =
                        new NullExtensionFilterRecordCursorFactory(wiredBase, ojs, state, 1, Integer.MAX_VALUE, 0, 0);
                final NullExtensionFilterRecordCursorFactory w2 =
                        new NullExtensionFilterRecordCursorFactory(w1, ojs, state, 2, Integer.MAX_VALUE, 0, 0);
                final NullExtensionFilterRecordCursorFactory w3 =
                        new NullExtensionFilterRecordCursorFactory(w2, ojs, state, 2, Integer.MAX_VALUE, 0, 0);

                // Pass 1 (mode=0 PASS): 3 wrappers + guard0/guard1 evaluate each guard ONCE (not 2x or 4x)
                mode.set(0);
                evals0.set(0);
                evals1.set(0);
                try (RecordCursor c = w3.getCursor(sqlExecutionContext)) {
                    while (c.hasNext()) {
                        // drain
                    }
                }
                Assert.assertEquals(1, evals0.get());
                Assert.assertEquals(1, evals1.get());

                // Pass 2 (mode=1 FILTER): guard0 short-circuits all 3 wrappers -> guard0 ONCE, guard1 ONCE (only inside scan)
                mode.set(1);
                evals0.set(0);
                evals1.set(0);
                try (RecordCursor c = w3.getCursor(sqlExecutionContext)) {
                    while (c.hasNext()) {
                        // drain
                    }
                }
                Assert.assertEquals(1, evals0.get());
                Assert.assertEquals(1, evals1.get());

                // Pass 3 (mode=2 THREW): guard0 throws once -> abortLevel() disables both guard0 and guard1
                // so neither guard re-evaluates its probe when wiredBase opens them!
                mode.set(2);
                evals0.set(0);
                evals1.set(0);
                try (RecordCursor c = w3.getCursor(sqlExecutionContext)) {
                    while (c.hasNext()) {
                        // drain
                    }
                }
                Assert.assertEquals(1, evals0.get());
                Assert.assertEquals(0, evals1.get());

                // Verify cursor metadata, collectFrameMemoryPools, evaluateProbeCached reuse, + truncateEntries() cleanup
                mode.set(1);
                try (RecordCursor c = w3.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(-1, c.size());
                    Assert.assertEquals(0, c.preComputedStateSize());
                    c.collectFrameMemoryPools(new ObjList<>());
                }
                evals0.set(0);
                mode.set(1);
                Assert.assertEquals(ConditionalScanFilterRecordCursorFactory.PROBE_FILTER, guard0.evaluateAndCacheProbe(sqlExecutionContext));
                Assert.assertEquals(ConditionalScanFilterRecordCursorFactory.PROBE_FILTER, guard0.evaluateAndCacheProbe(sqlExecutionContext));
                Assert.assertEquals(1, evals0.get());
                guard0.clearCachedProbeState();
                final AtomicInteger closedCount = new AtomicInteger();
                state.addPrunedProbe(
                        new BooleanFunction() {
                            @Override
                            public void close() {
                                closedCount.incrementAndGet();
                            }

                            @Override
                            public boolean getBool(Record rec) {
                                return true;
                            }
                        },
                        NullRecordFactory.getInstance(scan0.getMetadata()),
                        null,
                        false,
                        true,
                        2,
                        2
                );
                Assert.assertEquals(3, state.getEntryCount());
                Assert.assertNull(state.truncateEntries(null, 2));
                Assert.assertEquals(2, state.getEntryCount());
                Assert.assertEquals(1, closedCount.get());
                Assert.assertTrue(state.hasFilterEntry(2));
                Assert.assertNull(state.truncateEntries(null, 0));
                Assert.assertEquals(0, state.getEntryCount());
                Assert.assertFalse(state.hasFilterEntry(1));
                // Note: joinBase/scan0/scan1 closed by try-with-resources; do not close w3 since joinBase is owned by try-with-resources
            }

            // Real SQL memoization verification: 4-table (2 wrappers) and 6-table (4 wrappers) star RIGHT JOINs
            // with a custom BindVariableService confirm $1 probe fetch count is O(1) and independent of B.
            execute("CREATE TABLE ce5 (id INT)");
            execute("CREATE TABLE ce6 (id INT)");
            final AtomicInteger bindFetches = new AtomicInteger();
            final BindVariableServiceImpl countingBinds = new BindVariableServiceImpl(configuration) {
                @Override
                public Function getFunction(int index) {
                    final Function fn = super.getFunction(index);
                    if (index != 0 || fn == null) {
                        return fn;
                    }
                    return new IntFunction() {
                        @Override
                        public int getInt(Record rec) {
                            bindFetches.incrementAndGet();
                            return fn.getInt(rec);
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }
                    };
                }
            };
            countingBinds.setInt(0, 1);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), countingBinds, null, -1, null);
                final String star4Sql = """
                        SELECT ce0.id, ce2.id, ce3.id, ce4.id
                        FROM ce0
                        RIGHT JOIN ce2 ON ce2.id = ce0.id
                        RIGHT JOIN ce3 ON ce3.id = ce0.id
                        RIGHT JOIN ce4 ON ce4.id = ce0.id
                        WHERE ce0.c = $1
                        """;
                final String star6Sql = """
                        SELECT ce0.id, ce2.id, ce3.id, ce4.id, ce5.id, ce6.id
                        FROM ce0
                        RIGHT JOIN ce2 ON ce2.id = ce0.id
                        RIGHT JOIN ce3 ON ce3.id = ce0.id
                        RIGHT JOIN ce4 ON ce4.id = ce0.id
                        RIGHT JOIN ce5 ON ce5.id = ce0.id
                        RIGHT JOIN ce6 ON ce6.id = ce0.id
                        WHERE ce0.c = $1
                        """;
                final int fetchesB3;
                try (RecordCursorFactory factory = select(star4Sql, ctx)) {
                    Assert.assertEquals(2, findNullExtensionFilterFactories(factory).size());
                    bindFetches.set(0);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                    }
                    fetchesB3 = bindFetches.get();
                }
                final int fetchesB5;
                try (RecordCursorFactory factory = select(star6Sql, ctx)) {
                    Assert.assertEquals(4, findNullExtensionFilterFactories(factory).size());
                    bindFetches.set(0);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                    }
                    fetchesB5 = bindFetches.get();
                }
                // 1 shared probe fetch reused by all NullExtensionFilters + ce0's guard (+ at most 1 JIT bind init)
                Assert.assertTrue("Expected <= 2 bind fetches, got " + fetchesB3, fetchesB3 <= 2);
                Assert.assertEquals(fetchesB3, fetchesB5);
            }

            // 4. Pruned non-throwing ce1 predicate (lower(ce1.s) = $1 pruned by cost, skipped by isLastFunctionNonThrowing)
            //    + pruned throwing regex combined with folded-true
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
            try (RecordCursorFactory factory = select(prunedNonThrowingSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));
            }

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
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));

                bindVariableService.clear();
                bindVariableService.setStr(0, "[");
                bindVariableService.setInt(1, 1);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected SqlException on invalid regex");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Unclosed character class");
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
    public void testNullExtensionFilterDropsUnmatchedRowsAtRuntime() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT)");
            execute("INSERT INTO t3 VALUES (0), (1), (NULL), (NULL)");

            // 1. Single-guard Hash RIGHT JOIN: with $1=1, t0 has k=0,3 and t1 has k=0,1,5 ->
            //    intermediate join emits 3 rows (1 matched k=0 + 2 unmatched k=1,5), NullExtensionFilter drops the 2 !hasMaster() rows.
            final String hashRightSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try (RecordCursorFactory factory = select(hashRightSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                final NullExtensionFilterRecordCursorFactory nef = nefs.getQuick(0);
                Assert.assertEquals(1, countFactoryRows(nef));
                Assert.assertEquals(nef.getBaseFactory().getScanDirection(), nef.getScanDirection());

                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                Assert.assertEquals(3, countFactoryRows(nef));
            }

            // 2. Multi-guard OR semantics: m0 INNER JOIN m1 RIGHT JOIN m2 RIGHT JOIN m3 WHERE m0.c = $1 AND m1.v = $2
            //    Either guard active alone must drop !hasMaster() rows (distinguishes OR from AND).
            execute("CREATE TABLE or0 (id INT, c INT)");
            execute("INSERT INTO or0 VALUES (1, 1), (2, 2), (3, NULL)");
            execute("CREATE TABLE or1 (id INT, v INT)");
            execute("INSERT INTO or1 VALUES (1, 10), (2, 20), (3, NULL), (5, 10)");
            execute("CREATE TABLE or2 (id INT)");
            execute("INSERT INTO or2 VALUES (1), (2), (5), (6)");
            execute("CREATE TABLE or3 (id INT)");
            execute("INSERT INTO or3 VALUES (1), (NULL), (99)");
            final String multiGuardSql = """
                    SELECT or0.id, or1.v, or2.id, or3.id
                    FROM or0
                    INNER JOIN or1 ON or1.id = or0.id
                    RIGHT JOIN or2 ON or2.id = or0.id
                    RIGHT JOIN or3 ON or3.id = or0.id
                    WHERE or0.c = $1 AND or1.v = $2
                    ORDER BY or0.id, or1.v, or2.id, or3.id
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 10);
            try (RecordCursorFactory factory = select(multiGuardSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                final NullExtensionFilterRecordCursorFactory nef = nefs.getQuick(0);

                // Only guard 0 active ($1=1, $2=NULL): or0 filters to id=1, or2 unmatched (2,5,6) dropped -> 1 row
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setInt(1, Numbers.INT_NULL);
                Assert.assertEquals(1, countFactoryRows(nef));

                // Only guard 1 active ($1=NULL, $2=10): or1 filters to id=1, or2 unmatched (2,5,6) dropped -> 1 row
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                bindVariableService.setInt(1, 10);
                Assert.assertEquals(1, countFactoryRows(nef));

                // Neither guard active ($1=NULL, $2=NULL): all 4 rows of or2 preserved (2 matched + 2 unmatched)
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                bindVariableService.setInt(1, Numbers.INT_NULL);
                Assert.assertEquals(4, countFactoryRows(nef));
            }

            // 3. Unconditional Null-Extension Filter (probeState == null, folded probe=false): drops all 3 unmatched rows of t1,
            //    and handles RuntimeConstGate outerRecord == null on probeState == null path.
            final String uncondSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.ts >= $1 AND ((t0.c = $2 AND false) OR false)
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory factory = select(uncondSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));
            }

            final String uncondGatedSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    INNER JOIN t2 ON t2.k = t1.k AND ((t0.k = t1.k AND false) OR $3 = 1)
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.ts >= $1 AND ((t0.c = $2 AND false) OR false)
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 0);
            try (RecordCursorFactory factory = select(uncondGatedSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));
                bindVariableService.clear();
                bindVariableService.setStr(0, "2024-01-05");
                bindVariableService.setInt(1, 1);
                bindVariableService.setInt(2, 1);
                Assert.assertEquals(0, countFactoryRows(nefs.getQuick(0)));
            }

            // 4. Intermediate NestedLoopRightJoin (RIGHT JOIN t1 ON t1.k > t0.k, WHERE t0.ts >= $1):
            //    with $1='2024-01-06', t0 has only k=3 -> t1=(0,1,5): only k=5 > 3 matches (1 row), k=0,1 are !hasMaster() and dropped.
            final String nlRightSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k > t0.k
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.ts >= $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_499_200_000_000L);
            try (RecordCursorFactory factory = select(nlRightSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(1, countFactoryRows(nefs.getQuick(0)));

                bindVariableService.clear();
                bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                // All 4 t0 rows (k=0,1,2,3) vs t1 (k=0,1,5): 0<1, 0<5, 1<5, 2<5, 3<5 = 5 matched + 1 unmatched t1(0) = 6 rows
                Assert.assertEquals(6, countFactoryRows(nefs.getQuick(0)));
            }

            // 5. Intermediate NestedLoopFullJoin (FULL JOIN t1 ON t1.k > t0.k, WHERE t0.c = $1):
            //    with $1=1, t0 has k=0,3 and t1 has k=0,1,5 -> matched (0,1),(0,5),(3,5) = 3 rows, unmatched t1(0) dropped -> 3 rows.
            final String nlFullSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    FULL JOIN t1 ON t1.k > t0.k
                    FULL JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try (RecordCursorFactory factory = select(nlFullSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals(3, countFactoryRows(nefs.getQuick(0)));

                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                Assert.assertEquals(6, countFactoryRows(nefs.getQuick(0)));
            }

            // 6. Alternating RIGHT / INNER chain: r0 wrapper has guardCount=1 (or0 only), r1 wrapper has guardCount=2 (or0 or or1).
            //    When $1=NULL and $2=10: r0 MUST NOT filter (keeps unmatched or2 rows), while r1 MUST filter!
            final String altChainSql = """
                    SELECT or0.id, or1.v, or2.id, or3.id, t3.k
                    FROM or0
                    RIGHT JOIN or2 ON or2.id = or0.id
                    INNER JOIN or1 ON or1.id = or2.id
                    RIGHT JOIN or3 ON or3.id = or0.id
                    RIGHT JOIN t3 ON t3.k = or0.id
                    WHERE or0.c = $1 AND or1.v = $2
                    ORDER BY or0.id, or1.v, or2.id, or3.id, t3.k
                    """;
            final String altChainRef = """
                    SELECT id, v, id1, id2, k FROM (
                        SELECT or0.id, or0.c, or1.v, or2.id AS id1, or3.id AS id2, t3.k
                        FROM or0
                        RIGHT JOIN or2 ON or2.id = or0.id
                        INNER JOIN or1 ON or1.id = or2.id
                        RIGHT JOIN or3 ON or3.id = or0.id
                        RIGHT JOIN t3 ON t3.k = or0.id
                        LIMIT 1_000_000_000
                    ) WHERE c = $1 AND v = $2
                    ORDER BY id, v, id1, id2, k
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 10);
            try (RecordCursorFactory factory = select(altChainSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(2, nefs.size());
                // nefs[0] is outer (or3, guardCount=2), nefs[1] is inner (or2, guardCount=1)
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                bindVariableService.setInt(1, 10);
                // Inner wrapper (or2, entryCount=1): or0 guard is PASS -> all 4 or2 rows preserved
                // (including unmatched or2(5) which joins or1(5,10) downstream -> kills firstFilterEntry < entryCount mutations).
                Assert.assertEquals(4, countFactoryRows(nefs.getQuick(1)));
                // Outer wrapper (or3, entryCount=2): or1 guard is FILTER -> keeps 2 matched rows (or3(1) and or3(NULL)), drops or3(99)
                Assert.assertEquals(2, countFactoryRows(nefs.getQuick(0)));
                // Full query under ($1=NULL, $2=10) must return 2 non-empty rows (matching t3's two NULL rows via or2(5) -> or1(5,10))
                Assert.assertEquals(2, countFactoryRows(factory));
            }
            assertMatchesReferenceForBinds(altChainSql, altChainRef,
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

            // 7. Direct white-box verification of NullExtensionFilterRecordCursorFactory over a genuinely swapped
            //    HashFullOuterJoin (|small| < |big| -> swapped == true): verifies FullOuterJoinRecord.hasMaster()
            //    preserves unmatched master rows while dropping unmatched slave rows, across toTop().
            execute("CREATE TABLE sw_small (k INT, c INT)");
            execute("INSERT INTO sw_small VALUES (1, 10), (2, 20), (99, 30)");
            execute("CREATE TABLE sw_big (k INT, v INT)");
            execute("INSERT INTO sw_big SELECT (x % 15)::int, x::int FROM long_sequence(50)");
            execute("INSERT INTO sw_big VALUES (NULL, 999)");
            try (RecordCursorFactory fullJoin = select("SELECT s.k, s.c, b.v FROM sw_small s FULL JOIN sw_big b ON b.k = s.k")) {
                final OuterJoinRecordSource ojs = findOuterJoinSource(fullJoin);
                Assert.assertNotNull(ojs);
                // Unconditional NullExtensionFilter over swapped HashFullOuterJoin must match LEFT JOIN exactly
                final NullExtensionFilterRecordCursorFactory nef = new NullExtensionFilterRecordCursorFactory(fullJoin, ojs);
                final int expectedLeftRows;
                try (RecordCursorFactory leftJoin = select("SELECT s.k, s.c, b.v FROM sw_small s LEFT JOIN sw_big b ON b.k = s.k")) {
                    expectedLeftRows = countFactoryRows(leftJoin);
                }
                Assert.assertEquals(expectedLeftRows, countFactoryRows(nef));
            }

            // 8. QueryModelWrapper read-only delegation for conditionalNullExtensionMatched, conditionalScanFilter, and whereOrder
            final QueryModel delegate = QueryModel.FACTORY.newInstance();
            final QueryModelWrapper wrapper = new QueryModelWrapper();
            wrapper.of(delegate, 1);
            Assert.assertNull(wrapper.getConditionalScanFilter());
            Assert.assertFalse(wrapper.isConditionalNullExtensionMatched());
            Assert.assertEquals(Integer.MAX_VALUE, wrapper.getConditionalScanMinWhereOrder());
            Assert.assertEquals(-1, wrapper.getConditionalScanMaxWhereOrder());
            delegate.setConditionalNullExtensionMatched(true);
            delegate.setConditionalScanWhereOrder(2, 5);
            Assert.assertTrue(wrapper.isConditionalNullExtensionMatched());
            Assert.assertEquals(2, wrapper.getConditionalScanMinWhereOrder());
            Assert.assertEquals(5, wrapper.getConditionalScanMaxWhereOrder());
            Assert.assertThrows(UnsupportedOperationException.class, () -> wrapper.setConditionalNullExtensionMatched(false));
            Assert.assertThrows(UnsupportedOperationException.class, () -> wrapper.setConditionalScanWhereOrder(0, 1));
            delegate.clear();
            Assert.assertFalse(wrapper.isConditionalNullExtensionMatched());
            Assert.assertEquals(Integer.MAX_VALUE, wrapper.getConditionalScanMinWhereOrder());
            Assert.assertEquals(-1, wrapper.getConditionalScanMaxWhereOrder());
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
    public void testNullExtensionProbeVisibilityArrayFlushFoldedProbeSortAndEfficiency() throws Exception {
        assertMemoryLeak(() -> {
            // 1. P6a: fIdx < entryCount visibility on tLen > 0 path — inner wrapper W1 (entryCount=1) must not apply
            //    pa2.c = 1 (fIdx=1, joined after W1) when pa0.c = NULL (fIdx=0) passes NULL.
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

            // 2. P6b: trailing pruned throwing-only probe containing native-memory ARRAY[1.0, 2.0] must be closed
            //    via lastNullExtFilter.extendOwnedProbes(...) with zero leak AND preserve error deferral.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(p6bSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, 1);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException from trailing ARRAY probe on NULL stride");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // 3. P6c: nested mixed DIRECT + outer RESCANNED folded-false reaches probeFilter.isConstant() && !passesNull
            //    with non-constant filter (parallel + serial) and non-empty Interval scan, preserving inner dateadd error.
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
                        try {
                            countFactoryRows(factory);
                            Assert.fail("Expected CairoException for P6c over-factory (parallel=" + parallel + ")");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                        }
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException for P6c table-query");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // 4. P6d: interior insertion on BOTH filterEvalOrder and throwingEvalOrder (3+ tables in non-monotonic
            //    WHERE order), exercising insertSorted interior shift and preserving exact WHERE error order.
            execute("CREATE TABLE d0 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d1 (id INT, a INT, v INT)");
            execute("CREATE TABLE d2 (id INT, a INT, v INT)");
            execute("CREATE TABLE df (id INT, c INT)");
            execute("CREATE TABLE dr (id INT)");
            execute("INSERT INTO dr VALUES (1)");
            execute("CREATE TABLE dfull (id INT)");

            // Join order: d0, d1, d2, df; WHERE order: d0(0), d2(1), df(2), d1(3).
            // d0 is unguarded throwing (min=0); d1 and d2 are compound guarded-throwing + surviving non-throwing
            // (so both enter throwingEvalOrder and filterEvalOrder with d1 at 3, d2 at 1 -> interior insert!).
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

                // d2 (order 1) throws before df (order 2) filters -> must throw ImplicitCastException
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, 1);
                bindVariableService.setStr(2, "not-an-int");
                bindVariableService.setInt(3, 1);
                bindVariableService.setInt(4, 1);
                bindVariableService.setStr(5, "1");
                bindVariableService.setInt(6, Numbers.INT_NULL);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from d2 (order 1) before df (order 2)");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 5. P8a(ii), P8c, P8d(i): straddling throwing entry short-circuits non-throwing pruned probes,
            //    COND_SCAN_UNCONDITIONAL skips dead later non-throwing pruned probes (hasProbeState == false),
            //    and const-false RIGHT JOIN + RESCANNED (s = $3 OR true) avoids empty wrapper / errors.
            execute("CREATE TABLE e0 (id INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE e1 (id INT, s STRING)");
            execute("CREATE TABLE e2 (id INT, s STRING)");
            execute("CREATE TABLE er1 (id INT)");
            execute("INSERT INTO er1 VALUES (1)");
            execute("CREATE TABLE er2 (id INT)");
            execute("INSERT INTO er2 VALUES (2)");

            // P8a(ii): straddling throwing e0 (min=0, max=3) + non-throwing pruned e1(1), e2(2)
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

            // P8c: COND_SCAN_UNCONDITIONAL e0 (order 0) + dead non-throwing pruned lower(e1.s) = $2 (order 1)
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
                    .assertsPlanContaining("Null-Extension Filter");
            try (RecordCursorFactory factory = select(p8cSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertFalse("Dead non-throwing pruned probe must not retain probeState under unconditional filter",
                        nefs.getQuick(0).hasProbeState());
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            // P8d(i): const-false RIGHT JOIN with throwing upstream + RESCANNED (e2.s = $3 OR true) folded-true candidate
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(p8dSql)) {
                bindVariableService.clear();
                bindVariableService.setChar(0, 'd');
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setStr(2, "abc");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException from upstream dateadd after const-false RIGHT JOIN");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }
        });
    }

    @Test
    public void testNullExtensionLaterOnCompoundAndAndPrunedProbeTrees() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE la0 (id INT, a INT, b INT, v INT, v2 INT, s STRING)");
            execute("INSERT INTO la0 VALUES (1, 10, 20, 1, 2, 'abc')");
            execute("CREATE TABLE la1 (id INT, k INT, v INT)");
            execute("INSERT INTO la1 VALUES (2, 2, 200)");
            execute("CREATE TABLE la2 (id INT, k INT)");
            execute("CREATE TABLE la_in (id INT, a INT, s STRING)");
            execute("INSERT INTO la_in VALUES (1, 10, 'xyz')");

            // 1. Guarded compound AND: throwing leaf BEFORE non-throwing pruned leaf (Pass 1 retains
            //    throwing-only probe alongside the stripped filter probe so throwing still aborts,
            //    while the filter probe itself only contains lower(la0.s) = $1 and does NOT activate on la0.v = '1').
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
                    .assertsPlanContaining("Conditional Null-Extension Filter guard: to_lowercase(s)=$0::string");
            try (RecordCursorFactory factory = select(laterOnThrowBeforeFilterSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                // $2='not-an-int' must throw ImplicitCastException on (la0=NULL, la1=2, la2=NULL), not be swallowed!
                bindVariableService.clear();
                bindVariableService.setStr(0, "nope");
                bindVariableService.setStr(1, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException for guarded compound AND with throwing leaf first");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }

                // Candidate 8 / R10f: with $1=null (lower(NULL)=NULL passes) and $2='1', stripped filter probe passes
                // while la0.v='1' is throwing-only and does NOT drop la1=(2) ahead of la2's ON clause.
                bindVariableService.clear();
                bindVariableService.setStr(0, null);
                bindVariableService.setStr(1, "1");
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                Assert.assertEquals("NullExtensionFilter must keep la1=(2) when throwing-only leaf rejects NULL",
                        1, countFactoryRows(nefs.getQuick(0)));
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            // R10f downstream ON-clause proof: with populated la2_bad, keeping la1=(2) lets la2_bad's ON clause throw.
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from la2_bad ON clause");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 2. Guarded compound AND via moveWhereInsideSubQueries (subquery wrapping join level):
            //    both reversed order (non-throwing short-circuits) and throwing-first order (must throw!).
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
                // lower(NULL) = 'nope' is FALSE on NULL and precedes v = 'not-an-int' -> short-circuits safely to 0 rows!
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
                    .assertsPlanContaining("Conditional Null-Extension Filter guard: to_lowercase(s)=$0::string");
            try (RecordCursorFactory factory = select(laterOnSubqueryThrowFirstSql)) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "nope");
                bindVariableService.setStr(1, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException for subquery-pushed guarded throwing-first compound AND");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 3. Pass 2 guarded compound AND with an already-active non-throwing activator on la_in
            //    (la_in is joined first so alreadyHasActivator == true at la1, exercising Pass 2 directly on la0).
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from Pass 2 guarded throwing-only probe before la_in.a = $3");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 4. compileNullExtProbeFilter AND-tree shapes:
            //    (a) multi-leaf AND mixing unguarded throwing + WHERE-guarded throwing
            //    (b) 2 kept non-throwing + 1 dropped WHERE-guarded throwing (conjoin + rhsFunc == null)
            //    (c) all-dropped multi-leaf WHERE-guarded throwing on both DIRECT and RESCANNED (rawResult == PRUNED_SCAN_FILTER_FUNC)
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

                // Unguarded throwing la0.v = 'not-an-int' is kept (`allNonThrowing = false`); lower(NULL) = NULL is TRUE -> reaches la0.v!
                bindVariableService.clear();
                bindVariableService.setStr(0, null);
                bindVariableService.setInt(1, Numbers.INT_NULL);
                bindVariableService.setInt(2, Numbers.INT_NULL);
                bindVariableService.setStr(3, "not-an-int");
                bindVariableService.setStr(4, "200");
                bindVariableService.setStr(5, "2");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from unguarded la0.v = 'not-an-int'");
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
                    Assert.fail("Expected ImplicitCastException from unguarded la0.v = $1");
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(twoKeptOneDroppedSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            // (c) All-dropped multi-leaf WHERE-guarded throwing on both DIRECT and RESCANNED
            //     (RESCANNED reaches compileNullExtProbeFilter returning null at rawResult == PRUNED_SCAN_FILTER_FUNC).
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
                        .assertsPlanNotContaining("Conditional Null-Extension Filter");
                try (RecordCursorFactory factory = select(sql)) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "not-an-int");
                    bindVariableService.setStr(1, "1");
                    bindVariableService.setStr(2, "2");
                    try {
                        countFactoryRows(factory);
                        Assert.fail("Expected ImplicitCastException from la1.v = 'not-an-int'");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                    }
                }
            }

            // 5. Runtime-constant surviving leaf + pruned DIRECT leaf (SqlCodeGenerator:8409)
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(rtConstPlusPrunedSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            // 6. Pass 1 compaction (SqlCodeGenerator:12475-12481): DIRECT pruned non-throwing candidate (k=0, throwingOnly=0)
            //    followed by DIRECT guarded-throwing candidate (k=1, throwingOnly=1) on equi-join RIGHT JOIN la1.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(pass1CompactionSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                // la_in.a = 'not-an-int' (compacted throwingOnly=1, order 0) must abort lower(la0.s) = 'nope' (order 1)!
                bindVariableService.clear();
                bindVariableService.setStr(0, "nope");
                bindVariableService.setStr(1, "not-an-int");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException when compacted la_in.a = 'not-an-int' precedes lower(la0.s)");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 7. Single-leaf guarded-throwing RESCANNED + later non-throwing activator (SqlCodeGenerator:4766):
            //    single-leaf la0.v = $2 strips to null with hadGuardedThrowing=true and still aborts la_in.a = $3.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(singleLeafRescannedGuardedSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));

                bindVariableService.clear();
                bindVariableService.setInt(0, 200);
                bindVariableService.setStr(1, "not-an-int");
                bindVariableService.setInt(2, 99);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from single-leaf RESCANNED la0.v = 'not-an-int'");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 8. Pass 4 Q1a (cross-table WHERE-guarded throwing + later non-throwing activator),
            //    Q1b (same-table pruned DIRECT & RESCANNED throwing before non-throwing),
            //    Q2 (surviving runtime-constant + dropped guarded-throwing, DIRECT & RESCANNED),
            //    Q3 (analyseEquals trailing WHERE t4.x = 1 with earlier throwing t0.v = $1),
            //    Q4 (ON guard on intermediate join + WHERE json_extract under MemoryTracker limit).
            execute("CREATE TABLE q0 (id INT, a INT, v INT, ts TIMESTAMP, s STRING)");
            execute("CREATE TABLE q_mid (id INT, c INT)");
            execute("CREATE TABLE q1 (id INT, v INT, ts TIMESTAMP, s STRING)");
            execute("INSERT INTO q1 VALUES (1, 2, '2024-06-01T00:00:00.000000Z', 'bad')");
            execute("CREATE TABLE q2 (id INT)");
            execute("CREATE TABLE q4_tail (id INT, x INT)");
            execute("INSERT INTO q4_tail VALUES (1, 1)");

            // Q1a (INT cast & dateadd variants)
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException for Q1a int-cast variant");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException for Q1a dateadd variant");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                }
            }

            // Q1b (same-table pruned compound AND: DIRECT lower() and RESCANNED non-equi)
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
                    Assert.fail("Expected ImplicitCastException for Q1b DIRECT variant");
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
                    Assert.fail("Expected ImplicitCastException for Q1b RESCANNED variant");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // Q2 (surviving runtime-constant + dropped guarded-throwing, DIRECT and RESCANNED)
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
                        .assertsPlanNotContaining("Conditional Null-Extension Filter");
                try (RecordCursorFactory factory = select(q2Sql)) {
                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, Numbers.INT_NULL);
                    bindVariableService.setInt(2, 0);
                    bindVariableService.setStr(3, "1");
                    try {
                        countFactoryRows(factory);
                        Assert.fail("Expected CairoException for Q2 Exec A");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "not a valid stride");
                    }

                    bindVariableService.clear();
                    bindVariableService.setChar(0, 'd');
                    bindVariableService.setInt(1, 1);
                    bindVariableService.setInt(2, 0);
                    bindVariableService.setStr(3, "not-an-int");
                    try {
                        countFactoryRows(factory);
                        Assert.fail("Expected ImplicitCastException for Q2 Exec B");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                    }
                }
            }

            // Q3 (analyseEquals trailing WHERE q4_tail.x = 1 + earlier throwing q0.v = $1 + later q_mid.c = $2)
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException for Q3");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // Q4 (ON guard on intermediate join + WHERE json_extract under MemoryTracker limit: both throwing ON and empty q1)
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(q4ThrowOnSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, bigJson);
                    try {
                        countFactoryRows(factory);
                        Assert.fail("Expected ImplicitCastException from q1 ON clause, not OOM");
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
                    .assertsPlanNotContaining("Conditional Null-Extension Filter");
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

            // 9. Non-throwing INT predicate ahead of intermediate RIGHT JOIN with ON guard still activates NullExtensionFilter,
            //    while guarded throwing STRING->INT predicate does not.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(innerBeforeOnGuardNonThrowingSql)) {
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            // 10. Trailing flush with minOrder > maxActivatorWhereOrder (Q7c): 4-table INNER JOIN after marked RIGHT JOIN
            //     skips redundant trailing compilation and keeps tLen == 0 when trailing operand comes later in WHERE.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter");
            try (RecordCursorFactory factory = select(trailingLaterOrderSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                final NullExtensionProbeState probeState = nefs.getQuick(0).getProbeState();
                Assert.assertNotNull(probeState);
                Assert.assertEquals("Trailing probe with minOrder > maxActivatorWhereOrder must be skipped",
                        1, probeState.getEntryCount());
                Assert.assertFalse("Expected tLen == 0 when trailing probe is skipped",
                        probeState.hasPotentiallyThrowingEntry());
                Assert.assertEquals(0, countFactoryRows(factory));
            }

            // 11. Guarded throwing leaf + constant-true sibling (SqlCodeGenerator:8404) + later activator:
            //     guarded throwing leaf must still be retained throwing-only and throw on bad bind.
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException when guarded throwing leaf pairs with const-true leaf");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 12. Const-false RIGHT JOIN after an earlier marked RIGHT JOIN rescues levelThrowingExprs
            //     (SqlCodeGenerator:12087, 12145) so upstream throwing predicate still aborts later activator.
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
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException after const-false RIGHT JOIN rescues levelThrowingExprs");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 13. Trailing flush with prunedGuard != null and minOrder <= maxActivatorWhereOrder
            //     (SqlCodeGenerator:12904): trailing designated-timestamp guard still aborts earlier wrapper.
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
                    Assert.fail("Expected ImplicitCastException from trailing prunedGuard with minOrder <= maxActivatorWhereOrder");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }
        });
    }

    @Test
    public void testNullExtensionMutationCoverageAndTrailingNonThrowing() throws Exception {
        assertMemoryLeak(() -> {
            // 1. R10b: Const-false RIGHT JOIN followed by a later marked RIGHT JOIN + activator must still
            //    rescue upstream levelThrowingExprs so b0.v = $1 throws instead of being swallowed.
            execute("CREATE TABLE b0 (id INT, v INT)");
            execute("CREATE TABLE b_mid (id INT, c INT)");
            execute("CREATE TABLE b1 (id INT)");
            execute("CREATE TABLE b_cf (id INT)");
            execute("CREATE TABLE b_act (id INT, c INT)");
            execute("CREATE TABLE b2 (id INT)");
            execute("INSERT INTO b2 VALUES (2)");
            execute("CREATE TABLE b3 (id INT)");
            final String constFalseLaterMarkedSql = """
                    SELECT b0.id, b_mid.id, b1.id, b_cf.id, b_act.id, b2.id, b3.id
                    FROM b0
                    INNER JOIN b_mid ON b_mid.id = b0.id
                    RIGHT JOIN b1 ON b1.id = b0.id
                    RIGHT JOIN b_cf ON b_cf.id = b0.id AND 1 = 0
                    INNER JOIN b_act ON b_act.id = b_cf.id
                    RIGHT JOIN b2 ON b2.id = b_cf.id
                    FULL JOIN b3 ON b3.id = b_cf.id
                    WHERE b0.v = $1 AND b_mid.c = $2 AND b_act.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "1");
            bindVariableService.setInt(1, 99);
            bindVariableService.setInt(2, 99);
            try (RecordCursorFactory factory = select(constFalseLaterMarkedSql)) {
                Assert.assertEquals(1, findNullExtensionFilterFactories(factory).size());
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-an-int");
                bindVariableService.setInt(1, 99);
                bindVariableService.setInt(2, 99);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from rescued upstream throwing probe after const-false RIGHT JOIN");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 2. R10c: prunedGuard == null with unguarded throwing leaf + intervening activator + guarded non-throwing leaf
            //    must record entryNonThrowing == false so c_a.c = $2 does not short-circuit ahead of c_b.v = $1.
            execute("CREATE TABLE c_a (id INT, c INT)");
            execute("CREATE TABLE c_b (id INT, v INT, s STRING)");
            execute("CREATE TABLE c_r1 (id INT)");
            execute("INSERT INTO c_r1 VALUES (2)");
            execute("CREATE TABLE c_r2 (id INT)");
            final String unguardedThrowPlusGuardedNonThrowSql = """
                    SELECT c_a.id, c_b.id, c_r1.id, c_r2.id
                    FROM c_a
                    INNER JOIN c_b ON c_b.id = c_a.id
                    RIGHT JOIN c_r1 ON c_r1.id = c_a.id
                    FULL JOIN c_r2 ON c_r2.id = c_a.id
                    WHERE (c_b.v = $1 OR lower(c_b.s) = 'z') AND c_a.c = $2 AND lower(c_b.s) = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "1");
            bindVariableService.setInt(1, 99);
            bindVariableService.setStr(2, "nope");
            try (RecordCursorFactory factory = select(unguardedThrowPlusGuardedNonThrowSql)) {
                Assert.assertEquals(1, findNullExtensionFilterFactories(factory).size());
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-an-int");
                bindVariableService.setInt(1, 99);
                bindVariableService.setStr(2, "nope");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException from unguarded throwing leaf in mixed pruned AND");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 3. R10d: Pass 1 and Pass 2 maxActivatorWhereOrder updates keep earlier trailing throwing probes active.
            execute("CREATE TABLE d0 (id INT, a INT, s STRING)");
            execute("CREATE TABLE d_mid (id INT, s STRING)");
            execute("CREATE TABLE d_r1 (id INT)");
            execute("INSERT INTO d_r1 VALUES (2)");
            execute("CREATE TABLE d_trail (id INT, v INT)");
            execute("INSERT INTO d_trail VALUES (2, 1)");
            execute("CREATE TABLE d_r2 (id INT)");

            final String pass1MaxActivatorSql = """
                    SELECT d0.id, d_r1.id, d_trail.id, d_r2.id
                    FROM d0
                    RIGHT JOIN d_r1 ON d_r1.id = d0.id
                    INNER JOIN d_trail ON d_trail.id = d_r1.id
                    FULL JOIN d_r2 ON d_r2.id = d0.id
                    WHERE (d_r1.id + d_trail.id) > 0 AND d_trail.v = $1 AND lower(d0.s) = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "1");
            bindVariableService.setStr(1, "nope");
            try (RecordCursorFactory factory = select(pass1MaxActivatorSql)) {
                Assert.assertEquals(1, findNullExtensionFilterFactories(factory).size());
                bindVariableService.clear();
                bindVariableService.setStr(0, "not-an-int");
                bindVariableService.setStr(1, "nope");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException on Pass 1 maxActivatorWhereOrder trailing flush");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            final String pass2MaxActivatorSql = """
                    SELECT d0.id, d_mid.id, d_r1.id, d_trail.id, d_r2.id
                    FROM d0
                    INNER JOIN d_mid ON d_mid.id = d0.id
                    RIGHT JOIN d_r1 ON d_r1.id = d0.id
                    INNER JOIN d_trail ON d_trail.id = d_r1.id
                    FULL JOIN d_r2 ON d_r2.id = d0.id
                    WHERE d0.a = $1 AND d_trail.v = $2 AND lower(d_mid.s) = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "1");
            bindVariableService.setStr(2, "nope");
            try (RecordCursorFactory factory = select(pass2MaxActivatorSql)) {
                Assert.assertEquals(1, findNullExtensionFilterFactories(factory).size());
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                bindVariableService.setStr(1, "not-an-int");
                bindVariableService.setStr(2, "nope");
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected ImplicitCastException on Pass 2 maxActivatorWhereOrder trailing flush");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                }
            }

            // 4. R10e: Trailing pruned non-throwing probe with minOrder <= maxActivatorWhereOrder is freed and not retained.
            execute("CREATE TABLE e0 (id INT, a INT)");
            execute("INSERT INTO e0 VALUES (1, 1)");
            execute("CREATE TABLE e1 (id INT)");
            execute("INSERT INTO e1 VALUES (1), (2)");
            execute("CREATE TABLE e_trail (id INT, s STRING)");
            execute("INSERT INTO e_trail VALUES (1, 'ABC'), (2, 'XYZ')");
            execute("CREATE TABLE e2 (id INT)");
            execute("INSERT INTO e2 VALUES (1)");
            final String trailingNonThrowingPrunedSql = """
                    SELECT e0.id, e1.id, e_trail.id, e2.id
                    FROM e0
                    RIGHT JOIN e1 ON e1.id = e0.id
                    INNER JOIN e_trail ON e_trail.id = e1.id
                    FULL JOIN e2 ON e2.id = e0.id
                    WHERE lower(e_trail.s) = $1 AND e0.a = $2
                    """;
            final String trailingNonThrowingPrunedRef = """
                    SELECT id, id1, id2, id3 FROM (
                        SELECT e0.id, e0.a, e1.id AS id1, e_trail.id AS id2, e_trail.s, e2.id AS id3
                        FROM e0
                        RIGHT JOIN e1 ON e1.id = e0.id
                        INNER JOIN e_trail ON e_trail.id = e1.id
                        FULL JOIN e2 ON e2.id = e0.id
                        LIMIT 1_000_000_000
                    ) WHERE lower(s) = $1 AND a = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "abc");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory factory = select(trailingNonThrowingPrunedSql)) {
                final ObjList<NullExtensionFilterRecordCursorFactory> nefs = findNullExtensionFilterFactories(factory);
                Assert.assertEquals(1, nefs.size());
                final NullExtensionProbeState state = nefs.getQuick(0).getProbeState();
                Assert.assertNotNull(state);
                Assert.assertEquals("Non-throwing trailing pruned probe must not be retained", 1, state.getEntryCount());
                Assert.assertFalse("Expected tLen == 0 for non-throwing trailing pruned probe",
                        state.hasPotentiallyThrowingEntry());
            }
            assertMatchesReferenceForBinds(trailingNonThrowingPrunedSql, trailingNonThrowingPrunedRef,
                    s -> {
                        s.setStr(0, "abc");
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setStr(0, "xyz");
                        s.setInt(1, Numbers.INT_NULL);
                    }
            );
        });
    }

    @Test
    public void testNullExtensionScopeTrailingGuardsAndThrowingOnlyOomDeferral() throws Exception {
        assertMemoryLeak(() -> {
            // 1. R1: Trailing throwing-only probe (json_extract under per-query MemoryTracker limit) must defer
            //    OOM to post-join WHERE so empty intermediate RIGHT JOIN returns 0 rows and throwing ON throws
            //    ImplicitCastException instead of spurious OOM, while non-empty anchor still enforces the limit.
            execute("CREATE TABLE r1_mid (id INT, c INT)");
            execute("INSERT INTO r1_mid VALUES (1, 1)");
            execute("CREATE TABLE r1_empty (id INT)");
            execute("CREATE TABLE r1_throw (id INT, s STRING)");
            execute("INSERT INTO r1_throw VALUES (1, 'not_a_decimal')");
            execute("CREATE TABLE r1_t (id INT, s STRING, sym SYMBOL)");
            execute("INSERT INTO r1_t VALUES (1, 'abc', 'abc')");
            execute("CREATE TABLE r1_q2_empty (id INT)");
            execute("CREATE TABLE r1_q2_nonempty (id INT)");
            execute("INSERT INTO r1_q2_nonempty VALUES (2)");
            final String bigJson = "{\"a\":\"" + "x".repeat(600_000) + "\"}";

            final String r1EmptySql = """
                    SELECT r1_mid.id, r1_empty.id, r1_t.id, r1_q2_empty.id
                    FROM r1_mid
                    RIGHT JOIN r1_empty ON r1_empty.id = r1_mid.id AND r1_empty.id > r1_mid.id - 1
                    INNER JOIN r1_t ON r1_t.id = r1_empty.id
                    FULL JOIN r1_q2_empty ON r1_q2_empty.id = r1_mid.id
                    WHERE json_extract($1, '$.a') = r1_t.s AND r1_mid.c = $2
                    """;
            final String r1ThrowOnSql = """
                    SELECT r1_mid.id, r1_throw.id, r1_t.id, r1_q2_empty.id
                    FROM r1_mid
                    RIGHT JOIN r1_throw ON r1_throw.id = r1_mid.id AND (cast(r1_throw.s as decimal(10, 2)) = 1.00m OR r1_mid.id < 0)
                    INNER JOIN r1_t ON r1_t.id = r1_throw.id
                    FULL JOIN r1_q2_empty ON r1_q2_empty.id = r1_mid.id
                    WHERE json_extract($1, '$.a') = r1_t.sym AND r1_mid.c = $2
                    """;
            final String r1NonEmptyAnchorSql = """
                    SELECT r1_mid.id, r1_empty.id, r1_t.id, r1_q2_nonempty.id
                    FROM r1_mid
                    RIGHT JOIN r1_empty ON r1_empty.id = r1_mid.id AND r1_empty.id > r1_mid.id - 1
                    INNER JOIN r1_t ON r1_t.id = r1_empty.id
                    FULL JOIN r1_q2_nonempty ON r1_q2_nonempty.id = r1_mid.id
                    WHERE json_extract($1, '$.a') = r1_t.s AND r1_mid.c = $2
                    """;
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                bindVariableService.clear();
                bindVariableService.setStr(0, "{\"a\":\"abc\"}");
                bindVariableService.setInt(1, 1);
                try (RecordCursorFactory fEmpty = select(r1EmptySql);
                     RecordCursorFactory fThrowOn = select(r1ThrowOnSql);
                     RecordCursorFactory fAnchor = select(r1NonEmptyAnchorSql)) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                    try {
                        bindVariableService.clear();
                        bindVariableService.setStr(0, bigJson);
                        bindVariableService.setInt(1, 1);
                        Assert.assertEquals(0, countFactoryRows(fEmpty));
                        try {
                            countFactoryRows(fThrowOn);
                            Assert.fail("Expected ImplicitCastException from r1_throw ON clause, not OOM");
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                        }
                        try {
                            countFactoryRows(fAnchor);
                            Assert.fail("Expected OOM CairoException when anchor row reaches post-join WHERE");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getMessage(), e.isOutOfMemory());
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    // Factory stays reusable after lifting limit.
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "{\"a\":\"abc\"}");
                    bindVariableService.setInt(1, 1);
                    Assert.assertEquals(0, countFactoryRows(fEmpty));
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

            // 2. R2: Straddled conjuncts on one table around guarded json_extract on another table must defer
            //    throwing-only OOM so post-join WHERE short-circuits on r2_mid.v = 999 to 0 rows, while
            //    r2_mid.v = NULL on populated tables still hits OOM in post-join WHERE.
            execute("CREATE TABLE r2_mid (id INT, v INT, c INT)");
            execute("INSERT INTO r2_mid VALUES (1, 1, 1)");
            execute("CREATE TABLE r2_g0 (id INT, s STRING)");
            execute("INSERT INTO r2_g0 VALUES (1, 'abc')");
            execute("CREATE TABLE r2_g1 (id INT)");
            execute("INSERT INTO r2_g1 VALUES (1), (2)");
            execute("CREATE TABLE r2_g2 (id INT)");
            execute("INSERT INTO r2_g2 VALUES (1), (3)");
            execute("CREATE TABLE r2_empty (id INT, v INT, c INT, s STRING)");
            final String r2Sql = """
                    SELECT r2_mid.id, r2_g0.id, r2_g1.id, r2_g2.id
                    FROM r2_mid
                    INNER JOIN r2_g0 ON r2_g0.id = r2_mid.id
                    RIGHT JOIN r2_g1 ON r2_g1.id = r2_mid.id
                    FULL JOIN r2_g2 ON r2_g2.id = r2_mid.id
                    WHERE r2_mid.v = $1 AND json_extract($2, '$.a') = r2_g0.s AND r2_mid.c = $3
                    """;
            final String r2AllEmptySql = """
                    SELECT m.id, g0.id, g1.id, g2.id
                    FROM r2_empty m
                    INNER JOIN r2_empty g0 ON g0.id = m.id
                    RIGHT JOIN r2_empty g1 ON g1.id = m.id
                    FULL JOIN r2_empty g2 ON g2.id = m.id
                    WHERE m.v = $1 AND json_extract($2, '$.a') = g0.s AND m.c = $3
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "{\"a\":\"abc\"}");
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory fPop = select(r2Sql);
                 RecordCursorFactory fEmpty = select(r2AllEmptySql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 999);
                    bindVariableService.setStr(1, bigJson);
                    bindVariableService.setInt(2, 1);
                    Assert.assertEquals(0, countFactoryRows(fPop));
                    Assert.assertEquals(0, countFactoryRows(fEmpty));

                    // With $1 = NULL, NULL-extended row passes r2_mid.v = NULL and triggers OOM in post-join WHERE.
                    bindVariableService.clear();
                    bindVariableService.setInt(0, Numbers.INT_NULL);
                    bindVariableService.setStr(1, bigJson);
                    bindVariableService.setInt(2, 1);
                    try {
                        countFactoryRows(fPop);
                        Assert.fail("Expected OOM CairoException when $1 = NULL reaches json_extract in post-join WHERE");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getMessage(), e.isOutOfMemory());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setStr(1, "{\"a\":\"abc\"}");
                bindVariableService.setInt(2, 1);
                Assert.assertEquals(1, countFactoryRows(fPop));
            }

            // 3. R3 & R4b: Two-pass trailing flush and level-wide NullExtensionProbeScopeRecordCursorFactory
            //    prevent half-aborted executions on WAL tables across HashJoinLight, CrossJoin, JIT, and parallel modes.
            execute("CREATE TABLE sc_t0 (id INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO sc_t0 VALUES
                    (1, 999, '2024-01-01T00:00:00.000000Z'),
                    (2, 1, '2024-01-01T00:00:01.000000Z'),
                    (3, 1, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE sc_tx (id INT, stride INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO sc_tx VALUES
                    (1, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, NULL, '2024-01-01T00:00:01.000000Z'),
                    (3, 1, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE sc_t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO sc_t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T00:00:01.000000Z'),
                    (3, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE sc_t2 (id INT, c INT, stride INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO sc_t2 VALUES
                    (1, 1, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, 999, 1, '2024-01-01T00:00:01.000000Z'),
                    (3, 1, 1, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE sc_t3 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO sc_t3 VALUES (1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            // R3 two-pass trailing flush: k=0 prunedGuard (sc_t2, minOrder > maxActivator) precedes k=1 throwing probe (sc_tx, minOrder=0).
            final String r3HashSql = """
                    SELECT sc_t0.id, sc_t1.id, sc_t2.id, sc_tx.id, sc_t3.id
                    FROM sc_t0
                    RIGHT JOIN sc_t1 ON sc_t1.id = sc_t0.id
                    INNER JOIN sc_t2 ON sc_t2.id = sc_t1.id
                    INNER JOIN sc_tx ON sc_tx.id = sc_t1.id AND sc_tx.id > 0
                    FULL JOIN sc_t3 ON sc_t3.id = sc_t0.id
                    WHERE dateadd('d', sc_tx.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $1
                      AND sc_t0.c = $2
                      AND sc_t2.c = $3
                      AND dateadd('d', sc_t2.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $4
                    """;
            final String r3CrossSql = """
                    SELECT sc_t0.id, sc_t1.id, sc_t2.id, sc_tx.id, sc_t3.id
                    FROM sc_t0
                    RIGHT JOIN sc_t1 ON sc_t1.id = sc_t0.id
                    CROSS JOIN sc_t2
                    INNER JOIN sc_tx ON sc_tx.id = sc_t2.id AND sc_tx.id > 0
                    FULL JOIN sc_t3 ON sc_t3.id = sc_t0.id
                    WHERE dateadd('d', sc_tx.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $1
                      AND sc_t0.c = $2
                      AND sc_t2.c = $3
                      AND dateadd('d', sc_t2.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $4
                    """;
            // R4b addGuard + trailing-flush paths (3-row table that previously returned wrong non-empty row [(3,3,3,3,NULL)]).
            final String r4bAddGuardSql = """
                    SELECT sc_t0.id, sc_tx.id, sc_t1.id, sc_t2.id, sc_t3.id
                    FROM sc_t0
                    INNER JOIN sc_tx ON sc_tx.id = sc_t0.id
                    RIGHT JOIN sc_t1 ON sc_t1.id = sc_t0.id
                    INNER JOIN sc_t2 ON sc_t2.id = sc_t1.id
                    FULL JOIN sc_t3 ON sc_t3.id = sc_t0.id
                    WHERE dateadd('d', sc_tx.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $1
                      AND sc_t0.c = $2
                      AND sc_t2.c = $3
                    """;
            final String r4bTrailingFlushSql = """
                    SELECT sc_t0.id, sc_tx.id, sc_t1.id, sc_t2.id, sc_t3.id
                    FROM sc_t0
                    INNER JOIN sc_tx ON sc_tx.id = sc_t0.id
                    RIGHT JOIN sc_t1 ON sc_t1.id = sc_t0.id
                    INNER JOIN sc_t2 ON sc_t2.id = sc_t1.id
                    FULL JOIN sc_t3 ON sc_t3.id = sc_t0.id
                    WHERE dateadd('d', sc_tx.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $1
                      AND sc_t0.c = $2
                      AND sc_t2.c = $3
                      AND dateadd('d', sc_t2.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $4
                    """;
            final long jan1Ts = 1_704_067_200_000_000L;
            final String[] r3r4bSqls = {r3HashSql, r3CrossSql, r4bAddGuardSql, r4bTrailingFlushSql};
            final int[][] modes = {
                    {1, SqlJitMode.JIT_MODE_ENABLED},
                    {1, SqlJitMode.JIT_MODE_DISABLED},
                    {0, SqlJitMode.JIT_MODE_DISABLED}
            };
            for (int[] mode : modes) {
                sqlExecutionContext.setParallelFilterEnabled(mode[0] == 1);
                sqlExecutionContext.setJitMode(mode[1]);
                for (int q = 0; q < r3r4bSqls.length; q++) {
                    bindVariableService.clear();
                    bindVariableService.setTimestamp(0, jan1Ts);
                    bindVariableService.setInt(1, 1);
                    bindVariableService.setInt(2, 1);
                    if (q != 2) {
                        bindVariableService.setTimestamp(3, jan1Ts);
                    }
                    assertQuery(r3r4bSqls[q])
                            .noLeakCheck()
                            .assertsPlanContaining("Null-Extension Probe Scope");
                    try (RecordCursorFactory factory = select(r3r4bSqls[q])) {
                        try {
                            countFactoryRows(factory);
                            Assert.fail("Expected CairoException ('null' is not a valid stride) for query #" + q);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "`null` is not a valid stride");
                        }
                    }
                }
            }
            sqlExecutionContext.setParallelFilterEnabled(true);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

            // 4. R4a: Trailing potentially-throwing guard evaluates its NullRecord probe at most once per execution
            //    on both HashJoinLight and CrossJoin (addGuard and trailing-flush paths).
            execute("CREATE TABLE p4_t0 (id INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p4_t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p4_t2 (id INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p4_t4 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final AtomicInteger strideProbeCalls = new AtomicInteger();
            final BindVariableServiceImpl countingBinds = new BindVariableServiceImpl(configuration) {
                @Override
                public Function getFunction(int index) {
                    final Function fn = super.getFunction(index);
                    if (index != 1 || fn == null) {
                        return fn;
                    }
                    return new IntFunction() {
                        @Override
                        public int getInt(Record rec) {
                            strideProbeCalls.incrementAndGet();
                            return fn.getInt(rec);
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }
                    };
                }
            };
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), countingBinds, null, -1, null);
                final String[] r4aSqls = {
                        """
                        SELECT p4_t0.id, p4_t1.id, p4_t2.id, p4_t4.id
                        FROM p4_t0
                        RIGHT JOIN p4_t1 ON p4_t1.id = p4_t0.id
                        INNER JOIN p4_t2 ON p4_t2.id = p4_t1.id
                        RIGHT JOIN p4_t4 ON p4_t4.id = p4_t0.id
                        WHERE dateadd($1, $2, p4_t2.ts) >= '2024-01-01'::TIMESTAMP AND p4_t0.c = $3
                        """,
                        """
                        SELECT p4_t0.id, p4_t1.id, p4_t2.id, p4_t4.id
                        FROM p4_t0
                        RIGHT JOIN p4_t1 ON p4_t1.id = p4_t0.id
                        CROSS JOIN p4_t2
                        RIGHT JOIN p4_t4 ON p4_t4.id = p4_t0.id
                        WHERE dateadd($1, $2, p4_t2.ts) >= '2024-01-01'::TIMESTAMP AND p4_t0.c = $3
                        """
                };
                for (String r4aSql : r4aSqls) {
                    countingBinds.clear();
                    countingBinds.setChar(0, 'd');
                    countingBinds.setInt(1, 1);
                    countingBinds.setInt(2, 1);
                    try (RecordCursorFactory factory = select(r4aSql, ctx)) {
                        strideProbeCalls.set(0);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals("Trailing guard probe must evaluate exactly once on valid bind", 1, strideProbeCalls.get());

                        countingBinds.setInt(1, Numbers.INT_NULL);
                        strideProbeCalls.set(0);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals("Trailing guard probe must evaluate exactly once on throwing bind", 1, strideProbeCalls.get());
                    }
                }
            }

            // 5. Multi-wrapper (W >= 2) evaluateScope(): outer W1 short-circuits on mw_fast (ord 0 < mw_tx ord 1),
            //    while inner W0 (t0 ord 2 >= mw_tx ord 1) triggers abortLevel() via mw_tx. Running evaluateScope()
            //    in W1 aborts before HashJoinLight opens intermediate mw_mid (ord 3), preserving mw_tx's error.
            execute("CREATE TABLE mw_t0 (id INT, c INT)");
            execute("INSERT INTO mw_t0 VALUES (1, 999), (2, 1)");
            execute("CREATE TABLE mw_t1 (id INT)");
            execute("INSERT INTO mw_t1 VALUES (1), (2)");
            execute("CREATE TABLE mw_fast (id INT, c INT)");
            execute("INSERT INTO mw_fast VALUES (1, 1), (2, 1)");
            execute("CREATE TABLE mw_mid (id INT, c INT)");
            execute("INSERT INTO mw_mid VALUES (1, 1), (2, 999)");
            execute("CREATE TABLE mw_tx (id INT, stride INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO mw_tx VALUES (1, 1, '2024-01-01T00:00:00.000000Z'), (2, NULL, '2024-01-01T00:00:01.000000Z')");
            execute("CREATE TABLE mw_t2 (id INT)");
            execute("INSERT INTO mw_t2 VALUES (1), (2)");
            execute("CREATE TABLE mw_t3 (id INT)");
            execute("INSERT INTO mw_t3 VALUES (1)");
            final String multiWrapperScopeSql = """
                    SELECT mw_t0.id, mw_t1.id, mw_fast.id, mw_mid.id, mw_tx.id, mw_t2.id, mw_t3.id
                    FROM mw_t0
                    RIGHT JOIN mw_t1 ON mw_t1.id = mw_t0.id
                    INNER JOIN mw_fast ON mw_fast.id = mw_t1.id
                    INNER JOIN mw_mid ON mw_mid.id = mw_t1.id
                    INNER JOIN mw_tx ON mw_tx.id = mw_t1.id
                    RIGHT JOIN mw_t2 ON mw_t2.id = mw_t0.id
                    FULL JOIN mw_t3 ON mw_t3.id = mw_t0.id
                    WHERE mw_fast.c = $1
                      AND dateadd('d', mw_tx.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $2
                      AND mw_t0.c = $3
                      AND mw_mid.c = $4
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setTimestamp(1, jan1Ts);
            bindVariableService.setInt(2, 1);
            bindVariableService.setInt(3, 1);
            try (RecordCursorFactory factory = select(multiWrapperScopeSql)) {
                Assert.assertEquals(2, findNullExtensionFilterFactories(factory).size());
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException from mw_tx after multi-wrapper evaluateScope() aborts");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "`null` is not a valid stride");
                }
            }

            // 6. NullExtensionProbeScopeRecordCursorFactory JSON EXPLAIN and RecordCursorFactory capability delegations.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan1Ts);
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            try (RecordCursorFactory factory = select(r4bAddGuardSql)) {
                final NullExtensionProbeScopeRecordCursorFactory scopeFactory = findScopeFactory(factory);
                Assert.assertNotNull("Expected NullExtensionProbeScopeRecordCursorFactory in plan", scopeFactory);
                final RecordCursorFactory base = scopeFactory.getBaseFactory();
                Assert.assertNotNull(base);
                Assert.assertEquals(base.getScanDirection(), scopeFactory.getScanDirection());
                Assert.assertEquals(base.followedOrderByAdvice(), scopeFactory.followedOrderByAdvice());
                Assert.assertEquals(base.fragmentedSymbolTables(), scopeFactory.fragmentedSymbolTables());
                Assert.assertEquals(base.hasTableScanTimestamp(), scopeFactory.hasTableScanTimestamp());
                Assert.assertEquals(base.implementsLimit(), scopeFactory.implementsLimit());
                Assert.assertEquals(base.isNonDeterministic(), scopeFactory.isNonDeterministic());
                Assert.assertEquals(base.isRewindRecomputing(), scopeFactory.isRewindRecomputing());
                Assert.assertEquals(base.isStableWithinExecution(), scopeFactory.isStableWithinExecution());
                Assert.assertEquals(base.isTailWindowBlocking(), scopeFactory.isTailWindowBlocking());
                Assert.assertEquals(base.mayHaveParquetPartitions(sqlExecutionContext), scopeFactory.mayHaveParquetPartitions(sqlExecutionContext));
                Assert.assertEquals(base.recordCursorSupportsRandomAccess(), scopeFactory.recordCursorSupportsRandomAccess());
                Assert.assertEquals(base.supportsUpdateRowId(null), scopeFactory.supportsUpdateRowId(null));
                Assert.assertEquals(base.usesCompiledFilter(), scopeFactory.usesCompiledFilter());
                Assert.assertEquals(base.usesIndex(), scopeFactory.usesIndex());
                scopeFactory.changePageFrameSizes(100, 1_000);
                final JsonPlanSink jsonSink = new JsonPlanSink();
                jsonSink.of(factory, sqlExecutionContext);
                TestUtils.assertContains(jsonSink.getSink(), "Null-Extension Probe Scope");
            }

            // 7. Pass A trailing prunedGuard (minOrder <= maxActivatorWhereOrder, sc_t0.c = $2 last in WHERE):
            //    Pass A itself must set hasTrailingGuardAfterLastWrapper = true so NullExtensionProbeScope wraps master.
            final String passATrailingPrunedGuardSql = """
                    SELECT sc_t0.id, sc_t1.id, sc_t2.id, sc_tx.id, sc_t3.id
                    FROM sc_t0
                    RIGHT JOIN sc_t1 ON sc_t1.id = sc_t0.id
                    INNER JOIN sc_t2 ON sc_t2.id = sc_t1.id
                    INNER JOIN sc_tx ON sc_tx.id = sc_t1.id AND sc_tx.id > 0
                    FULL JOIN sc_t3 ON sc_t3.id = sc_t0.id
                    WHERE dateadd('d', sc_tx.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $1
                      AND sc_t2.c = $3
                      AND dateadd('d', sc_t2.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $4
                      AND sc_t0.c = $2
                    """;
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, jan1Ts);
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            bindVariableService.setTimestamp(3, jan1Ts);
            assertQuery(passATrailingPrunedGuardSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Null-Extension Probe Scope");
            try (RecordCursorFactory factory = select(passATrailingPrunedGuardSql)) {
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException on Pass A trailing prunedGuard query");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "`null` is not a valid stride");
                }
            }

            // 8. Pass B abortOnlyGuards reset on factory reuse: throwing Execution 1 aborts and disables sc_t2;
            //    endEvaluation() must clear sc_t2.cachedProbeState so Execution 2 re-enables sc_t2's scan filter.
            execute("CREATE TABLE br_t0 (id INT, c INT)");
            execute("INSERT INTO br_t0 VALUES (1, 1), (2, 1)");
            execute("CREATE TABLE br_t1 (id INT)");
            execute("INSERT INTO br_t1 VALUES (1), (2)");
            execute("CREATE TABLE br_t2 (id INT, c INT, stride INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO br_t2 VALUES
                    (1, 1, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, 999, 1, '2024-01-01T00:00:01.000000Z')
                    """);
            execute("CREATE TABLE br_tx (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO br_tx VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T00:00:01.000000Z')
                    """);
            execute("CREATE TABLE br_t3 (id INT)");
            execute("INSERT INTO br_t3 VALUES (1)");
            final String passBReuseSql = """
                    SELECT br_t0.id, br_t1.id, br_t2.id, br_tx.id, br_t3.id
                    FROM br_t0
                    RIGHT JOIN br_t1 ON br_t1.id = br_t0.id
                    INNER JOIN br_t2 ON br_t2.id = br_t1.id
                    INNER JOIN br_tx ON br_tx.id = br_t1.id AND br_tx.id > 0
                    FULL JOIN br_t3 ON br_t3.id = br_t0.id
                    WHERE dateadd('d', $1, br_tx.ts, 'UTC') >= '2024-01-01'::TIMESTAMP
                      AND br_t0.c = $2
                      AND br_t2.c = $3
                      AND dateadd('d', br_t2.stride, '2024-01-01'::TIMESTAMP, 'UTC') >= $4
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 1);
            bindVariableService.setInt(2, 1);
            bindVariableService.setTimestamp(3, jan1Ts);
            try (RecordCursorFactory factory = select(passBReuseSql)) {
                final ObjList<ConditionalScanFilterRecordCursorFactory> guards = findAllConditionalFactories(factory);
                Assert.assertEquals(2, guards.size());
                // Execution 1: $1 = INT_NULL -> abortLevel() disables br_t2 (abortOnlyGuard) -> throws CairoException.
                bindVariableService.setInt(0, Numbers.INT_NULL);
                try {
                    countFactoryRows(factory);
                    Assert.fail("Expected CairoException on Execution 1 with NULL stride");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "`null` is not a valid stride");
                }
                for (int i = 0; i < guards.size(); i++) {
                    Assert.assertTrue("endEvaluation() must clear cachedProbeState on guard " + i,
                            guards.getQuick(i).isCachedProbeStateUnset());
                }
                // Execution 2: valid $1 = 1 on the same factory -> br_t2 must filter again (not latched to PROBE_THREW).
                bindVariableService.setInt(0, 1);
                for (int i = 0; i < guards.size(); i++) {
                    Assert.assertTrue("Guard " + i + " must still filter after endEvaluation()",
                            guards.getQuick(i).shouldFilter(sqlExecutionContext));
                }
                Assert.assertEquals(1, countFactoryRows(factory));
            }

            // 9. Probe SqlExecutionResources release: CastToSymbolDictionary in a probe must release MemoryTracker
            //    bytes immediately in evaluateProbe() finally so downstream hash joins never hit spurious OOM.
            final String r1CastSymEmptySql = """
                    SELECT r1_mid.id, r1_empty.id, r1_t.id, r1_q2_empty.id
                    FROM r1_mid
                    RIGHT JOIN r1_empty ON r1_empty.id = r1_mid.id AND r1_empty.id > r1_mid.id - 1
                    INNER JOIN r1_t ON r1_t.id = r1_empty.id
                    FULL JOIN r1_q2_empty ON r1_q2_empty.id = r1_mid.id
                    WHERE $1::symbol = r1_t.s AND r1_mid.c = $2
                    """;
            final String r1CastSymThrowOnSql = """
                    SELECT r1_mid.id, r1_throw.id, r1_t.id, r1_q2_empty.id
                    FROM r1_mid
                    RIGHT JOIN r1_throw ON r1_throw.id = r1_mid.id AND (cast(r1_throw.s as decimal(10, 2)) = 1.00m OR r1_mid.id < 0)
                    INNER JOIN r1_t ON r1_t.id = r1_throw.id
                    FULL JOIN r1_q2_empty ON r1_q2_empty.id = r1_mid.id
                    WHERE $1::symbol = r1_t.sym AND r1_mid.c = $2
                    """;
            final String r2CastSymSql = """
                    SELECT r2_mid.id, r2_g0.id, r2_g1.id, r2_g2.id
                    FROM r2_mid
                    INNER JOIN r2_g0 ON r2_g0.id = r2_mid.id
                    RIGHT JOIN r2_g1 ON r2_g1.id = r2_mid.id
                    FULL JOIN r2_g2 ON r2_g2.id = r2_mid.id
                    WHERE r2_mid.v = $1 AND $2::symbol = r2_g0.s AND r2_mid.c = $3
                    """;
            final Utf8String castSmall = new Utf8String("abc");
            final Utf8String castMid = new Utf8String("x".repeat(300_000));
            final Utf8String castLarge = new Utf8String("x".repeat(900_000));
            bindVariableService.clear();
            bindVariableService.setVarchar(0, castSmall);
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory f1Empty = select(r1CastSymEmptySql);
                 RecordCursorFactory f1ThrowOn = select(r1CastSymThrowOnSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setVarchar(1, castSmall);
                bindVariableService.setInt(2, 1);
                try (RecordCursorFactory f2 = select(r2CastSymSql)) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                    try {
                        for (Utf8String payload : new Utf8String[]{castMid, castLarge}) {
                            bindVariableService.clear();
                            bindVariableService.setVarchar(0, payload);
                            bindVariableService.setInt(1, 1);
                            Assert.assertEquals(0, countFactoryRows(f1Empty));
                            try {
                                countFactoryRows(f1ThrowOn);
                                Assert.fail("Expected ImplicitCastException from r1_throw ON clause, not OOM");
                            } catch (ImplicitCastException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                            }

                            bindVariableService.clear();
                            bindVariableService.setInt(0, 999);
                            bindVariableService.setVarchar(1, payload);
                            bindVariableService.setInt(2, 1);
                            Assert.assertEquals(0, countFactoryRows(f2));
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                }
            }

            // 10. Non-throwing-only NullExtensionProbeState OOM deferral:
            //     (a) unguarded pruned json_extract preceding COND_SCAN_UNCONDITIONAL (AND false)
            //     (b) unguarded pruned json_extract inside NullExtensionProbeScope ahead of false RuntimeConstGate
            //     (c) compound prunedGuard (needsNullExtPrune=true) behind false RuntimeConstGate straddling t0.a=$2
            execute("CREATE TABLE oom_t0 (id INT, a INT, j VARCHAR)");
            execute("CREATE TABLE oom_t1 (id INT, b INT, s STRING, m INT)");
            execute("CREATE TABLE oom_t2 (id INT, m INT)");
            execute("INSERT INTO oom_t2 VALUES (1, 1)");
            execute("CREATE TABLE oom_t3 (id INT, m INT)");
            execute("CREATE TABLE oom_t4 (k INT, k2 INT, m INT, y INT)");
            execute("CREATE TABLE oom_t5 (k INT, a INT)");

            final String oomUnconditionalSiblingSql = """
                    SELECT oom_t0.id, oom_t1.id, oom_t2.id, oom_t3.id
                    FROM oom_t0
                    INNER JOIN oom_t1 ON oom_t1.id = oom_t0.id
                    RIGHT JOIN oom_t2 ON oom_t2.id = oom_t0.id
                    FULL JOIN oom_t3 ON oom_t3.id = oom_t0.id
                    WHERE json_extract($1, '$.a') = oom_t1.s
                      AND ((oom_t0.a = $2 AND false) OR false)
                    """;
            final String oomScopeRuntimeGateSql = """
                    SELECT oom_t0.id, oom_t5.k
                    FROM oom_t0
                    RIGHT JOIN oom_t2 ON oom_t0.id = oom_t2.id
                    INNER JOIN oom_t4 ON oom_t2.m = oom_t4.k AND oom_t0.a = oom_t4.k2
                    RIGHT JOIN oom_t3 ON oom_t4.m = oom_t3.id
                    INNER JOIN oom_t5 ON oom_t3.m = oom_t5.k
                    WHERE json_extract(coalesce(oom_t0.j, $1), '$.a') = 'x'
                      AND (oom_t4.y = 1 OR $2)
                      AND ((oom_t3.id > 0 AND oom_t5.a > 0 AND false) OR $3)
                    """;
            final String oomCompoundGuardGateSql = """
                    SELECT oom_t0.id, oom_t1.id, oom_t2.id, oom_t3.id
                    FROM oom_t0
                    INNER JOIN oom_t1 ON oom_t1.id = oom_t0.id AND $4 = 1
                    RIGHT JOIN oom_t2 ON oom_t2.id = oom_t0.id
                    FULL JOIN oom_t3 ON oom_t3.id = oom_t0.id
                    WHERE oom_t1.b = $1
                      AND oom_t0.a = $2
                      AND json_extract($3, '$.a') = oom_t1.s
                    """;

            bindVariableService.clear();
            bindVariableService.setStr(0, "{\"a\":\"abc\"}");
            bindVariableService.setInt(1, 1);
            try (RecordCursorFactory fUncond = select(oomUnconditionalSiblingSql)) {
                bindVariableService.clear();
                bindVariableService.setVarchar(0, new Utf8String("{\"a\":\"abc\"}"));
                bindVariableService.setBoolean(1, false);
                bindVariableService.setBoolean(2, false);
                try (RecordCursorFactory fScopeGate = select(oomScopeRuntimeGateSql)) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 1);
                    bindVariableService.setInt(1, 1);
                    bindVariableService.setStr(2, "{\"a\":\"abc\"}");
                    bindVariableService.setInt(3, 1);
                    try (RecordCursorFactory fCompoundGate = select(oomCompoundGuardGateSql)) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                        try {
                            bindVariableService.clear();
                            bindVariableService.setStr(0, bigJson);
                            bindVariableService.setInt(1, 1);
                            Assert.assertEquals(0, countFactoryRows(fUncond));

                            bindVariableService.clear();
                            bindVariableService.setVarchar(0, new Utf8String(bigJson));
                            bindVariableService.setBoolean(1, false);
                            bindVariableService.setBoolean(2, false);
                            Assert.assertEquals(0, countFactoryRows(fScopeGate));

                            bindVariableService.clear();
                            bindVariableService.setInt(0, Numbers.INT_NULL);
                            bindVariableService.setInt(1, 999);
                            bindVariableService.setStr(2, bigJson);
                            bindVariableService.setInt(3, 0);
                            Assert.assertEquals(0, countFactoryRows(fCompoundGate));
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
                    }
                }
            }

            // 11. SqlExecutionResources.releaseFrom(0, null) nulls backing ObjList slots beyond setPos(0)
            //     so recycled QueryRegistry.Entry objects do not retain closed probe resources on the heap.
            final SqlExecutionResources probeResources = new SqlExecutionResources();
            final AtomicBoolean resourceCleared = new AtomicBoolean(false);
            final SqlExecutionResource syntheticResource = new SqlExecutionResource() {
                @Override
                public void clear() {
                    resourceCleared.set(true);
                }
            };
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.setExecutionResources(probeResources);
                Assert.assertTrue(syntheticResource.registerWith(ctx));
                Assert.assertEquals(1, probeResources.resourceCount());
                Assert.assertNull(probeResources.releaseFrom(0, null));
                Assert.assertTrue(resourceCleared.get());
                Assert.assertEquals(0, probeResources.resourceCount());
                Assert.assertTrue(probeResources.hasOnlyNullsBeyondSizeForTesting());
                probeResources.close();
                Assert.assertTrue(probeResources.hasOnlyNullsBeyondSizeForTesting());
                ctx.setExecutionResources(null);
            }
        });
    }

    @Test
    public void testNullExtensionFilterEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            createCoreTables();
            execute("CREATE TABLE t3 (k INT, v INT)");
            execute("INSERT INTO t3 VALUES (0, 10), (1, 20), (NULL, 30), (NULL, 40)");
            execute("CREATE TABLE t_gate (k INT)");
            execute("INSERT INTO t_gate VALUES (0), (1), (2), (3)");

            // 1. RuntimeConstGate before RIGHT JOIN t1 skips opening t0 when $2 = 0:
            //    switching ($1=1, $2=1) -> ($1=NULL, $2=0) must NOT read a stale guard from execution #1.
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

            // 2. Constant-folded unconditional probe (probeFilter.isConstant() && !passesNull):
            //    t0 gets an unconditional filtered scan (no Conditional Filter) and t1 gets unconditional Null-Extension Filter.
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
                    .assertsPlanContaining("Null-Extension Filter");
            assertQuery(foldedUncondSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Conditional Filter", "Conditional Null-Extension Filter");
            assertMatchesReferenceForBinds(foldedUncondSql, foldedUncondRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            // Same for generateConditionalTableQuery() with interval access path + folded probe=false.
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
                    .assertsPlanContaining("Null-Extension Filter");
            assertQuery(foldedTableUncondSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Conditional Filter", "Conditional Null-Extension Filter");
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

            // 3. NestedLoopRightJoin (surviving interval scan on t0) and NestedLoopFullJoin (surviving cheap filter on t0):
            //    both implement OuterJoinRecordSource and receive Conditional Null-Extension Filter.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Nested Loop Right Join", "Interval forward scan on: t0");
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Nested Loop Full Join");
            assertMatchesReferenceForBinds(nlFullSql, nlFullRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // 4. HashFullOuterJoin switching between unswapped filtering ($1=2, 1) and swapped unfiltered ($1=NULL),
            //    with an unmatched master key (k=99) verifying unmatched left rows are preserved while unmatched right rows drop.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Hash Full Outer Join Light");
            assertMatchesReferenceForBinds(swappedFullSql, swappedFullRef,
                    s -> s.setInt(0, 2),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 1)
            );

            // 5. Const-false RIGHT JOIN ON frees master (and t0's Conditional Filter) while keeping the join loop alive;
            //    no dangling guard ref may survive to t1 or t3.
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
                    .assertsPlanNotContaining("Null-Extension Filter");
            assertMatchesReferenceForBinds(constFalseRightSql, constFalseRightRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            // 6. Nested subquery with its own Conditional Filter inside an outer star FULL JOIN whose outer WHERE is pruned:
            //    inner conditional scan outcome must NOT leak into the outer join level.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter guard: to_lowercase(s)=$1::string");
            assertQuery(nestedIsolationSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Conditional Null-Extension Filter guard: c=$0::int");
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

            // 7. Const-false LEFT JOIN ON frees slave (and clears slaveCondScanOutcome/Guard) before downstream RIGHT JOINs.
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

            // 8. RuntimeConstGate directly between OuterJoinRecordSource (Hash RIGHT, NestedLoopRight, NestedLoopFull)
            //    and Conditional Null-Extension Filter: first execution has gate=false so outerJoinSource.getOuterJoinRecord() == null.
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
            final String postJoinGatePlan = planFrom(postJoinGateOnIntermediateSql, "Conditional Null-Extension Filter");
            Assert.assertTrue(postJoinGatePlan, postJoinGatePlan.contains("Filter filter: $1::int=1"));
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

            // Same postJoinWhereClause RuntimeConstGate directly over NestedLoopRightJoin and NestedLoopFullJoin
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
            final String nlRightGatePlan = planFrom(nlRightPostJoinGateSql, "Conditional Null-Extension Filter");
            Assert.assertTrue(nlRightGatePlan, nlRightGatePlan.contains("Filter filter: $1::int=1"));
            Assert.assertTrue(nlRightGatePlan, nlRightGatePlan.contains("Nested Loop Right Join"));
            try (RecordCursorFactory factory = select(nlRightPostJoinGateSql)) {
                final OuterJoinRecordSource nlRightSource = findOuterJoinSource(factory);
                Assert.assertNotNull(nlRightSource);
                Assert.assertNull("NestedLoopRightJoin outerJoinRecord must be null before cursor opens",
                        nlRightSource.getOuterJoinRecord());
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

            // 9. Non-equi final FULL JOIN (context == null, outerJoinExpression references t0) exercises
            //    the outerJoinExpression path in suffix-min isNullExtensionMatched(), and linear chain
            //    exercises isNullExtensionMatched() == false with cheap INT predicate + LIMIT (expectLimitedIteration).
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Nested Loop Full Join");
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
                    .assertsPlanContaining("Conditional Filter");
            assertQuery(linearCheapSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Null-Extension Filter");
            assertMatchesReferenceForBinds(linearCheapSql, linearCheapRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL)
            );

            // 10. Repeated CTE and outer WHERE over subquery wrapping multi-RIGHT JOIN with inner Conditional Null-Extension Filter.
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

            // 11. CROSS JOIN prefix where no outer join references t0 (execPos 0): suffix-min loop completes
            //     with runningMinRef == 1 (t1) without hitting 0 early, and t2 still receives Conditional Null-Extension Filter.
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Conditional Filter");
            assertMatchesReferenceForBinds(crossPrefixSql, crossPrefixRef,
                    s -> s.setInt(0, 1),
                    s -> s.setInt(0, Numbers.INT_NULL),
                    s -> s.setInt(0, 2)
            );

            // 12. LIMIT without ORDER BY + trailing NestedLoopRightJoin over Conditional Null-Extension Filter:
            //     exercises expectLimitedIteration(), getBaseFactory() / isRewindRecomputing(), and toTop().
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
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Nested Loop Right Join");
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
    public void testProbeCairoExceptionDeferralOomAndInterruption() throws Exception {
        assertMemoryLeak(() -> {
            // 1) Non-fatal CairoException in probeFilter on empty tables:
            //    dateadd($1, $2, ce0.ts) references column ce0.ts (so it evaluates per row, not in init())
            //    and with non-constant unit $1='d' and NULL stride $2 throws non-fatal
            //    CairoException("`null` is not a valid stride").
            //    shouldFilter() catches it, returns false (unfiltered fallback), and empty join yields 0 rows cleanly.
            execute("CREATE TABLE ce0 (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ce2 (k INT)");
            final String dateAddSql = "SELECT ce0.k, ce2.k FROM ce0 RIGHT JOIN ce2 ON ce2.k = ce0.k"
                    + " WHERE dateadd($1, $2, ce0.ts) >= '2024-01-01'::TIMESTAMP";
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            bindVariableService.setInt(1, 1);
            assertQuery(dateAddSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Filter");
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

            // Once ce2 has a row, the kept post-join filter evaluates dateadd($1, $2, NULL) and reports the error.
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

            // 2) Probe OOM CairoException (e.isOutOfMemory() == true) MUST propagate even on empty tables:
            //    when $1 is NULL, eo0.c = $1 evaluates to true on NullRecord and evaluates json_extract($2, '$.a'),
            //    which exceeds the per-query memory limit during probe evaluation.
            execute("CREATE TABLE eo0 (c INT, k INT, s VARCHAR)");
            execute("CREATE TABLE eo2 (k INT)");
            final String oomSql = "SELECT eo0.k, eo2.k FROM eo0 RIGHT JOIN eo2 ON eo2.k = eo0.k"
                    + " WHERE eo0.c = $1 AND json_extract($2, '$.a') = eo0.s";
            final String largeJson = "{\"a\":\"" + "x".repeat(4096) + "\"}";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, largeJson);
            assertQuery(oomSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Filter");

            try (RecordCursorFactory factory = select(oomSql)) {
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                bindVariableService.setStr(1, largeJson);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024L);
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected OOM CairoException from probe evaluation");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // After lifting the limit, the same compiled factory succeeds cleanly.
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .returns("k\tk1\n");
            }

            // 3) Probe interruption CairoException (e.isInterruption() == true) MUST propagate and close probe state.
            final AtomicBoolean probeClosed = new AtomicBoolean(false);
            final BooleanFunction cancellingProbe = new BooleanFunction() {
                @Override
                public void cursorClosed() {
                    probeClosed.set(true);
                }

                @Override
                public boolean getBool(Record rec) {
                    throw CairoException.queryCancelled();
                }
            };
            final RecordCursorFactory filtered = select("SELECT x FROM long_sequence(1)");
            final RecordCursorFactory unfiltered = select("SELECT x FROM long_sequence(2)");
            try (ConditionalScanFilterRecordCursorFactory cond = new ConditionalScanFilterRecordCursorFactory(
                    filtered,
                    unfiltered,
                    true,
                    cancellingProbe,
                    NullRecordFactory.getInstance(unfiltered.getMetadata())
            )) {
                try (RecordCursor ignored = cond.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected interruption CairoException from probe evaluation");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isInterruption()", e.isInterruption());
                    Assert.assertTrue("expected isCancellation()", e.isCancellation());
                }
                Assert.assertTrue("probeFilter.cursorClosed() must run in finally", probeClosed.get());
            }
        });
    }

    @Test
    public void testUnstableRndIntervalNotPushedIntoConditionalFilter() throws Exception {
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
                            .assertsPlanNotContaining("Conditional Filter");
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertNull(findConditionalFactory(factory));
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

    private static ObjList<ConditionalScanFilterRecordCursorFactory> findAllConditionalFactories(RecordCursorFactory factory) {
        final ObjList<ConditionalScanFilterRecordCursorFactory> found = new ObjList<>();
        if (factory instanceof ConditionalScanFilterRecordCursorFactory cond) {
            found.add(cond);
        }
        final class ConditionalFactoriesFinder extends TextPlanSink {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof ConditionalScanFilterRecordCursorFactory cond) {
                    found.add(cond);
                }
                return super.child(p);
            }
        }
        final ConditionalFactoriesFinder finder = new ConditionalFactoriesFinder();
        finder.of(factory, sqlExecutionContext);
        return found;
    }

    private static ConditionalScanFilterRecordCursorFactory findConditionalFactory(RecordCursorFactory factory) {
        if (factory instanceof ConditionalScanFilterRecordCursorFactory cond) {
            return cond;
        }
        final class ConditionalFactoryFinder extends TextPlanSink {
            private ConditionalScanFilterRecordCursorFactory found;

            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof ConditionalScanFilterRecordCursorFactory cond) {
                    Assert.assertNull("expected a single ConditionalScanFilterRecordCursorFactory", found);
                    found = cond;
                }
                return super.child(p);
            }
        }
        final ConditionalFactoryFinder finder = new ConditionalFactoryFinder();
        finder.of(factory, sqlExecutionContext);
        return finder.found;
    }

    private static ObjList<NullExtensionFilterRecordCursorFactory> findNullExtensionFilterFactories(RecordCursorFactory factory) {
        final ObjList<NullExtensionFilterRecordCursorFactory> found = new ObjList<>();
        if (factory instanceof NullExtensionFilterRecordCursorFactory nef) {
            found.add(nef);
        }
        final class NullExtensionFinder extends TextPlanSink {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof NullExtensionFilterRecordCursorFactory nef) {
                    found.add(nef);
                }
                return super.child(p);
            }
        }
        final NullExtensionFinder finder = new NullExtensionFinder();
        finder.of(factory, sqlExecutionContext);
        return found;
    }

    private static OuterJoinRecordSource findOuterJoinSource(RecordCursorFactory factory) {
        if (factory instanceof OuterJoinRecordSource ojs) {
            return ojs;
        }
        final class OuterJoinSourceFinder extends TextPlanSink {
            private OuterJoinRecordSource found;

            @Override
            public PlanSink child(Plannable p) {
                if (found == null && p instanceof OuterJoinRecordSource ojs) {
                    found = ojs;
                }
                return super.child(p);
            }
        }
        final OuterJoinSourceFinder finder = new OuterJoinSourceFinder();
        finder.of(factory, sqlExecutionContext);
        return finder.found;
    }

    private static NullExtensionProbeScopeRecordCursorFactory findScopeFactory(RecordCursorFactory factory) {
        if (factory instanceof NullExtensionProbeScopeRecordCursorFactory scope) {
            return scope;
        }
        final class ScopeFinder extends TextPlanSink {
            private NullExtensionProbeScopeRecordCursorFactory found;

            @Override
            public PlanSink child(Plannable p) {
                if (found == null && p instanceof NullExtensionProbeScopeRecordCursorFactory scope) {
                    found = scope;
                }
                return super.child(p);
            }
        }
        final ScopeFinder finder = new ScopeFinder();
        finder.of(factory, sqlExecutionContext);
        return finder.found;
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
