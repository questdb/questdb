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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.table.ConditionalScanFilterRecordCursorFactory;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;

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
    public void testMultiOuterJoinPrunedConditionalScanSkipsNullExtensionWrappers() throws Exception {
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
                        .assertsPlanNotContaining("Conditional Filter", "Null-Extension Filter");
                assertMatchesReferenceForBinds(pair[0], pair[1],
                        s -> s.setStr(0, "alpha%"),
                        s -> s.setStr(0, null),
                        s -> s.setStr(0, "beta%"),
                        s -> s.setStr(0, "no_match%")
                );
            }

            // 2. 4-table star FULL JOIN with multiple expensive lower() predicates (all pruned from s0)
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
                    .assertsPlanNotContaining("Conditional Filter", "Null-Extension Filter");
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

            // 3. Guarded non-throwing expensive predicate (previously escaped pruning via SCAN_FILTER_COPY_AMPLIFIED)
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
                    .assertsPlanNotContaining("Conditional Filter", "Null-Extension Filter");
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

            // 4. Chain with final star (non-equi outerJoinExpression) exercises O(N) suffix-min isNullExtensionMatched
            final String chainEndStarSql = """
                    SELECT s0.id, s1.v, s2.v, s3.v
                    FROM s0
                    FULL JOIN s1 ON s1.id = s0.id
                    FULL JOIN s2 ON s2.id = s1.id
                    FULL JOIN s3 ON s3.id = s0.id AND s3.v > s1.v
                    WHERE s0.s ILIKE $1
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
                    ) WHERE s ILIKE $1
                    ORDER BY id, v, v1, v2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha%");
            assertQuery(chainEndStarSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Conditional Filter", "Null-Extension Filter");
            assertMatchesReferenceForBinds(chainEndStarSql, chainEndStarRef,
                    s -> s.setStr(0, "alpha%"),
                    s -> s.setStr(0, null)
            );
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
            //    m2 gets Conditional Null-Extension Filter guarded ONLY by v=$1::int (m1's surviving filter).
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
            Assert.assertTrue(onePrunedPlan, onePrunedPlan.contains("Conditional Null-Extension Filter guard: v=$1::int"));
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
            bindVariableService.setStr(0, "2024-01-06");
            assertQuery(nlRightSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Nested Loop Right Join", "Interval forward scan on: t0");
            assertMatchesReferenceForBinds(nlRightSql, nlRightRef,
                    s -> s.setStr(0, "2024-01-06"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "2024-01-05")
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

            // 4. Swapped HashFullOuterJoin (|t0| < |t_big|): FullOuterJoinRecord.hasMaster() flips properly on swap.
            execute("CREATE TABLE t_big (k INT, v INT)");
            execute("INSERT INTO t_big SELECT (x % 15)::int, x::int FROM long_sequence(50)");
            execute("INSERT INTO t_big VALUES (NULL, 999)");
            final String swappedFullSql = """
                    SELECT t0.c, t0.k, b.v, t3.k
                    FROM t0
                    FULL JOIN t_big b ON b.k = t0.k
                    FULL JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, b.v, t3.k
                    """;
            final String swappedFullRef = """
                    SELECT c, k, v, k1 FROM (
                        SELECT t0.c, t0.k, b.v, t3.k AS k1
                        FROM t0
                        FULL JOIN t_big b ON b.k = t0.k
                        FULL JOIN t3 ON t3.k = t0.k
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
                    .assertsPlanNotContaining("Null-Extension Filter");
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

            // 7. Const-false LEFT JOIN ON frees slave with its own Conditional Filter before downstream RIGHT JOINs;
            //    and postJoinWhereClause on intermediate RIGHT JOIN sits cleanly below Conditional Null-Extension Filter.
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

            // 8. RuntimeConstGate on an intermediate RIGHT JOIN's postJoinWhereClause (INNER ON anchored on t1):
            //    first execution has gate=false so outerJoinSource.getOuterJoinRecord() == null; second has gate=true.
            final String postJoinGateOnIntermediateSql = """
                    SELECT t0.c, t0.k, t1.k, t3.k
                    FROM t0
                    RIGHT JOIN t1 ON t1.k = t0.k
                    INNER JOIN t_gate g ON g.k = t1.k AND $2 = 1
                    RIGHT JOIN t3 ON t3.k = t0.k
                    WHERE t0.c = $1
                    ORDER BY t0.k, t1.k, t3.k
                    """;
            final String postJoinGateOnIntermediateRef = """
                    SELECT c, k, k1, k2 FROM (
                        SELECT t0.c, t0.k, t1.k AS k1, t3.k AS k2
                        FROM t0
                        RIGHT JOIN t1 ON t1.k = t0.k
                        INNER JOIN t_gate g ON g.k = t1.k AND $2 = 1
                        RIGHT JOIN t3 ON t3.k = t0.k
                        LIMIT 1_000_000_000
                    ) WHERE c = $1
                    ORDER BY k, k1, k2
                    """;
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
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 1);
                    },
                    s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 0);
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

            // 10. Shared CTE (QueryModelWrapper) and outer WHERE over view wrapping multi-RIGHT JOIN with
            //     inner Conditional Null-Extension Filter (exercises preExistingGuardTable & QueryModelWrapper).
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
            //     exercises expectLimitedIteration(), getBaseFactory() / isRewindRecomputing(), getScanDirection(), and toTop().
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
            bindVariableService.setStr(0, "2024-01-05");
            assertQuery(limitNoOrderSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Conditional Null-Extension Filter", "Nested Loop Right Join");
            assertMatchesReferenceForBinds(limitNoOrderSql, limitNoOrderRef,
                    s -> s.setStr(0, "2024-01-05"),
                    s -> s.setStr(0, null),
                    s -> s.setStr(0, "2024-01-06")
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
