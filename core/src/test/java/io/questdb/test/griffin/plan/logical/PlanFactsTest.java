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

package io.questdb.test.griffin.plan.logical;

import io.questdb.ParanoiaState;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.TableRowCountProbe;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.NonDeterministicCalls;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.engine.functions.rnd.RndLongFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.BuildSideRule;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinEquality;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanFacts;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntList;
import io.questdb.std.Long256Impl;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

public class PlanFactsTest extends AbstractCairoTest {
    private static final String SQL = "SELECT x FROM t WHERE x > 1 ORDER BY x LIMIT 3";

    @Test
    public void testBuildSideRuleChoosesBySize() {
        final TableRowCountProbe masterTable = new TableRowCountProbe();
        final TableRowCountProbe slaveTable = new TableRowCountProbe();
        masterTable.setRowCount(4);
        slaveTable.setRowCount(9);
        final BuildSideRule rule = new BuildSideRule(masterTable, Long.MAX_VALUE, true, true, slaveTable, Long.MAX_VALUE, false, true);
        // both cursors report their rows: the input with fewer, the slave on a tie
        Assert.assertEquals(BuildSide.MASTER, rule.chooseBySize(3, 4));
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(4, 4));
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(4, 3));
        // the filtered slave holds between none and the 9 rows of its table, more than twice the 4 rows of the master
        Assert.assertEquals(BuildSide.MASTER, rule.chooseBySize(4, -1));
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(5, -1));
        slaveTable.setRowCount(8);
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(4, -1));
        Assert.assertEquals(BuildSide.MASTER, rule.chooseBySize(3, -1));
        // a master whose cursor cannot tell holds between none and the 4 rows of its table
        Assert.assertEquals(BuildSide.MASTER, rule.chooseBySize(-1, 3));
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(-1, 2));
        // neither cursor tells: the input of the smaller table, the slave on a tie
        Assert.assertEquals(BuildSide.MASTER, rule.chooseBySize(-1, -1));
        masterTable.setRowCount(8);
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(-1, -1));
        // a scan that has not opened leaves its input without a row bound
        masterTable.setRowCount(-1);
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(-1, 1_000_000));
        slaveTable.setRowCount(-1);
        Assert.assertEquals(BuildSide.MASTER, rule.chooseBySize(1_000_000, -1));
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(-1, -1));
        // reported rows past half of Long.MAX_VALUE do not overflow
        slaveTable.setRowCount(9);
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(Long.MAX_VALUE, -1));
        Assert.assertEquals(BuildSide.SLAVE, rule.chooseBySize(Long.MAX_VALUE, Long.MAX_VALUE - 1));

        // the LIMITs of constant bounds cap the bounds of the tables, and bound an input no table bounds
        final TableRowCountProbe cappedTable = new TableRowCountProbe();
        cappedTable.setRowCount(100);
        final BuildSideRule capped = new BuildSideRule(cappedTable, 3, true, true, null, 5, false, true);
        Assert.assertEquals(BuildSide.MASTER, capped.chooseBySize(-1, 2));
        Assert.assertEquals(BuildSide.MASTER, capped.chooseBySize(2, -1));
        Assert.assertEquals(BuildSide.SLAVE, capped.chooseBySize(3, -1));
        Assert.assertEquals(BuildSide.MASTER, capped.chooseBySize(-1, -1));

        // a LIMIT whose count only execution knows may leave the slave fewer rows than its bound, so the rule takes
        // no bound for a slave whose cursor cannot tell, unless the LIMIT bounds the master too
        final BuildSideRule runtimeLimited = new BuildSideRule(masterTable, Long.MAX_VALUE, true, false, slaveTable, Long.MAX_VALUE, false, true);
        masterTable.setRowCount(4);
        Assert.assertEquals(BuildSide.SLAVE, runtimeLimited.chooseBySize(1, -1));
        Assert.assertEquals(BuildSide.MASTER, runtimeLimited.chooseBySize(1, 2));
        Assert.assertEquals(BuildSide.MASTER, runtimeLimited.chooseBySize(-1, 3));
    }

    @Test
    public void testClearChecksObjectsPoolsHandedOut() {
        final PlanNodePools pools = new PlanNodePools(configuration);
        pools.clear();
        Assert.assertEquals(0, pools.getCheckedObjectCount());
        pools.scans.next();
        pools.scans.next();
        pools.limits.next();
        pools.clear();
        Assert.assertEquals(3, pools.getCheckedObjectCount());
        pools.scans.next();
        pools.clear();
        Assert.assertEquals(3, pools.getCheckedObjectCount());
        pools.scans.peekQuick(1).setHints(ScanPlan.HINT_NO_INDEX);
        final AssertionError error = Assert.assertThrows(AssertionError.class, pools::clear);
        TestUtils.assertContains(error.getMessage(), PlanFacts.CLEARED_FACT + ": ScanPlan.hints");
        pools.scans.peekQuick(1).clear();
        for (int i = 0; i < 9; i++) {
            pools.projects.next();
        }
        pools.clear();
        Assert.assertEquals(12, pools.getCheckedObjectCount());
    }

    @Test
    public void testClearedPoolObjectKeepsFact() {
        final PlanNodePools pools = new PlanNodePools(configuration);
        pools.scans.next().of(tableToken(), 2, 0).setHints(ScanPlan.HINT_NO_INDEX);
        pools.clear();
        pools.scans.peekQuick(0).setHints(ScanPlan.HINT_NO_INDEX);
        final AssertionError error = Assert.assertThrows(AssertionError.class, pools::clear);
        TestUtils.assertContains(error.getMessage(), PlanFacts.CLEARED_FACT + ": ScanPlan.hints");
    }

    @Test
    public void testClearedExpressionAndJoinGraphPoolsAreVerified() {
        final PlanNodePools pools = new PlanNodePools(configuration);
        pools.columns.next().of(1, ColumnType.INT, 5);
        pools.joinDependencies.next().of(2);
        pools.joinEqualities.next().of(0, 1, "a", 2, 1, 2, "b", 4);
        pools.joinGraphs.next().getLateInputs().add(1);
        pools.clear();

        pools.columns.peekQuick(0).of(1, ColumnType.INT, 5);
        final AssertionError exprErr = Assert.assertThrows(AssertionError.class, pools::clearExpressions);
        TestUtils.assertContains(exprErr.getMessage(), PlanFacts.CLEARED_FACT + ": ColumnExpression");
        pools.columns.peekQuick(0).clear();
        pools.clearExpressions();

        pools.joinDependencies.peekQuick(0).of(3);
        final AssertionError depErr = Assert.assertThrows(AssertionError.class, pools::clear);
        TestUtils.assertContains(depErr.getMessage(), PlanFacts.CLEARED_FACT + ": JoinDependency");
        pools.joinDependencies.peekQuick(0).clear();

        pools.joinGraphs.peekQuick(0).getLateInputs().add(1);
        final AssertionError graphErr = Assert.assertThrows(AssertionError.class, pools::clear);
        TestUtils.assertContains(graphErr.getMessage(), PlanFacts.CLEARED_FACT + ": JoinGraph");
        pools.joinGraphs.peekQuick(0).clear();
        pools.clear();
    }

    @Test
    public void testClearedConstantOuterColumnSubqueryAndWindowJoinStepVerified() {
        final JoinEquality freshEq = JoinEquality.FACTORY.newInstance();
        Assert.assertEquals(-1, freshEq.getLeftColumnId());
        Assert.assertEquals(-1, freshEq.getRightColumnId());
        Assert.assertEquals(-1, freshEq.getLeftPosition());
        Assert.assertEquals(-1, freshEq.getRightPosition());
        Assert.assertEquals(-1, freshEq.getLeftSource());
        Assert.assertEquals(-1, freshEq.getRightSource());

        final PlanNodePools pools = new PlanNodePools(configuration);

        // Populate every ConstantExpression scratch buffer and multi-word value, then verify clear() resets all of them.
        final ConstantExpression constant = pools.constants.next();
        constant.ofVarchar(new Utf8String("é中"), 0);
        Assert.assertEquals("é中", constant.getText().toString());
        constant.ofString("hello", 0);
        Assert.assertEquals("hello", constant.getUtf8().toString());
        final Long256Impl l256 = new Long256Impl();
        l256.setAll(1, 2, 3, 4);
        constant.ofLong256(l256, 0);
        constant.ofDecimal(ColumnType.getDecimalType(76, 2), 1, 2, 3, 4, 0);

        final OuterColumnExpression outer = pools.outerColumns.next().of(1, ColumnType.SYMBOL, 0, true);
        Assert.assertTrue(outer.isSymbolTableStatic());

        final ScanPlan sqScan = pools.scans.next().of(tableToken(), 1, 0);
        sqScan.getOutput().add(0, "ts", ColumnType.TIMESTAMP, true);
        sqScan.getOutput().setTimestampIndex(0);
        final Subquery sq = pools.subqueries.next().of(sqScan, 1, true);
        Assert.assertEquals(0, sq.getBoundOutput().getTimestampIndex());

        final WindowJoinStep step = pools.windowJoinSteps.next();
        step.setSymbolKey(1, 2, null);

        // Full pool clear must reset every field and pass paranoia verification.
        pools.clear();

        // Paranoia catches a leaked decimal high word on ConstantExpression.
        pools.constants.peekQuick(0).ofDecimal(ColumnType.getDecimalType(76, 2), 1, 0, 0, 0, 0);
        final AssertionError constErr = Assert.assertThrows(AssertionError.class, pools::clearExpressions);
        TestUtils.assertContains(constErr.getMessage(), PlanFacts.CLEARED_FACT + ": ConstantExpression");
        pools.constants.peekQuick(0).clear();
        pools.clearExpressions();

        // Paranoia catches a leaked isSymbolKeyPlanned on WindowJoinStep.
        pools.windowJoinSteps.peekQuick(0).setSymbolKey(-1, -1, null);
        final AssertionError stepErr = Assert.assertThrows(AssertionError.class, pools::clear);
        TestUtils.assertContains(stepErr.getMessage(), PlanFacts.CLEARED_FACT + ": WindowJoinStep.isSymbolKeyPlanned");
        pools.windowJoinSteps.peekQuick(0).clear();
        pools.clear();
    }

    @Test
    public void testNonDeterministicCallsRejectResetsAfterFindOffender() throws Exception {
        final PlanNodePools pools = new PlanNodePools(configuration);
        final NonDeterministicCalls calls = new NonDeterministicCalls();
        final FunctionFactoryDescriptor overload = new FunctionFactoryDescriptor(new RndLongFunctionFactory());
        final FunctionExpression nonDet = pools.functions.next().of(
                overload, new ObjList<>(), new IntList(), ColumnType.LONG, BoundExpression.NON_DETERMINISTIC, 7
        );
        final ScanPlan scan = pools.scans.next().of(tableToken(), 1, 0);
        final FilterPlan detPlan = pools.filters.next().of(scan, pools.constants.next().ofBoolean(true, 0), 0);

        Assert.assertNotNull(calls.findOffender(nonDet, BoundExpression.NON_DETERMINISTIC));
        Assert.assertEquals(7, calls.getOffenderPosition());
        // Calling reject() after findOffender() must not trip on the prior offenderName.
        sqlExecutionContext.setAllowNonDeterministicFunction(false);
        try {
            calls.reject(detPlan, sqlExecutionContext);
        } finally {
            sqlExecutionContext.setAllowNonDeterministicFunction(true);
        }
        calls.clear();
        Assert.assertEquals(-1, calls.getOffenderPosition());
        pools.clear();
    }

    @Test
    public void testPhysicalPropertiesCacheClearedOnPoolReset() {
        final PlanNodePools pools = new PlanNodePools(configuration);
        final ScanPlan scan = pools.scans.next().of(tableToken(), 2, 0);
        scan.getOutput().add(0, "ts", ColumnType.TIMESTAMP, true);
        scan.getOutput().setTimestampIndex(0);
        scan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
        final SortPlan sort = pools.sorts.next().of(scan, 0);
        sort.setAlgorithm(SortPlan.Algorithm.INPUT_ORDER);
        LogicalPlan current = sort;
        for (int i = 0; i < 8; i++) {
            final FilterPlan filter = pools.filters.next().of(current, pools.constants.next().ofBoolean(true, 0), 0);
            filter.setAlgorithm(FilterPlan.Algorithm.SERIAL);
            current = filter;
        }
        final LogicalPlan root = current;
        root.freezePhysicalProperties();
        Assert.assertEquals(PhysicalProperties.Capability.YES, PhysicalProperties.supportsRandomAccess(root));
        Assert.assertEquals(0, PhysicalProperties.timestampIndex(root));
        root.walkTopDown(node -> {
            Assert.assertTrue(node.isPhysicalFrozen());
            Assert.assertNotEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, node.getCachedDerivedProperties());
            Assert.assertNotEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, node.getCachedTimestampIndex());
            return TreeWalk.CONTINUE;
        });

        root.setOutputCopy(RowCopy.REPLAY);
        Assert.assertEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, root.getCachedDerivedProperties());
        Assert.assertEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, root.getCachedTimestampIndex());
        Assert.assertEquals(PhysicalProperties.Capability.NO, PhysicalProperties.supportsRandomAccess(root));
        Assert.assertNotEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, root.getCachedDerivedProperties());

        pools.clear();
        Assert.assertFalse(scan.isPhysicalFrozen());
        Assert.assertEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, scan.getCachedDerivedProperties());
        Assert.assertEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, scan.getCachedTimestampIndex());
        Assert.assertFalse(root.isPhysicalFrozen());
        Assert.assertEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, root.getCachedDerivedProperties());
        Assert.assertEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, root.getCachedTimestampIndex());

        // Pool verification catches a leaked freeze/cache flag on a cleared node.
        pools.scans.peekQuick(0).freezePhysicalProperties();
        final AssertionError error = Assert.assertThrows(AssertionError.class, pools::clear);
        TestUtils.assertContains(error.getMessage(), PlanFacts.CLEARED_FACT + ": ScanPlan.isPhysicalFrozen");
        pools.scans.peekQuick(0).clear();
        pools.clear();
    }

    @Test
    public void testPhysicalPropertiesMemoizedWhenFrozen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT x, ts FROM (SELECT x, ts FROM t WHERE x > 1) WHERE x < 10 ORDER BY ts LIMIT 3",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                // Unfrozen plan does not cache properties.
                final PhysicalProperties.Capability randomAccess = PhysicalProperties.supportsRandomAccess(plan);
                final PhysicalProperties.Capability pageFrames = PhysicalProperties.supportsPageFrameCursor(plan);
                final PhysicalProperties.Capability implementsLimit = PhysicalProperties.implementsLimit(plan);
                final PhysicalProperties.Capability followsAdvice = PhysicalProperties.followsOrderAdvice(plan);
                final PhysicalProperties.ScanDirection scanDirection = PhysicalProperties.scanDirection(plan);
                final int timestampIndex = PhysicalProperties.timestampIndex(plan);
                Assert.assertEquals(1, timestampIndex);
                plan.walkTopDown(node -> {
                    Assert.assertFalse(node.isPhysicalFrozen());
                    Assert.assertEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, node.getCachedDerivedProperties());
                    Assert.assertEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, node.getCachedTimestampIndex());
                    return TreeWalk.CONTINUE;
                });

                // Freezing enables zero-GC memoization with exact parity against uncached values.
                plan.freezePhysicalProperties();
                Assert.assertEquals(randomAccess, PhysicalProperties.supportsRandomAccess(plan));
                Assert.assertEquals(pageFrames, PhysicalProperties.supportsPageFrameCursor(plan));
                Assert.assertEquals(implementsLimit, PhysicalProperties.implementsLimit(plan));
                Assert.assertEquals(followsAdvice, PhysicalProperties.followsOrderAdvice(plan));
                Assert.assertEquals(scanDirection, PhysicalProperties.scanDirection(plan));
                Assert.assertEquals(timestampIndex, PhysicalProperties.timestampIndex(plan));
                Assert.assertNotEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, plan.getCachedDerivedProperties());
                Assert.assertNotEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, plan.getCachedTimestampIndex());
                final int cachedRootProps = plan.getCachedDerivedProperties();
                final int cachedRootTs = plan.getCachedTimestampIndex();

                // Unfreezing clears the seal and cached values across the tree.
                plan.unfreezePhysicalProperties();
                plan.walkTopDown(node -> {
                    Assert.assertFalse(node.isPhysicalFrozen());
                    Assert.assertEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, node.getCachedDerivedProperties());
                    Assert.assertEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, node.getCachedTimestampIndex());
                    return TreeWalk.CONTINUE;
                });

                // Stage transition also clears freeze and caches.
                plan.freezePhysicalProperties();
                Assert.assertEquals(randomAccess, PhysicalProperties.supportsRandomAccess(plan));
                Assert.assertEquals(timestampIndex, PhysicalProperties.timestampIndex(plan));
                Assert.assertEquals(cachedRootProps, plan.getCachedDerivedProperties());
                Assert.assertEquals(cachedRootTs, plan.getCachedTimestampIndex());
                plan.setStage(PlanStage.PHYSICAL);
                Assert.assertFalse(plan.isPhysicalFrozen());
                Assert.assertEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, plan.getCachedDerivedProperties());
                Assert.assertEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, plan.getCachedTimestampIndex());

                // Verify cache reuse without recomputation (non-paranoia) and staleness detection (paranoia).
                final ScanPlan scan = find(plan, ScanPlan.class);
                Assert.assertNotNull(scan);
                scan.freezePhysicalProperties();
                final PhysicalProperties.Capability scanRandomAccess = PhysicalProperties.supportsRandomAccess(scan);
                final int scanTs = PhysicalProperties.timestampIndex(scan);
                Assert.assertTrue(scanTs >= 0);

                // Mutate scan timestamp dropped bit while frozen: paranoia catches staleness,
                // while non-paranoia returns the cached timestamp index without recomputing.
                scan.setTimestampDropped(true);
                final AssertionError tsError = Assert.assertThrows(AssertionError.class, () -> PhysicalProperties.timestampIndex(scan));
                TestUtils.assertContains(tsError.getMessage(), "cached timestamp index mismatch");
                final boolean wasParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
                try {
                    ParanoiaState.PLAN_PARANOIA_MODE = false;
                    Assert.assertEquals(scanTs, PhysicalProperties.timestampIndex(scan));
                } finally {
                    ParanoiaState.PLAN_PARANOIA_MODE = wasParanoia;
                }
                scan.freezePhysicalProperties();
                Assert.assertEquals(-1, PhysicalProperties.timestampIndex(scan));

                // Same proof for cachedDerivedProperties: clearing access path changes derived properties.
                Assert.assertEquals(scanRandomAccess, PhysicalProperties.supportsRandomAccess(scan));
                scan.clearAccessPath();
                final AssertionError propsError = Assert.assertThrows(AssertionError.class, () -> PhysicalProperties.supportsRandomAccess(scan));
                TestUtils.assertContains(propsError.getMessage(), "cached derived properties mismatch");
                try {
                    ParanoiaState.PLAN_PARANOIA_MODE = false;
                    Assert.assertEquals(scanRandomAccess, PhysicalProperties.supportsRandomAccess(scan));
                } finally {
                    ParanoiaState.PLAN_PARANOIA_MODE = wasParanoia;
                }
                scan.freezePhysicalProperties();
                Assert.assertEquals(PhysicalProperties.Capability.UNKNOWN, PhysicalProperties.supportsRandomAccess(scan));
            }
        });
    }

    @Test
    public void testFrozenPhysicalPropertiesParityAcrossPlanShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k SYMBOL, y INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT k, sum(x) FROM a GROUP BY k ORDER BY k LIMIT 5",
                    "SELECT a.ts, a.x, b.y FROM a JOIN b ON a.k = b.k ORDER BY a.ts LIMIT 10",
                    "SELECT a.ts, a.x, b.y FROM a ASOF JOIN b ON (k)",
                    "SELECT ts, x, sum(x) OVER (PARTITION BY k ORDER BY ts) FROM a",
                    "SELECT x, ts FROM a UNION ALL SELECT y, ts FROM b ORDER BY ts LIMIT 5",
                    "SELECT ts, count() FROM a SAMPLE BY 1h FILL(NULL)"
            };
            for (String sql : queries) {
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final LogicalPlan root = compiler.getPlanForTesting();
                    root.freezePhysicalProperties();
                    // First walk populates caches; second walk hits caches and runs PLAN_PARANOIA_MODE parity checks.
                    for (int pass = 0; pass < 2; pass++) {
                        root.walkTopDown(node -> {
                            PhysicalProperties.supportsRandomAccess(node);
                            PhysicalProperties.supportsPageFrameCursor(node);
                            PhysicalProperties.implementsLimit(node);
                            PhysicalProperties.followsOrderAdvice(node);
                            PhysicalProperties.scanDirection(node);
                            PhysicalProperties.timestampIndex(node);
                            Assert.assertNotEquals(LogicalPlan.UNSET_DERIVED_PROPERTIES, node.getCachedDerivedProperties());
                            Assert.assertNotEquals(LogicalPlan.UNSET_TIMESTAMP_INDEX, node.getCachedTimestampIndex());
                            return TreeWalk.CONTINUE;
                        });
                    }
                    root.unfreezePhysicalProperties();
                }
            }
        });
    }

    @Test
    public void testPlanTableClearResetsAllState() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO pt VALUES ('2024-01-01', 'a', 1)");
            final PlanTables planTables = new PlanTables();
            final TableToken token = engine.verifyTableName("pt");
            final PlanTable table = planTables.acquire(token, 17, sqlExecutionContext);
            table.markReadByPlan();
            Assert.assertEquals(3, table.getColumnCount());
            Assert.assertEquals(1, table.getRowCount());
            Assert.assertEquals(0, table.getTimestampIndex());
            Assert.assertTrue(table.isReadByPlan());

            planTables.clear();
            Assert.assertEquals(0, planTables.getTableCount());
            Assert.assertEquals(0, table.getColumnCount());
            Assert.assertNull(table.getTableToken());
            Assert.assertFalse(table.isReadByPlan());
            Assert.assertEquals(0, table.getRowCount());
            Assert.assertEquals(0, table.getMetadataVersion());
            Assert.assertEquals(0, table.getPartitionedBy());
            Assert.assertEquals(0, table.getPartitionTableVersion());
            Assert.assertEquals(-1, table.getTimestampIndex());
            Assert.assertFalse(table.hasParquetPartitions());
            Assert.assertFalse(table.hasParquetConvertedColumns());
            Assert.assertNull(table.getColumnName(0));
        });
    }

    @Test
    public void testRewriteAfterRewrittenStage() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(SQL, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SortPlan sort = find(plan, SortPlan.class);
                final ScanPlan scan = find(plan, ScanPlan.class);
                assertLateRewrite(() -> sort.replaceInput(0, sort.getChild()), "UnaryPlan.replaceInput");
                assertLateRewrite(() -> scan.setLimit(null, null), "ScanPlan.setLimit");
                sort.setStage(PlanStage.REWRITTEN);
                assertLateRewrite(sort::deriveOutput, "ForwardingPlan.deriveOutput");
                sort.setStage(PlanStage.DECORRELATED);
                sort.replaceInput(0, sort.getChild());
            }
        });
    }

    @Test
    public void testUndecidedJoinStepFacts() {
        final JoinInput step = JoinInput.FACTORY.newInstance().of(new ScanPlan().of(tableToken(), 2, 0), JoinKind.INNER, "s", 0);
        assertUndecided(step::getKeyCheck, "JoinInput.keyCheck");
        assertUndecided(step::getNullKeyCheck, "JoinInput.nullKeyCheck");
        assertUndecided(step::getSlaveNullKeyCheck, "JoinInput.slaveNullKeyCheck");
        assertUndecided(step::getNullKeyGate, "JoinInput.nullKeyGate");
        assertUndecided(step::getNullKeyGateAlgorithm, "JoinInput.nullKeyGateAlgorithm");
        assertUndecided(step::getNullKeyGateStep, "JoinInput.nullKeyGateStep");
        assertUndecided(step::isNullKeyGateJitEligible, "JoinInput.isNullKeyGateJitEligible");
        assertUndecided(step::getNullKeyMatch, "JoinInput.nullKeyMatch");
        assertUndecided(step::getKeyTableStep, "JoinInput.keyTableStep");
        assertUndecided(step::getKeyTableReads, "JoinInput.keyTableReads");
        assertUndecided(step::getTimeFrameScan, "JoinInput.timeFrameScan");
        assertUndecided(step::getBuildSide, "JoinInput.buildSide");
        assertUndecided(step::getBuildSideRule, "JoinInput.buildSideRule");
        assertUndecided(step::getFilterAlgorithm, "JoinInput.filterAlgorithm");
        assertUndecided(step::getJoinedRowFilter, "JoinInput.joinedRowFilter");
        assertUndecided(step::getMatchFilter, "JoinInput.matchFilter");
        assertUndecided(step::getSlaveFilter, "JoinInput.slaveFilter");
        assertUndecided(step::getTimeFrameKey, "JoinInput.timeFrameKey");
        step.setAlgorithm(JoinInput.Algorithm.HASH);
        Assert.assertNull(step.getKeyCheck());
        Assert.assertNull(step.getJoinedRowFilter());
        Assert.assertNull(step.getMatchFilter());
        Assert.assertNull(step.getSlaveFilter());
        Assert.assertNull(step.getTimeFrameKey());
        Assert.assertNull(step.getFilterAlgorithm());
        Assert.assertNull(step.getTimeFrameScan());
        Assert.assertNull(step.getNullKeyMatch());
        Assert.assertNull(step.getKeyTableStep());
        Assert.assertEquals(0, step.getKeyTableReads());
        Assert.assertNull(step.getBuildSide());
        Assert.assertNull(step.getBuildSideRule());
        step.setAlgorithm(JoinInput.Algorithm.LIGHT_HASH);
        assertUndecided(step::getBuildSide, "JoinInput.buildSide");
        assertUndecided(step::getBuildSideRule, "JoinInput.buildSideRule");
        step.setBuildSide(BuildSide.SMALLER);
        Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
        Assert.assertNull(step.getBuildSideRule());
        final BuildSideRule rule = new BuildSideRule(new TableRowCountProbe(), Long.MAX_VALUE, true, true, null, 2, false, true);
        step.setBuildSide(BuildSide.SLAVE, rule);
        Assert.assertEquals(BuildSide.SLAVE, step.getBuildSide());
        Assert.assertSame(rule, step.getBuildSideRule());
        // a decision that pins the master side drops the rule, so execution keeps the master's order
        step.setBuildSide(BuildSide.FIXED_MASTER);
        Assert.assertNull(step.getBuildSideRule());
        step.setBuildSide(BuildSide.MASTER, rule);
        step.setAlgorithm(JoinInput.Algorithm.LIGHT_HASH);
        assertUndecided(step::getBuildSideRule, "JoinInput.buildSideRule");
        step.setBuildSide(BuildSide.SLAVE, rule);
        step.clear();
        assertUndecided(step::getBuildSide, "JoinInput.buildSide");
        assertUndecided(step::getBuildSideRule, "JoinInput.buildSideRule");
    }

    @Test
    public void testDeltaTableSuppressesCompileRowBoundsAndInvalidatesCachedRange() throws Exception {
        final ScanPlan unitScan = new ScanPlan().of(tableToken(), 1, 0);
        assertUndecided(unitScan::hasDelta, "ScanPlan.hasDelta");
        unitScan.setHasDelta(true);
        unitScan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
        Assert.assertTrue(unitScan.hasDelta());
        Assert.assertNull(PhysicalProperties.rowBoundScan(unitScan));
        Assert.assertNull(PhysicalProperties.rowFloorScan(unitScan));
        Assert.assertNull(PhysicalProperties.rowCountScan(unitScan));
        unitScan.clearAccessPath();
        assertUndecided(unitScan::hasDelta, "ScanPlan.hasDelta");

        assertMemoryLeak(() -> {
            execute("CREATE TABLE small AS (SELECT x::INT k, x::LONG v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE big AS (SELECT (x % 10 + 1)::INT k, x::LONG v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");

            final String lightJoinSql = "SELECT small.k, big.v FROM small JOIN big ON (k)";
            final String fusedGroupBySql = "SELECT small.k, count() c FROM small JOIN big ON (k)";

            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory cachedLight = compiler.compile(lightJoinSql, sqlExecutionContext).getRecordCursorFactory();
                    RecordCursorFactory cachedFused = compiler.compile(fusedGroupBySql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final JoinPlan preDeltaFusedJoin = find(compiler.getPlanForTesting(), JoinPlan.class);
                Assert.assertNotNull(preDeltaFusedJoin);

                try (TableWriter writer = getWriter("small")) {
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(writer.getPartitionTimestamp(0));
                    writer.getTxWriter().setPartitionHasDelta(0, true);
                    writer.bumpPartitionTableVersion();
                }

                // A cached fused hash-join GROUP BY whose compile-time build choice constrained small's row count
                // must reject opening once small acquires a cold Delta partition.
                Assert.assertThrows(TableReferenceOutOfDateException.class, () -> {
                    try (RecordCursor ignored = cachedFused.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected TableReferenceOutOfDateException");
                    }
                });

                // Re-compiling against the Delta-marked table treats small's row count as unknown and chooses SMALLER.
                try (RecordCursorFactory deltaLight = compiler.compile(lightJoinSql, sqlExecutionContext).getRecordCursorFactory()) {
                    final JoinPlan deltaJoin = find(compiler.getPlanForTesting(), JoinPlan.class);
                    Assert.assertNotNull(deltaJoin);
                    final JoinInput step = deltaJoin.getOrderedInputs().getQuick(1);
                    Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                    final ScanPlan smallScan = find(deltaJoin.getOrderedInputs().getQuick(0).getInput(), ScanPlan.class);
                    Assert.assertNotNull(smallScan);
                    Assert.assertTrue(smallScan.hasDelta());
                    Assert.assertNull(PhysicalProperties.rowBoundScan(smallScan));
                    Assert.assertNull(PhysicalProperties.rowFloorScan(smallScan));
                }

                // Clear Delta flag so opening cachedLight cleanly reads rows without a Delta decoder.
                try (TableWriter writer = getWriter("small")) {
                    writer.getTxWriter().setPartitionHasDelta(0, false);
                    writer.bumpPartitionTableVersion();
                }
                try (RecordCursor cursor = cachedLight.getCursor(sqlExecutionContext)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(100, count);
                }
            }
        });
    }

    @Test
    public void testScanRowCountProbe() {
        final ScanPlan scan = new ScanPlan().of(tableToken(), 2, 0);
        Assert.assertNull(scan.getRowCountProbe());
        final TableRowCountProbe probe = scan.observeRowCount();
        Assert.assertSame(probe, scan.getRowCountProbe());
        // every choice made from the table's row count reads the one probe
        Assert.assertSame(probe, scan.observeRowCount());
        Assert.assertEquals(-1, probe.getRowCount());
        scan.clear();
        Assert.assertNull(scan.getRowCountProbe());
    }

    @Test
    public void testDynamicPlanParanoiaToggle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE t (x INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (10, 1, '2024-01-01T00:00:00.000000Z'), (20, 2, '2024-01-01T00:01:00.000000Z')");

            final boolean wasParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
            try {
                ParanoiaState.PLAN_PARANOIA_MODE = false;
                final PlanNodePools pools = new PlanNodePools(configuration);
                pools.scans.next().of(tableToken(), 0, 0);
                pools.clear();
                Assert.assertEquals(0, pools.getCheckedObjectCount());

                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    try (RecordCursorFactory ignored = compiler.compile("SELECT x, ts FROM t ORDER BY ts LIMIT 1", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNull(compiler.getPlanForTesting().getStage());
                    }

                    // Enabling paranoia dynamically activates verification, copy checking, and pool checking on existing instances.
                    ParanoiaState.PLAN_PARANOIA_MODE = true;
                    pools.scans.next().of(tableToken(), 0, 0);
                    pools.clear();
                    Assert.assertTrue(pools.getCheckedObjectCount() > 0);

                    try (RecordCursorFactory ignored = compiler.compile(
                            "SELECT o.id, l.x FROM o JOIN LATERAL (SELECT x FROM t WHERE t.k = o.k LIMIT 1) l ORDER BY o.id",
                            sqlExecutionContext
                    ).getRecordCursorFactory()) {
                        Assert.assertEquals(PlanStage.PHYSICAL, compiler.getPlanForTesting().getStage());
                    }

                    // Disabling paranoia dynamically skips verification and resets pool checks.
                    ParanoiaState.PLAN_PARANOIA_MODE = false;
                    pools.scans.next().of(tableToken(), 0, 0);
                    pools.clear();
                    Assert.assertEquals(0, pools.getCheckedObjectCount());

                    try (RecordCursorFactory ignored = compiler.compile("SELECT x, ts FROM t ORDER BY ts LIMIT 1", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNull(compiler.getPlanForTesting().getStage());
                    }
                }
            } finally {
                ParanoiaState.PLAN_PARANOIA_MODE = wasParanoia;
            }
        });
    }

    @Test
    public void testUndecidedPhysicalFacts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(SQL, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SortPlan sort = find(plan, SortPlan.class);
                final SortPlan.Algorithm algorithm = sort.getAlgorithm();
                Assert.assertNotNull(algorithm);
                sort.setStage(PlanStage.REWRITTEN);
                Assert.assertEquals(algorithm, sort.getAlgorithm());
                sort.setStage(PlanStage.DECORRELATED);
                assertUndecided(sort::getAlgorithm, "SortPlan.algorithm");
                final ScanPlan scan = find(plan, ScanPlan.class);
                Assert.assertEquals(ScanPlan.IndexRead.NONE, scan.getIndexRead());
                scan.clearAccessPath();
                Assert.assertNull(scan.getAccessPath());
                assertUndecided(scan::getIndexRead, "ScanPlan.indexRead");
                assertUndecided(scan::getResidual, "ScanPlan.residual");
                assertUndecided(scan::isTimestampDropped, "ScanPlan.isTimestampDropped");
            }
        });
    }

    @Test
    public void testUndecidedWindowOrder() {
        final WindowSpec spec = WindowSpec.FACTORY.newInstance();
        assertUndecided(spec::isOrderDelivered, "WindowSpec.orderSource");
        spec.setOrderDelivered(true);
        Assert.assertTrue(spec.isOrderDelivered());
        spec.setOrderDelivered(false);
        Assert.assertFalse(spec.isOrderDelivered());
        spec.clear();
        assertUndecided(spec::isOrderDelivered, "WindowSpec.orderSource");
    }

    private static void assertLateRewrite(ThrowingRunnable rewrite, String name) {
        final AssertionError error = Assert.assertThrows(AssertionError.class, rewrite);
        TestUtils.assertContains(error.getMessage(), PlanFacts.LATE_REWRITE + ": " + name);
    }

    private static void assertUndecided(ThrowingRunnable read, String fact) {
        final AssertionError error = Assert.assertThrows(AssertionError.class, read);
        TestUtils.assertContains(error.getMessage(), PlanFacts.UNDECIDED_READ + ": " + fact);
    }

    private static <T extends LogicalPlan> T find(LogicalPlan plan, Class<T> type) {
        if (type.isInstance(plan)) {
            return type.cast(plan);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final T found = find(plan.inputAt(i), type);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static TableToken tableToken() {
        return new TableToken("trades", "trades~1", null, 1, false, false, false);
    }
}
