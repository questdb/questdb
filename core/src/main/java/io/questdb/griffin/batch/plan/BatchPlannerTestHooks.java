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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.PhysicalFanOutInput;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.UpdateOutput;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.FillSpec;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.agg.LatestOnSpec;
import io.questdb.griffin.batch.agg.PhysicalHashGroupBy;
import io.questdb.griffin.batch.expr.PhysicalFilter;
import io.questdb.griffin.batch.expr.PhysicalProjection;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.PhysicalScan;
import io.questdb.griffin.batch.sort.PhysicalSort;
import io.questdb.griffin.batch.sort.PhysicalSortedInput;
import io.questdb.griffin.batch.window.NativeWindowSpec;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Package-private white-box verification helpers for Slice S3 planner, lowering, and explain fixes.
 */
@TestOnly
public final class BatchPlannerTestHooks {
    private static volatile boolean isHorizonAggFusionDisabled;

    private BatchPlannerTestHooks() {
    }

    /**
     * Disables or re-enables fused HORIZON JOIN + GROUP BY planning for oracle parity tests.
     */
    @TestOnly
    public static void setHorizonAggFusionDisabled(boolean disabled) {
        isHorizonAggFusionDisabled = disabled;
    }

    /**
     * The names of the columns that the projections of {@code factory}'s plan compute and may hand on as compact 64-bit
     * decimals, in the order of the operators, separated by commas.
     */
    @TestOnly
    public static String compactColumns(RecordCursorFactory factory) {
        RecordCursorFactory current = factory;
        while (current != null && !(current instanceof BatchRecordCursorFactory)) {
            current = current.getBaseFactory();
        }
        if (!(current instanceof BatchRecordCursorFactory batch) || batch.getPlan() == null) {
            throw new AssertionError("expected BatchRecordCursorFactory with PhysicalPlan");
        }
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        collectOperators(batch.getPlan().getPipeline(), operators);
        final StringSink names = new StringSink();
        for (int i = 0, n = operators.size(); i < n; i++) {
            if (operators.getQuick(i) instanceof PhysicalProjection projection) {
                final RecordMetadata metadata = projection.getMetadata();
                for (int column = 0, m = metadata.getColumnCount(); column < m; column++) {
                    if (projection.isCompact(column)) {
                        names.put(names.length() > 0 ? "," : "").put(metadata.getColumnName(column));
                    }
                }
            }
        }
        return names.toString();
    }

    @TestOnly
    static boolean isHorizonAggFusionDisabled() {
        return isHorizonAggFusionDisabled;
    }

    /**
     * Verifies every compiled {@link PhysicalProjection} and {@link PhysicalFilter} inside {@code factory}
     * whose native Rust program reports {@link BatchTraits.Evaluation#FROM_TAIL} (runtime fallible) is also classified
     * as fallible by {@link BatchFallibility#canFail}.
     */
    @TestOnly
    public static void verifyBatchFallibilityParity(RecordCursorFactory factory, boolean expectFallible) {
        RecordCursorFactory current = factory;
        while (current != null && !(current instanceof BatchRecordCursorFactory)) {
            current = current.getBaseFactory();
        }
        if (!(current instanceof BatchRecordCursorFactory batch) || batch.getPlan() == null) {
            throw new AssertionError("expected BatchRecordCursorFactory with PhysicalPlan");
        }
        final PhysicalPipeline pipeline = batch.getPlan().getPipeline();
        int inspected = 0;
        int fallibleCount = 0;
        final ObjList<PhysicalOperator<?>> allOps = new ObjList<>();
        collectOperators(pipeline, allOps);
        for (int i = 0, n = allOps.size(); i < n; i++) {
            final PhysicalOperator<?> op = allOps.getQuick(i);
            if (op instanceof PhysicalProjection proj && proj.getComputed().size() > 0) {
                inspected++;
                final ScanPlan inputScan = scanOfSchema(proj.getInput());
                boolean javaCanFail = false;
                final ObjList<BoundExpression> computed = proj.getComputed();
                for (int j = 0, m = computed.size(); j < m; j++) {
                    javaCanFail |= BatchFallibility.canFail(inputScan, computed.getQuick(j));
                }
                final boolean rustCanFail = proj.traits().evaluation() == BatchTraits.Evaluation.FROM_TAIL;
                if (rustCanFail && !javaCanFail) {
                    throw new AssertionError("BatchFallibility.canFail() returned false while Rust reported FROM_TAIL for projection");
                }
                if (javaCanFail) {
                    fallibleCount++;
                }
            } else if (op instanceof PhysicalFilter filter) {
                inspected++;
                final ScanPlan inputScan = scanOfSchema(filter.getInput());
                final boolean javaCanFail = BatchFallibility.canFail(inputScan, filter.getPredicate());
                final boolean rustCanFail = filter.traits().evaluation() == BatchTraits.Evaluation.FROM_TAIL;
                if (rustCanFail && !javaCanFail) {
                    throw new AssertionError("BatchFallibility.canFail() returned false while Rust reported FROM_TAIL for filter");
                }
                if (javaCanFail) {
                    fallibleCount++;
                }
            }
        }
        if (inspected == 0) {
            throw new AssertionError("expected at least one PhysicalProjection or PhysicalFilter in PhysicalPlan");
        }
        if (expectFallible && fallibleCount == 0) {
            throw new AssertionError("expected BatchFallibility.canFail() to report true for fallible query");
        }
    }

    /**
     * Verifies {@link PhysicalProjection#addStages} lowers multi-stage alias chains directly ({@code a + 1 AS x,
     * x AS y, y + 2 AS z} and {@code a AS x, x + 1 AS y}) without losing skipped alias column IDs.
     */
    @TestOnly
    public static void verifyMultiStageAliasProjection(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final CairoConfiguration configuration = engine.getConfiguration();
        final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
        final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);

        final ObjList<Function> probes = new ObjList<>(2);
        probes.add(FunctionResolver.createColumn(0, 0, ColumnType.LONG, false));
        probes.add(FunctionInstantiator.constantFunction(new ConstantExpression().ofLong(1L, 0)));
        final IntList positions = new IntList(2);
        positions.add(0);
        positions.add(0);
        final FunctionFactoryDescriptor addLong = resolver.selectOverload("+", 0, probes, positions, context);

        final TableToken token = new TableToken("alias_proj_t", "alias_proj_t", null, 1, false, false, false);
        final ScanPlan scan = new ScanPlan().of(token, 0, 0);
        scan.getOutput().add(0, "a", ColumnType.LONG, true);
        scan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
        scan.getSourceColumnIndexes().add(0);

        final GenericRecordMetadata base = new GenericRecordMetadata();
        base.add(new TableColumnMetadata("a", ColumnType.LONG));

        // Case 1: SELECT a + 1 AS x (id=1), x AS y (id=2), y + 2 AS z (id=3)
        final ProjectPlan chainProject = new ProjectPlan().of(scan, 0);
        final ObjList<BoundExpression> aPlus1Args = new ObjList<>(2);
        aPlus1Args.add(new ColumnExpression().of(0, ColumnType.LONG, 0));
        aPlus1Args.add(new ConstantExpression().ofLong(1L, 0));
        final FunctionExpression aPlus1 = new FunctionExpression().of(addLong, aPlus1Args, positions, ColumnType.LONG, 0, 0);
        final ObjList<BoundExpression> yPlus2Args = new ObjList<>(2);
        yPlus2Args.add(new ColumnExpression().of(2, ColumnType.LONG, 0));
        yPlus2Args.add(new ConstantExpression().ofLong(2L, 0));
        final FunctionExpression yPlus2 = new FunctionExpression().of(addLong, yPlus2Args, positions, ColumnType.LONG, 0, 0);
        chainProject.getExpressions().add(aPlus1);
        chainProject.getExpressions().add(new ColumnExpression().of(1, ColumnType.LONG, 0));
        chainProject.getExpressions().add(yPlus2);
        chainProject.getOutput().add(1, "x", ColumnType.LONG, true);
        chainProject.getOutput().add(2, "y", ColumnType.LONG, true);
        chainProject.getOutput().add(3, "z", ColumnType.LONG, true);

        // Case 2: SELECT a AS x (id=1), x + 1 AS y (id=2)
        final ProjectPlan inputAliasProject = new ProjectPlan().of(scan, 0);
        final ObjList<BoundExpression> xPlus1Args = new ObjList<>(2);
        xPlus1Args.add(new ColumnExpression().of(1, ColumnType.LONG, 0));
        xPlus1Args.add(new ConstantExpression().ofLong(1L, 0));
        final FunctionExpression xPlus1 = new FunctionExpression().of(addLong, xPlus1Args, positions, ColumnType.LONG, 0, 0);
        inputAliasProject.getExpressions().add(new ColumnExpression().of(0, ColumnType.LONG, 0));
        inputAliasProject.getExpressions().add(xPlus1);
        inputAliasProject.getOutput().add(1, "x", ColumnType.LONG, true);
        inputAliasProject.getOutput().add(2, "y", ColumnType.LONG, true);

        // Case 3: SELECT a::LONG AS x (id=1, isCast=true), x + 1 AS y (id=2)
        final ProjectPlan inputIdentityCastProject = new ProjectPlan().of(scan, 0);
        final ObjList<BoundExpression> castXPlus1Args = new ObjList<>(2);
        castXPlus1Args.add(new ColumnExpression().of(1, ColumnType.LONG, 0));
        castXPlus1Args.add(new ConstantExpression().ofLong(1L, 0));
        final FunctionExpression castXPlus1 = new FunctionExpression().of(addLong, castXPlus1Args, positions, ColumnType.LONG, 0, 0);
        inputIdentityCastProject.getExpressions().add(new ColumnExpression().of(0, ColumnType.LONG, 0, true, true));
        inputIdentityCastProject.getExpressions().add(castXPlus1);
        inputIdentityCastProject.getOutput().add(1, "x", ColumnType.LONG, true);
        inputIdentityCastProject.getOutput().add(2, "y", ColumnType.LONG, true);

        // Case 4: SELECT a + 1 AS x (id=1), x::LONG AS y (id=2, isCast=true), y + 2 AS z (id=3)
        final ProjectPlan chainIdentityCastProject = new ProjectPlan().of(scan, 0);
        final ObjList<BoundExpression> aPlus1CastArgs = new ObjList<>(2);
        aPlus1CastArgs.add(new ColumnExpression().of(0, ColumnType.LONG, 0));
        aPlus1CastArgs.add(new ConstantExpression().ofLong(1L, 0));
        final FunctionExpression aPlus1Cast = new FunctionExpression().of(addLong, aPlus1CastArgs, positions, ColumnType.LONG, 0, 0);
        final ObjList<BoundExpression> yCastPlus2Args = new ObjList<>(2);
        yCastPlus2Args.add(new ColumnExpression().of(2, ColumnType.LONG, 0));
        yCastPlus2Args.add(new ConstantExpression().ofLong(2L, 0));
        final FunctionExpression yCastPlus2 = new FunctionExpression().of(addLong, yCastPlus2Args, positions, ColumnType.LONG, 0, 0);
        chainIdentityCastProject.getExpressions().add(aPlus1Cast);
        chainIdentityCastProject.getExpressions().add(new ColumnExpression().of(1, ColumnType.LONG, 0, true, true));
        chainIdentityCastProject.getExpressions().add(yCastPlus2);
        chainIdentityCastProject.getOutput().add(1, "x", ColumnType.LONG, true);
        chainIdentityCastProject.getOutput().add(2, "y", ColumnType.LONG, true);
        chainIdentityCastProject.getOutput().add(3, "z", ColumnType.LONG, true);

        final ObjList<ProjectPlan> plans = new ObjList<>(4);
        plans.add(chainProject);
        plans.add(inputAliasProject);
        plans.add(inputIdentityCastProject);
        plans.add(chainIdentityCastProject);

        for (int p = 0, np = plans.size(); p < np; p++) {
            final ProjectPlan project = plans.getQuick(p);
            final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
            final ObjList<BatchOperator> built = new ObjList<>();
            final ExecutionScope scope = new ExecutionScope(1, new BytecodeAssembler(), instantiator, null, context, new ObjList<>(), new ObjList<>());
            try {
                final RecordMetadata out = PhysicalProjection.addStages(project, base, false, scope, operators);
                if (out.getColumnCount() != project.getExpressions().size()) {
                    throw new AssertionError("unexpected output column count: " + out.getColumnCount());
                }
                // Build twice to confirm cached physical node expressions remain intact across executions
                for (int run = 0; run < 2; run++) {
                    for (int i = 0, n = operators.size(); i < n; i++) {
                        built.add(operators.getQuick(i).newInstance(scope, 0));
                    }
                    Misc.freeObjListAndClear(built);
                }
            } finally {
                Misc.freeObjList(built);
                Misc.freeObjList(operators);
            }
        }
    }

    /**
     * Verifies {@link BatchExplain#render} clears {@code lastFlags} after a failed {@code collect} so subsequent
     * renders match a fresh {@link BatchExplain} instance byte-for-byte.
     */
    @TestOnly
    public static void verifyBatchExplainResetsLastFlagsAfterFailure() {
        final ExplainNode valid = new ExplainNode("Root")
                .child(new ExplainNode("Left")
                        .child(new ExplainNode("LeafA"))
                        .child(new ExplainNode("LeafB")))
                .child(new ExplainNode("Right")
                        .child(new ExplainNode("LeafC")));
        final ExplainNode broken = new ExplainNode("Root")
                .child(new ExplainNode("Left")
                        .child(null));
        final ObjList<String> emptyNotes = new ObjList<>();

        final BatchExplain expected = new BatchExplain(BatchExplain.LEVEL_ALL);
        expected.render(valid, emptyNotes);
        final String expectedText = dumpExplain(expected);

        final BatchExplain reused = new BatchExplain(BatchExplain.LEVEL_ALL);
        boolean threw = false;
        try {
            reused.render(broken, emptyNotes);
        } catch (NullPointerException ignored) {
            threw = true;
        }
        if (!threw) {
            throw new AssertionError("expected broken ExplainNode tree to fail during collect");
        }
        reused.render(valid, emptyNotes);
        final String actualText = dumpExplain(reused);
        if (!expectedText.equals(actualText)) {
            throw new AssertionError("stale lastFlags corrupted render after failure:\nexpected:\n" + expectedText + "\nactual:\n" + actualText);
        }
    }

    /**
     * Verifies {@link GroupSpec#ofSampleBy} records {@code costlyColumns} at {@code metadata.getColumnCount()}
     * (after the hidden timestamp bucket column) rather than {@code keyCount + i}.
     */
    @TestOnly
    public static void verifyGroupSpecCostlyColumnIndexWithHiddenSampleByBucket(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final TableToken token = new TableToken("sample_costly", "sample_costly", null, 1, false, false, false);
        final ScanPlan scan = new ScanPlan().of(token, 0, 0);
        scan.getOutput().add(0, "k", ColumnType.INT, true);
        scan.getOutput().add(1, "s", ColumnType.STRING, true);
        scan.getOutput().add(2, "ts", ColumnType.TIMESTAMP_MICRO, true);
        scan.getOutput().setTimestampIndex(2);

        final GenericRecordMetadata base = new GenericRecordMetadata();
        base.add(new TableColumnMetadata("k", ColumnType.INT));
        base.add(new TableColumnMetadata("s", ColumnType.STRING));
        base.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP_MICRO));
        base.setTimestampIndex(2);

        final FunctionResolver resolver = new FunctionResolver(engine.getConfiguration(), engine.getFunctionFactoryCache());
        final ObjList<Function> probes = new ObjList<>(2);
        probes.add(FunctionResolver.createColumn(0, 1, ColumnType.STRING, false));
        probes.add(FunctionInstantiator.constantFunction(new ConstantExpression().ofString(",", 0)));
        final IntList positions = new IntList(2);
        positions.add(0);
        positions.add(0);
        final FunctionFactoryDescriptor overload = resolver.selectOverload("string_agg", 0, probes, positions, context);
        final ObjList<BoundExpression> args = new ObjList<>(2);
        args.add(new ColumnExpression().of(1, ColumnType.STRING, 0));
        args.add(new ConstantExpression().ofString(",", 0));
        final FunctionExpression stringAgg = new FunctionExpression().of(overload, args, positions, ColumnType.STRING, 0, 0);
        if (!BatchAggregateCompiler.readsAllValues(stringAgg)) {
            throw new AssertionError("expected string_agg to be classified as readsAllValues");
        }

        final SampleByPlan sample = new SampleByPlan().of(scan, 0);
        sample.setTimestampRequired(false);
        sample.getFillModes().add(FillMode.PREV);
        sample.getGroupingExpressions().add(new ColumnExpression().of(0, ColumnType.INT, 0));
        sample.getAggregates().add(stringAgg);
        sample.getOutput().add(10, "k", ColumnType.INT, true);
        sample.getOutput().add(11, "agg", ColumnType.STRING, true);

        final GroupSpec groupSpec = GroupSpec.ofSampleBy(sample, base, 2, 2);
        // Output metadata layout: [0: k, 1: hidden bucket ts, 2: agg (string_agg)]
        if (groupSpec.getMetadata().getColumnCount() != 3) {
            throw new AssertionError("expected 3 metadata columns (key, hidden bucket, string_agg), got " + groupSpec.getMetadata().getColumnCount());
        }
        if (groupSpec.isCostly(1)) {
            throw new AssertionError("hidden bucket timestamp column at index 1 must not be marked costly");
        }
        if (!groupSpec.isCostly(2)) {
            throw new AssertionError("string_agg output column at index 2 must be marked costly");
        }
    }

    /**
     * Verifies {@link JoinStepRules#canReportRows} excludes {@link JoinKind#SPLICE}, post-join filters,
     * {@link HorizonJoinPlan}, filtered {@link WindowJoinPlan} masters, {@link SetOperationPlan} branches that
     * cannot report rows, and indexed {@link ScanPlan}s for {@code isBound = false}.
     */
    @TestOnly
    public static void verifyJoinStepRulesCanReportRows() {
        final TableToken tokenA = new TableToken("a", "a", null, 1, false, false, false);
        final TableToken tokenB = new TableToken("b", "b", null, 2, false, false, false);

        final ScanPlan plainA = new ScanPlan().of(tokenA, 0, 0);
        plainA.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
        final ScanPlan plainB = new ScanPlan().of(tokenB, 0, 0);
        plainB.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
        final ScanPlan filteredB = new ScanPlan().of(tokenB, 0, 0);
        filteredB.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, new ConstantExpression().ofBoolean(true, 0));
        final ScanPlan indexedA = new ScanPlan().of(tokenA, 0, 0);
        indexedA.setAccessPath(ScanPlan.AccessPath.SYMBOL_INDEX, null);
        final ScanPlan postingDistinct = new ScanPlan().of(tokenA, 0, 0);
        postingDistinct.setAccessPath(ScanPlan.AccessPath.POSTING_DISTINCT, null);

        assertBool("plain scan unbound", true, JoinStepRules.canReportRows(plainA, false));
        assertBool("plain scan bound", true, JoinStepRules.canReportRows(plainA, true));
        assertBool("filtered scan unbound", false, JoinStepRules.canReportRows(filteredB, false));
        assertBool("filtered scan bound", true, JoinStepRules.canReportRows(filteredB, true));
        assertBool("indexed scan unbound", false, JoinStepRules.canReportRows(indexedA, false));
        assertBool("indexed scan bound", true, JoinStepRules.canReportRows(indexedA, true));
        assertBool("posting distinct unbound", false, JoinStepRules.canReportRows(postingDistinct, false));
        assertBool("posting distinct bound", true, JoinStepRules.canReportRows(postingDistinct, true));

        // SPLICE JOIN never reports exact size; reports bound when both sides report bound
        final JoinPlan splice = new JoinPlan().of(0);
        final JoinInput spliceMaster = new JoinInput().of(plainA, JoinKind.INNER, "a", 0);
        spliceMaster.setAlgorithm(JoinInput.Algorithm.HASH);
        spliceMaster.setJoinedRowFilter(null);
        splice.addInput(spliceMaster);
        final JoinInput spliceStep = new JoinInput().of(plainB, JoinKind.SPLICE, "b", 0);
        spliceStep.setAlgorithm(JoinInput.Algorithm.HASH);
        spliceStep.setJoinedRowFilter(null);
        splice.addInput(spliceStep);
        assertBool("splice unbound", false, JoinStepRules.canReportRows(splice, false));
        assertBool("splice bound", true, JoinStepRules.canReportRows(splice, true));

        // ASOF JOIN with joinedRowFilter cannot report exact size
        final JoinPlan asofFiltered = new JoinPlan().of(0);
        final JoinInput asofFilteredMaster = new JoinInput().of(plainA, JoinKind.INNER, "a", 0);
        asofFilteredMaster.setAlgorithm(JoinInput.Algorithm.HASH);
        asofFilteredMaster.setJoinedRowFilter(null);
        asofFiltered.addInput(asofFilteredMaster);
        final JoinInput asofStep = new JoinInput().of(plainB, JoinKind.ASOF, "b", 0);
        asofStep.setAlgorithm(JoinInput.Algorithm.HASH);
        asofStep.setJoinedRowFilter(new ConstantExpression().ofBoolean(true, 0));
        asofFiltered.addInput(asofStep);
        assertBool("asof with joinedRowFilter unbound", false, JoinStepRules.canReportRows(asofFiltered, false));
        assertBool("asof with joinedRowFilter bound", true, JoinStepRules.canReportRows(asofFiltered, true));

        // Plain ASOF JOIN reports size from master
        final JoinPlan asofPlain = new JoinPlan().of(0);
        final JoinInput asofPlainMaster = new JoinInput().of(plainA, JoinKind.INNER, "a", 0);
        asofPlainMaster.setAlgorithm(JoinInput.Algorithm.HASH);
        asofPlainMaster.setJoinedRowFilter(null);
        asofPlain.addInput(asofPlainMaster);
        final JoinInput asofPlainStep = new JoinInput().of(plainB, JoinKind.ASOF, "b", 0);
        asofPlainStep.setAlgorithm(JoinInput.Algorithm.HASH);
        asofPlainStep.setJoinedRowFilter(null);
        asofPlain.addInput(asofPlainStep);
        assertBool("asof plain unbound", true, JoinStepRules.canReportRows(asofPlain, false));
        assertBool("asof plain bound", true, JoinStepRules.canReportRows(asofPlain, true));

        // HORIZON JOIN is expanding in DriverSegment: reports neither exact size nor bound
        final HorizonJoinPlan horizon = new HorizonJoinPlan().of(plainA, "a", "h", 0);
        assertBool("horizon unbound", false, JoinStepRules.canReportRows(horizon, false));
        assertBool("horizon bound", false, JoinStepRules.canReportRows(horizon, true));

        // WINDOW JOIN delegates to master
        final WindowJoinPlan windowPlain = new WindowJoinPlan().of(plainA, 0);
        final WindowJoinPlan windowFiltered = new WindowJoinPlan().of(filteredB, 0);
        assertBool("window join plain master unbound", true, JoinStepRules.canReportRows(windowPlain, false));
        assertBool("window join filtered master unbound", false, JoinStepRules.canReportRows(windowFiltered, false));
        assertBool("window join filtered master bound", true, JoinStepRules.canReportRows(windowFiltered, true));

        // SetOperationPlan requires both branches to report rows
        final SetOperationPlan unionBothPlain = new SetOperationPlan().of(plainA, plainB, SetOperationKind.UNION_ALL, 0, 0, false);
        final SetOperationPlan unionOneFiltered = new SetOperationPlan().of(plainA, filteredB, SetOperationKind.UNION_ALL, 0, 0, false);
        assertBool("union plain+plain unbound", true, JoinStepRules.canReportRows(unionBothPlain, false));
        assertBool("union plain+filtered unbound", false, JoinStepRules.canReportRows(unionOneFiltered, false));
        assertBool("union plain+filtered bound", true, JoinStepRules.canReportRows(unionOneFiltered, true));

        // GuardedReadPlan reports rows iff at least one branch reports rows
        final GuardedReadPlan guardedWithPlain = new GuardedReadPlan().of(filteredB, plainA, new ConstantExpression().ofBoolean(true, 0), 0);
        final GuardedReadPlan guardedBothFiltered = new GuardedReadPlan().of(filteredB, filteredB, new ConstantExpression().ofBoolean(true, 0), 0);
        assertBool("guarded filtered+plain unbound", true, JoinStepRules.canReportRows(guardedWithPlain, false));
        assertBool("guarded filtered+filtered unbound", false, JoinStepRules.canReportRows(guardedBothFiltered, false));
    }

    /**
     * Verifies {@link LatestOnSpec} does not retain a strong reference to {@link BatchPlanGenerator} while still
     * constructing its optional {@code WITHIN} {@link PhysicalFilter} in {@link LatestOnSpec#addOutput}.
     */
    @TestOnly
    public static void verifyLatestOnSpecDoesNotRetainGenerator(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final CairoConfiguration configuration = engine.getConfiguration();
        final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
        final ObjList<Function> probes = new ObjList<>(2);
        probes.add(FunctionResolver.createColumn(0, 1, ColumnType.TIMESTAMP_MICRO, false));
        probes.add(FunctionInstantiator.constantFunction(new ConstantExpression().ofTimestamp(0L, ColumnType.TIMESTAMP_MICRO, 0)));
        final IntList positions = new IntList(2);
        positions.add(0);
        positions.add(0);
        final FunctionFactoryDescriptor geOverload = resolver.selectOverload(">=", 0, probes, positions, context);
        final ObjList<BoundExpression> withinArgs = new ObjList<>(2);
        withinArgs.add(new ColumnExpression().of(1, ColumnType.TIMESTAMP_MICRO, 0));
        withinArgs.add(new ConstantExpression().ofTimestamp(0L, ColumnType.TIMESTAMP_MICRO, 0));
        final FunctionExpression withinExpr = new FunctionExpression().of(geOverload, withinArgs, positions, ColumnType.BOOLEAN, 0, 0);

        final TableToken token = new TableToken("latest_spec_gc", "latest_spec_gc", null, 1, false, false, false);
        final ScanPlan scan = new ScanPlan().of(token, 0, 0);
        scan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
        scan.getOutput().add(0, "sym", ColumnType.SYMBOL, true);
        scan.getOutput().add(1, "ts", ColumnType.TIMESTAMP_MICRO, true);
        scan.getOutput().setTimestampIndex(1);
        scan.setNativeTimestamp(1, ColumnType.TIMESTAMP_MICRO, 1);
        scan.setWithin(withinExpr);

        final LatestByPlan latest = new LatestByPlan().of(scan, 1, 0);
        latest.getKeyColumnIds().add(0);
        latest.getOutput().copyFrom(scan.getOutput());

        final GenericRecordMetadata inputMeta = new GenericRecordMetadata();
        inputMeta.add(new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
        inputMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP_MICRO));
        inputMeta.setTimestampIndex(1);

        final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
        final ObjList<LatestOnSpec> holder = new ObjList<>(1);
        final WeakReference<BatchPlanGenerator> weakGen = createLatestOnSpecWithWeakGenerator(
                engine, resolver, instantiator, latest, inputMeta, holder);
        final LatestOnSpec spec = holder.getQuick(0);
        holder.clear();

        for (int i = 0; i < 10 && weakGen.get() != null; i++) {
            System.gc();
        }
        if (weakGen.get() != null) {
            throw new AssertionError("LatestOnSpec retained strong reference to BatchPlanGenerator");
        }

        // Verify addOutput still builds the WITHIN PhysicalFilter cleanly without retaining BatchPlanGenerator
        final ObjList<PhysicalOperator<?>> stages = new ObjList<>();
        final ExecutionScope scope = new ExecutionScope(1, new BytecodeAssembler(), instantiator, null, context, new ObjList<>(), new ObjList<>());
        try {
            final RecordMetadata out = spec.addOutput(stages, scope);
            if (stages.size() != 1 || !(stages.getQuick(0) instanceof PhysicalFilter)) {
                throw new AssertionError("expected WITHIN PhysicalFilter from LatestOnSpec.addOutput, got " + stages.size());
            }
            if (out.getColumnCount() != 2) {
                throw new AssertionError("unexpected output column count: " + out.getColumnCount());
            }
        } finally {
            Misc.freeObjList(stages);
            Reference.reachabilityFence(spec);
        }
    }

    /**
     * Verifies {@link NativeWindowSpec#codeOf} matches direct {@link NativeWindow#familyOf} for every
     * {@link WindowLowering.Family} plus {@code GROUP} and {@code TEXT_LIMIT}, and allocates zero native bytes on
     * subsequent lookups.
     */
    @TestOnly
    public static void verifyNativeWindowFamilyCodes() {
        // Warm up the cached holder once before measuring zero-allocation steady state.
        if (NativeWindowSpec.codeOfGroup() < 0 || NativeWindowSpec.codeOfTextLimit() < 0) {
            throw new AssertionError("expected non-negative cached codes for GROUP and TEXT_LIMIT");
        }
        final WindowLowering.Family[] families = WindowLowering.Family.values();
        try (DirectUtf8Sink sink = new DirectUtf8Sink(32)) {
            for (WindowLowering.Family family : families) {
                sink.clear();
                sink.putAscii(family.name());
                final int expected = NativeWindow.familyOf(sink.ptr(), sink.size());
                final int cached = NativeWindowSpec.codeOf(family);
                if (expected < 0 || cached != expected) {
                    throw new AssertionError("family code mismatch for " + family + ": expected=" + expected + ", cached=" + cached);
                }
            }
            sink.clear();
            sink.putAscii("GROUP");
            if (NativeWindowSpec.codeOfGroup() != NativeWindow.familyOf(sink.ptr(), sink.size())) {
                throw new AssertionError("GROUP family code mismatch");
            }
            sink.clear();
            sink.putAscii("TEXT_LIMIT");
            if (NativeWindowSpec.codeOfTextLimit() != NativeWindow.familyOf(sink.ptr(), sink.size())) {
                throw new AssertionError("TEXT_LIMIT family code mismatch");
            }
        }

        final long memBefore = Unsafe.getMemUsed();
        int checksum = 0;
        for (int iter = 0; iter < 1_000; iter++) {
            for (WindowLowering.Family family : families) {
                checksum ^= NativeWindowSpec.codeOf(family);
            }
            checksum ^= NativeWindowSpec.codeOfGroup() ^ NativeWindowSpec.codeOfTextLimit();
        }
        final long memAfter = Unsafe.getMemUsed();
        if (memAfter != memBefore) {
            throw new AssertionError("cached codeOf allocated native memory: delta=" + (memAfter - memBefore) + ", checksum=" + checksum);
        }
    }

    /**
     * Verifies serial {@link BatchAggregatePlanner#aggregate} restores stream order via {@link PhysicalSort} when
     * {@code streamKeyIndex >= 0 && !canStream(plan)} on the hash fallback path (both ascending and descending).
     */
    @TestOnly
    public static void verifySerialHashGroupByStreamSortFallback(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final CairoConfiguration configuration = engine.getConfiguration();
        final PlanNodePools pools = new PlanNodePools(configuration);
        final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
        final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
        final TableFunctionSources sources = new TableFunctionSources(resolver, instantiator, pools);
        final BoundExpressionRewriter rewriter = new BoundExpressionRewriter(
                configuration, engine.getFunctionFactoryCache(), pools, new ObjList<>(), new IntList());
        final BatchPlanGenerator generator = new BatchPlanGenerator(configuration, instantiator, sources, rewriter, new PlanTables());

        final TableToken token = new TableToken("unordered_src", "unordered_src", null, 1, false, false, false);
        final ScanPlan unorderedScan = new ScanPlan().of(token, 0, 0);
        unorderedScan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
        unorderedScan.getOutput().add(0, "k", ColumnType.INT, true);
        unorderedScan.getOutput().add(1, "v", ColumnType.LONG, true);
        unorderedScan.getSourceColumnIndexes().add(0);
        unorderedScan.getSourceColumnIndexes().add(1);

        final GenericRecordMetadata base = new GenericRecordMetadata();
        base.add(new TableColumnMetadata("k", ColumnType.INT));
        base.add(new TableColumnMetadata("v", ColumnType.LONG));

        for (boolean isBackward : new boolean[]{false, true}) {
            final AggregatePlan plan = new AggregatePlan().of(unorderedScan, 0);
            plan.getGroupingExpressions().add(new ColumnExpression().of(0, ColumnType.INT, 0));
            plan.getOutput().add(10, "k", ColumnType.INT, true);
            plan.setAlgorithm(AggregatePlan.Algorithm.SERIAL);
            // streamKeyIndex >= 0 while child has no order on k -> !canStream(plan) -> hash fallback
            plan.setStreaming(0, isBackward);
            if (BatchAggregatePlanner.canStream(plan)) {
                throw new AssertionError("expected !canStream(plan) for unordered key");
            }

            final ExecutionScope scope = new ExecutionScope(1, new BytecodeAssembler(), instantiator, null, context, new ObjList<>(), new ObjList<>());
            final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
            generator.state.begin(scope);
            try {
                generator.deliveries.plan(plan, new ObjIntHashMap<>());
                if (!generator.aggregates.needsSort(plan, false)) {
                    throw new AssertionError("expected needsSort(plan, false) to be true");
                }
                generator.aggregates.aggregate(plan, base, operators);
                if (operators.size() < 2
                        || !(operators.getQuick(operators.size() - 2) instanceof PhysicalHashGroupBy)
                        || !(operators.getQuick(operators.size() - 1) instanceof PhysicalSort)) {
                    throw new AssertionError("expected PhysicalHashGroupBy followed by streamSort PhysicalSort on hash fallback (backward="
                            + isBackward + "), got " + operators.size() + " operators");
                }
            } finally {
                Misc.freeObjList(operators);
                generator.state.end();
            }
        }
    }

    @TestOnly
    public static long countPrunedPartitions(TableReader reader, @Nullable LongList intervals) {
        return MorselScan.countPrunedPartitions(reader, intervals);
    }

    /**
     * Verifies that {@link DriverRows#takeRows()} detaches ownership of {@code stages} so closing both
     * {@link DriverRows} and {@link PhysicalSegmentRows} closes each stage exactly once, and {@link DriverRows#gather()}
     * detaches and frees {@link PhysicalFanOutInput} cleanly without leaking or double-freeing on failure.
     */
    @TestOnly
    public static void verifyDriverRowsTakeRowsAndGatherExceptionSafety(CairoEngine engine, SqlExecutionContext context) {
        final CairoConfiguration configuration = engine.getConfiguration();
        final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
        final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
        final PlanNodePools pools = new PlanNodePools(configuration);
        final TableFunctionSources sources = new TableFunctionSources(resolver, instantiator, pools);
        final BoundExpressionRewriter rewriter = new BoundExpressionRewriter(
                configuration, engine.getFunctionFactoryCache(), pools, new ObjList<>(), new IntList());
        final BatchPlanGenerator generator = new BatchPlanGenerator(configuration, instantiator, sources, rewriter, new PlanTables());

        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("x", ColumnType.LONG));
        final ScanPlan scan = new ScanPlan().of(new TableToken("m2_c1", "m2_c1", null, 1, false, false, false), 0, 0);
        scan.getOutput().add(0, "x", ColumnType.LONG, true);

        // 1. takeRows() transfers ownership of stages and input so subsequent DriverRows.close() never double-frees.
        final AtomicInteger stageCloseCount = new AtomicInteger();
        final AtomicInteger inputCloseCount = new AtomicInteger();
        final PhysicalSegmentInput stubInput = new PhysicalSegmentInput() {
            @Override
            protected SegmentInput build(ExecutionScope scope, int driver) {
                throw new UnsupportedOperationException();
            }

            @Override
            public ExplainNode explain() {
                return explainOver(null, null);
            }

            @Override
            protected void freeOwned() {
                inputCloseCount.incrementAndGet();
            }
        };
        final PhysicalOperator<BatchOperator> stubStage = new PhysicalOperator<>(BatchTraits.BLOCKING) {
            @Override
            protected BatchOperator build(ExecutionScope scope, int driver) {
                throw new UnsupportedOperationException();
            }

            @Override
            protected void freeOwned() {
                stageCloseCount.incrementAndGet();
            }
        };
        final DriverRows rows = new DriverRows(generator, stubInput, scan, meta, 1, null);
        rows.getStages().add(stubStage);
        final PhysicalSegmentRows taken = rows.takeRows();
        rows.close();
        if (stageCloseCount.get() != 0 || inputCloseCount.get() != 0) {
            throw new AssertionError("DriverRows.close() after takeRows() prematurely closed transferred nodes: stages="
                    + stageCloseCount.get() + ", input=" + inputCloseCount.get());
        }
        taken.close();
        rows.close();
        if (stageCloseCount.get() != 1 || inputCloseCount.get() != 1) {
            throw new AssertionError("expected exact single close after taken.close() + rows.close(): stages="
                    + stageCloseCount.get() + ", input=" + inputCloseCount.get());
        }

        // 2. gather() over a 1-driver PhysicalFanOutInput detaches source, frees fanOut, and never double-frees on close.
        final AtomicInteger sourceCloseCount = new AtomicInteger();
        final AtomicInteger fanStageCloseCount = new AtomicInteger();
        final PhysicalSource<BatchSource> leafSource = new PhysicalSource<>() {
            @Override
            protected BatchSource build(ExecutionScope scope, int driver) {
                throw new UnsupportedOperationException();
            }

            @Override
            protected void freeOwned() {
                sourceCloseCount.incrementAndGet();
            }
        };
        leafSource.show(new ExplainNode("Leaf"));
        final PhysicalPipeline basePipeline = PhysicalPipeline.of(leafSource, new ObjList<>());
        final PhysicalFanOutInput fanOut = new PhysicalFanOutInput(basePipeline, meta, null);
        final DriverRows fanRows = new DriverRows(generator, fanOut, scan, meta, 1, null);
        fanRows.getStages().add(new PhysicalOperator<>(BatchTraits.BLOCKING) {
            @Override
            protected BatchOperator build(ExecutionScope scope, int driver) {
                throw new UnsupportedOperationException();
            }

            @Override
            protected void freeOwned() {
                fanStageCloseCount.incrementAndGet();
            }
        });
        final PhysicalSource<?> gathered = fanRows.gather();
        fanRows.close();
        if (sourceCloseCount.get() != 0 || fanStageCloseCount.get() != 0) {
            throw new AssertionError("gather() + fanRows.close() prematurely freed source or stages");
        }
        gathered.close();
        if (sourceCloseCount.get() != 1 || fanStageCloseCount.get() != 1) {
            throw new AssertionError("expected exact single close after gathered.close(): source="
                    + sourceCloseCount.get() + ", stage=" + fanStageCloseCount.get());
        }
    }

    /**
     * Verifies that {@link UpdateOutput#open} resumes at a suspended assignment after {@link QueryPendingException}
     * without re-initializing earlier assignments, and that {@link UpdateOutput#release} calls {@code cursorClosed()}
     * on every assignment whose {@code init()} started (including one whose {@code init()} threw {@link SqlException}),
     * while skipping unstarted assignments after the failure.
     */
    @TestOnly
    public static void verifyUpdateOutputOpenSuspendAndFailure(SqlExecutionContext context) throws SqlException {
        final AtomicInteger initCalls0 = new AtomicInteger();
        final AtomicInteger initCalls1 = new AtomicInteger();
        final AtomicInteger closedCalls0 = new AtomicInteger();
        final AtomicInteger closedCalls1 = new AtomicInteger();
        final AtomicBoolean shouldSuspend = new AtomicBoolean(true);

        final Function f0 = new LongFunction() {
            @Override
            public void cursorClosed() {
                closedCalls0.incrementAndGet();
            }

            @Override
            public long getLong(Record rec) {
                return 0;
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                initCalls0.incrementAndGet();
            }
        };
        final Function f1 = new LongFunction() {
            @Override
            public void cursorClosed() {
                closedCalls1.incrementAndGet();
            }

            @Override
            public long getLong(Record rec) {
                return 1;
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                initCalls1.incrementAndGet();
                if (shouldSuspend.compareAndSet(true, false)) {
                    throw QueryPendingException.INSTANCE;
                }
            }
        };

        final ObjList<Function> funcs = new ObjList<>(2);
        funcs.add(f0);
        funcs.add(f1);
        try (UpdateOutput output = new UpdateOutput(null, funcs)) {
            boolean suspended = false;
            try {
                output.open(context);
            } catch (QueryPendingException ignored) {
                suspended = true;
            }
            if (!suspended) {
                throw new AssertionError("expected QueryPendingException on first open");
            }
            // Resuming open must NOT re-init f0 and MUST re-init f1!
            output.open(context);
            if (initCalls0.get() != 1 || initCalls1.get() != 2) {
                throw new AssertionError("unexpected init counts after suspend+resume: f0=" + initCalls0.get() + ", f1=" + initCalls1.get());
            }
            output.release(null);
            if (closedCalls0.get() != 1 || closedCalls1.get() != 1) {
                throw new AssertionError("expected cursorClosed on both initialized assignments: f0=" + closedCalls0.get() + ", f1=" + closedCalls1.get());
            }
        }

        // Failure path: f1 throws SqlException -> release() calls cursorClosed() on started f0 and f1, not unstarted f2.
        final AtomicInteger failClosed0 = new AtomicInteger();
        final AtomicInteger failClosed1 = new AtomicInteger();
        final AtomicInteger failClosed2 = new AtomicInteger();
        final ObjList<Function> failFuncs = new ObjList<>(3);
        failFuncs.add(new LongFunction() {
            @Override
            public void cursorClosed() {
                failClosed0.incrementAndGet();
            }

            @Override
            public long getLong(Record rec) {
                return 0;
            }
        });
        failFuncs.add(new LongFunction() {
            @Override
            public void cursorClosed() {
                failClosed1.incrementAndGet();
            }

            @Override
            public long getLong(Record rec) {
                return 1;
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                throw SqlException.$(0, "injected init failure");
            }
        });
        failFuncs.add(new LongFunction() {
            @Override
            public void cursorClosed() {
                failClosed2.incrementAndGet();
            }

            @Override
            public long getLong(Record rec) {
                return 2;
            }
        });
        try (UpdateOutput output = new UpdateOutput(null, failFuncs)) {
            boolean threw = false;
            try {
                output.open(context);
            } catch (SqlException expected) {
                threw = true;
            }
            if (!threw) {
                throw new AssertionError("expected SqlException from f1.init");
            }
            output.release(null);
            if (failClosed0.get() != 1 || failClosed1.get() != 1 || failClosed2.get() != 0) {
                throw new AssertionError("expected cursorClosed on started f0 and f1 only: f0=" + failClosed0.get()
                        + ", f1=" + failClosed1.get() + ", f2=" + failClosed2.get());
            }
        }
    }

    /**
     * Verifies that {@link BatchPlanExplainer#describe(LatestByPlan)} does not NPE when the input is a subquery
     * without a designated timestamp ({@code scan == null && timestampIndex < 0}).
     */
    @TestOnly
    public static void verifyExplainLatestByWithoutTimestampNoNpe(CairoEngine engine) {
        final CairoConfiguration configuration = engine.getConfiguration();
        final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
        final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
        final PlanNodePools pools = new PlanNodePools(configuration);
        final TableFunctionSources sources = new TableFunctionSources(resolver, instantiator, pools);
        final BoundExpressionRewriter rewriter = new BoundExpressionRewriter(
                configuration, engine.getFunctionFactoryCache(), pools, new ObjList<>(), new IntList());
        final BatchPlanGenerator generator = new BatchPlanGenerator(configuration, instantiator, sources, rewriter, new PlanTables());

        final ScanPlan scan = new ScanPlan().of(new TableToken("m2_h6", "m2_h6", null, 1, false, false, false), 0, 0);
        scan.getOutput().add(0, "s", ColumnType.SYMBOL, true);
        scan.getOutput().add(1, "v", ColumnType.LONG, true);
        final ProjectPlan subquery = new ProjectPlan().of(scan, 0);
        subquery.getExpressions().add(new ColumnExpression().of(0, ColumnType.SYMBOL, 0));
        subquery.getExpressions().add(new ColumnExpression().of(1, ColumnType.LONG, 0));
        subquery.getOutput().add(0, "s", ColumnType.SYMBOL, true);
        subquery.getOutput().add(1, "v", ColumnType.LONG, true);
        final LatestByPlan latest = new LatestByPlan().of(subquery, -1, 0);
        latest.getKeyColumnIds().add(0);
        latest.getOutput().copyFrom(subquery.getOutput());

        final ExplainNode node = generator.explainer.describe(latest);
        final String rendered = renderExplain(node);
        if (!rendered.contains("Latest By")) {
            throw new AssertionError("expected Latest By node, got:\n" + rendered);
        }
    }

    /**
     * Verifies that {@link LiveViewStages#instances} closes each stage exactly once even on build failure,
     * and {@link LiveViewStages#compileOutput} throws an explicit {@link SqlException} (under both {@code -ea} and
     * {@code -da}) when an output projection lowers to multiple stages without leaking any physical operator.
     */
    @TestOnly
    public static void verifyLiveViewStagesCompileAndCleanup(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final CairoConfiguration configuration = engine.getConfiguration();
        final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
        final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
        final PlanNodePools pools = new PlanNodePools(configuration);
        final TableFunctionSources sources = new TableFunctionSources(resolver, instantiator, pools);
        final BoundExpressionRewriter rewriter = new BoundExpressionRewriter(
                configuration, engine.getFunctionFactoryCache(), pools, new ObjList<>(), new IntList());
        final BatchPlanGenerator generator = new BatchPlanGenerator(configuration, instantiator, sources, rewriter, new PlanTables());

        // 1. LiveViewStages.instances() closes stages exactly once if a stage build throws.
        final AtomicInteger stage0Closed = new AtomicInteger();
        final AtomicInteger stage1Closed = new AtomicInteger();
        final ObjList<PhysicalOperator<?>> failingStages = new ObjList<>(2);
        failingStages.add(new PhysicalOperator<>(BatchTraits.BLOCKING) {
            @Override
            protected BatchOperator build(ExecutionScope scope, int driver) {
                throw CairoException.nonCritical().put("injected live-view build failure");
            }

            @Override
            protected void freeOwned() {
                stage0Closed.incrementAndGet();
            }
        });
        failingStages.add(new PhysicalOperator<>(BatchTraits.BLOCKING) {
            @Override
            protected BatchOperator build(ExecutionScope scope, int driver) {
                throw new UnsupportedOperationException();
            }

            @Override
            protected void freeOwned() {
                stage1Closed.incrementAndGet();
            }
        });
        final LiveViewStages liveViewStages = new LiveViewStages(generator);
        final ExecutionScope scope = new ExecutionScope(1, new BytecodeAssembler(), instantiator, null, context, new ObjList<>(), new ObjList<>());
        generator.state.begin(scope);
        generator.state.plan(Parallelism.of(context, 1), null, null);
        try {
            boolean threw = false;
            try {
                liveViewStages.instances(failingStages, 1);
            } catch (CairoException expected) {
                threw = true;
            }
            if (!threw) {
                throw new AssertionError("expected CairoException from failing LiveViewStages.instances");
            }
            if (stage0Closed.get() != 1 || stage1Closed.get() != 1) {
                throw new AssertionError("expected exact single close on LiveViewStages.instances catch: s0="
                        + stage0Closed.get() + ", s1=" + stage1Closed.get());
            }

            // 2. LiveViewStages.compileOutput() handles 0-stage (elided identity) cleanly and throws SqlException
            //    on >1-stage self-referencing projections identically under -ea and -da without leaking native memory.
            final ScanPlan scan = new ScanPlan().of(new TableToken("lv_m2_h7", "lv_m2_h7", null, 1, false, false, false), 0, 0);
            scan.getOutput().add(0, "a", ColumnType.LONG, true);
            final GenericRecordMetadata baseMeta = new GenericRecordMetadata();
            baseMeta.add(new TableColumnMetadata("a", ColumnType.LONG));

            final ProjectPlan identity = new ProjectPlan().of(scan, 0);
            identity.getExpressions().add(new ColumnExpression().of(0, ColumnType.LONG, 0));
            identity.getOutput().add(0, "a", ColumnType.LONG, true);
            liveViewStages.compileOutput(identity, baseMeta, null);

            final ObjList<Function> probes = new ObjList<>(2);
            probes.add(FunctionResolver.createColumn(0, 0, ColumnType.LONG, false));
            probes.add(FunctionInstantiator.constantFunction(new ConstantExpression().ofLong(1L, 0)));
            final IntList positions = new IntList(2);
            positions.add(0);
            positions.add(0);
            final FunctionFactoryDescriptor addLong = resolver.selectOverload("+", 0, probes, positions, context);
            final ObjList<BoundExpression> aPlus1Args = new ObjList<>(2);
            aPlus1Args.add(new ColumnExpression().of(0, ColumnType.LONG, 0));
            aPlus1Args.add(new ConstantExpression().ofLong(1L, 0));
            final ObjList<BoundExpression> xPlus2Args = new ObjList<>(2);
            xPlus2Args.add(new ColumnExpression().of(1, ColumnType.LONG, 0));
            xPlus2Args.add(new ConstantExpression().ofLong(2L, 0));

            final ProjectPlan multiStage = new ProjectPlan().of(scan, 19);
            multiStage.getExpressions().add(new FunctionExpression().of(addLong, aPlus1Args, positions, ColumnType.LONG, 0, 0));
            multiStage.getExpressions().add(new FunctionExpression().of(addLong, xPlus2Args, positions, ColumnType.LONG, 0, 0));
            multiStage.getOutput().add(1, "x", ColumnType.LONG, true);
            multiStage.getOutput().add(2, "y", ColumnType.LONG, true);
            boolean rejected = false;
            try {
                liveViewStages.compileOutput(multiStage, baseMeta, null);
            } catch (SqlException expected) {
                rejected = expected.getPosition() == 19 && expected.getMessage().contains("cannot span multiple stages");
            }
            if (!rejected) {
                throw new AssertionError("expected SqlException at position 19 for multi-stage live view output projection");
            }
        } finally {
            generator.state.end();
        }
    }

    /**
     * Verifies that {@link PhysicalNode#joinNext()} and {@link PhysicalPipeline#of} enforce
     * post-{@code explain()} immutability under {@code -ea}, and {@link PhysicalNode#newInstance} frees the built
     * object if {@code scope.onBuild} throws.
     */
    @TestOnly
    public static void verifyPhysicalNodeImmutabilityAndOnBuildCleanup(CairoEngine engine, SqlExecutionContext context) {
        final PhysicalOperator<BatchOperator> op = new PhysicalOperator<>(BatchTraits.BLOCKING) {
            @Override
            protected BatchOperator build(ExecutionScope scope, int driver) {
                throw new UnsupportedOperationException();
            }
        };
        op.show(new ExplainNode("StubOp"));
        op.explainOver(null, null);

        final PhysicalSource<BatchSource> src = new PhysicalSource<>() {
            @Override
            protected BatchSource build(ExecutionScope scope, int driver) {
                throw new UnsupportedOperationException();
            }
        };
        src.show(new ExplainNode("StubSrc"));
        final PhysicalPipeline pipeline = PhysicalPipeline.of(src, new ObjList<>());
        pipeline.explain();

        boolean assertsEnabled = false;
        assert (assertsEnabled = true);
        if (assertsEnabled) {
            boolean joinNextFailed = false;
            try {
                op.joinNext();
            } catch (AssertionError expected) {
                joinNextFailed = true;
            }
            if (!joinNextFailed) {
                throw new AssertionError("expected joinNext() after explainOver() to fail under -ea");
            }
            boolean pipelineOfFailed = false;
            try {
                PhysicalPipeline.of(pipeline, new ObjList<>());
            } catch (AssertionError expected) {
                pipelineOfFailed = true;
            }
            if (!pipelineOfFailed) {
                throw new AssertionError("expected PhysicalPipeline.of() after explain() to fail under -ea");
            }
        }
        pipeline.close();
        op.close();

        // PhysicalNode.newInstance() frees built object if scope.onBuild throws.
        final AtomicInteger objectClosed = new AtomicInteger();
        final FunctionResolver resolver = new FunctionResolver(engine.getConfiguration(), engine.getFunctionFactoryCache());
        final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
        final ExplainNode badNode = new ExplainNode("Root");
        final PlanAnalysis analysis = new PlanAnalysis(badNode);
        final ExecutionScope scope = new ExecutionScope(1, null, instantiator, null, context, new ObjList<>(), new ObjList<>(),
                analysis, new io.questdb.griffin.batch.expr.ExpressionShares(false), null);
        final PhysicalNode<QuietCloseable> node = new PhysicalNode<>() {
            @Override
            protected QuietCloseable build(ExecutionScope s, int driver) {
                return new QuietCloseable() {
                    @Override
                    public void close() {
                        objectClosed.incrementAndGet();
                    }

                    @Override
                    public int hashCode() {
                        throw new RuntimeException("injected onBuild failure");
                    }
                };
            }
        };
        node.workFor(badNode);
        boolean threw = false;
        try {
            node.newInstance(scope, 0);
        } catch (RuntimeException expected) {
            if (!"injected onBuild failure".equals(expected.getMessage())) {
                throw new AssertionError("unexpected exception", expected);
            }
            threw = true;
        } catch (SqlException e) {
            throw new AssertionError(e);
        } finally {
            node.close();
        }
        if (!threw) {
            throw new AssertionError("expected scope.onBuild failure to be rethrown");
        }
        if (objectClosed.get() != 1) {
            throw new AssertionError("expected built object to be closed once on onBuild failure, got " + objectClosed.get());
        }
    }

    /**
     * Verifies that {@code NativeExpressionLowering.checkBatchRoutes} rejects unrouted custom expressions on
     * {@link UpdateAssignments}, {@link FillSpec}, and {@link PhysicalScan.Index}.
     */
    @TestOnly
    public static void verifyCheckBatchRoutesOnUpdateFillAndScanIndex() throws SqlException {
        final FunctionFactory unroutedFactory = new FunctionFactory() {
            @Override
            public String getSignature() {
                return "m2_unrouted()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                        CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                throw new UnsupportedOperationException();
            }
        };
        final FunctionFactoryDescriptor unroutedDesc = new FunctionFactoryDescriptor(unroutedFactory);
        final FunctionExpression unroutedCall = new FunctionExpression().of(
                unroutedDesc, new ObjList<>(), new IntList(), ColumnType.LONG, 0, 7
        );

        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        meta.add(new TableColumnMetadata("v", ColumnType.LONG));
        meta.setTimestampIndex(0);

        final ScanPlan scan = new ScanPlan().of(new TableToken("m2_h3", "m2_h3", null, 1, false, false, false), 0, 0);
        scan.getOutput().add(0, "ts", ColumnType.TIMESTAMP, true);
        scan.getOutput().add(1, "v", ColumnType.LONG, true);
        scan.getOutput().setTimestampColumnId(0);

        // 1. UpdateAssignments rejects unrouted call
        final ProjectPlan updateSet = new ProjectPlan().of(scan, 0);
        updateSet.getExpressions().add(unroutedCall);
        updateSet.getOutput().add(1, "v", ColumnType.LONG, true);
        assertThrowsUnsupported(() -> new UpdateAssignments(updateSet, meta), "UpdateAssignments");

        // 2. FillSpec.of rejects unrouted fill value expression and grid bound expression
        final AggregatePlan agg = new AggregatePlan().of(scan, 0);
        agg.getGroupingExpressions().add(new ColumnExpression().of(0, ColumnType.TIMESTAMP, 0));
        agg.getOutput().copyFrom(scan.getOutput());
        final FillPlan fillPlan = new FillPlan().of(agg, 0);
        fillPlan.getOutput().copyFrom(agg.getOutput());
        fillPlan.setTimestampColumnId(0);
        fillPlan.getTargetColumnIds().add(1);
        fillPlan.getModes().add(FillMode.VALUE);
        fillPlan.getValues().add(unroutedCall);
        assertThrowsUnsupported(() -> FillSpec.of(fillPlan, meta), "FillSpec.of(value)");

        final FillPlan gridFill = new FillPlan().of(agg, 0);
        gridFill.getOutput().copyFrom(agg.getOutput());
        gridFill.setTimestampColumnId(0);
        gridFill.setFrom(unroutedCall);
        assertThrowsUnsupported(() -> FillSpec.of(gridFill, meta), "FillSpec.of(from)");

        // 3. PhysicalScan.Index.of rejects unrouted key expression
        final ObjList<BoundExpression> badKeys = new ObjList<>(1);
        badKeys.add(unroutedCall);
        assertThrowsUnsupported(() -> PhysicalScan.Index.of(
                0, 0, false, null, badKeys, null, false, false, false, false, false, null
        ), "PhysicalScan.Index.of(values)");
        assertThrowsUnsupported(() -> PhysicalScan.Index.of(
                0, 0, false, null, new ObjList<>(0), unroutedCall, false, false, false, false, false, null
        ), "PhysicalScan.Index.of(pattern)");
    }

    /**
     * Verifies that {@code DeliveryPlanning.boundedSort} is saved/restored across {@code upgradedTargets}
     * re-walks and does not leak a {@code Top K} label onto an unbounded sort inside a shared target.
     */
    @TestOnly
    public static void verifyDeliveryPlanningBoundedSortIsolation() {
        final ScanPlan scan = new ScanPlan().of(new TableToken("m2_m6", "m2_m6", null, 1, false, false, false), 0, 0);
        scan.getOutput().add(0, "k", ColumnType.INT, true);
        scan.getOutput().add(1, "v", ColumnType.LONG, true);

        final SortPlan innerSort = new SortPlan().of(scan, 0);
        innerSort.getOutput().copyFrom(scan.getOutput());
        innerSort.getColumnIds().add(1);
        innerSort.getDirections().add(SortDirection.ASCENDING);
        innerSort.setAlgorithm(SortPlan.Algorithm.LIGHT);

        // Direct consumer reads innerSort under an unordered GROUP BY (initial visit of innerSort)
        final AggregatePlan directConsumer = new AggregatePlan().of(innerSort, 0);
        directConsumer.getGroupingExpressions().add(new ColumnExpression().of(0, ColumnType.INT, 0));
        directConsumer.getOutput().add(0, "k", ColumnType.INT, true);

        // Second reader reads innerSort via SharedReadPlan under an ordered LIMIT 5 (upgrades innerSort delivery!)
        final SharedReadPlan reader = new SharedReadPlan().of(innerSort, 0);
        reader.getOutput().copyFrom(innerSort.getOutput());
        final LimitPlan outerLimit = new LimitPlan().of(reader, new ConstantExpression().ofLong(5L, 0), null, 0);
        outerLimit.getOutput().copyFrom(reader.getOutput());

        final SetOperationPlan root = new SetOperationPlan().of(directConsumer, outerLimit, SetOperationKind.UNION_ALL, 0, 0, false);
        root.getOutput().add(0, "k", ColumnType.INT, true);

        final DeliveryPlanning planning = new DeliveryPlanning();
        planning.plan(root, new ObjIntHashMap<>());
        final BatchDelivery scanDelivery = planning.of(scan);
        if (!"Sort".equals(scanDelivery.consumer())) {
            throw new AssertionError("expected unbounded innerSort consumer 'Sort', got: " + scanDelivery.consumer());
        }
    }

    @FunctionalInterface
    private interface SqlRunnable {
        void run() throws SqlException;
    }

    private static void assertThrowsUnsupported(SqlRunnable action, String label) {
        try {
            action.run();
        } catch (SqlException | CairoException expected) {
            return;
        }
        throw new AssertionError(label + " failed to reject unrouted expression via checkBatchRoutes");
    }

    /**
     * Verifies calling {@code explain()} repeatedly on a compiled {@link PhysicalPlan} containing a
     * {@link PhysicalSortedInput} with a non-null {@code partialNode} produces identical explain trees without
     * mutating {@code partialNode} in place.
     */
    @TestOnly
    public static void verifySortedInputExplainIdempotent(RecordCursorFactory factory) {
        RecordCursorFactory current = factory;
        while (current != null && !(current instanceof BatchRecordCursorFactory)) {
            current = current.getBaseFactory();
        }
        if (!(current instanceof BatchRecordCursorFactory batch) || batch.getPlan() == null) {
            throw new AssertionError("expected BatchRecordCursorFactory with PhysicalPlan");
        }
        final PhysicalPipeline pipeline = batch.getPlan().getPipeline();
        final String first = renderExplain(pipeline.explain());
        final String second = renderExplain(pipeline.explain());
        final String third = renderExplain(pipeline.explain());
        if (!first.equals(second) || !first.equals(third)) {
            throw new AssertionError("PhysicalSortedInput.explain() mutated partialNode across calls:\nfirst:\n"
                    + first + "\nsecond:\n" + second + "\nthird:\n" + third);
        }
    }

    private static void collectOperators(PhysicalPipeline pipeline, ObjList<PhysicalOperator<?>> out) {
        final PhysicalSource<?> source = pipeline.getSource();
        if (source instanceof PhysicalSegment segment) {
            final ObjList<PhysicalOperator<?>> stages = segment.getRows().getStages();
            for (int i = 0, n = stages.size(); i < n; i++) {
                out.add(stages.getQuick(i));
            }
        } else if (source instanceof PhysicalPipeline nested) {
            collectOperators(nested, out);
        }
        final ObjList<PhysicalOperator<?>> ops = pipeline.getOperators();
        for (int i = 0, n = ops.size(); i < n; i++) {
            out.add(ops.getQuick(i));
        }
    }

    private static ScanPlan scanOfSchema(OutputSchema schema) {
        final TableToken token = new TableToken("fallibility_probe", "fallibility_probe", null, 1, false, false, false);
        final ScanPlan scan = new ScanPlan().of(token, 0, 0);
        scan.getOutput().copyFrom(schema);
        return scan;
    }

    private static void assertBool(String label, boolean expected, boolean actual) {
        if (expected != actual) {
            throw new AssertionError(label + ": expected=" + expected + ", actual=" + actual);
        }
    }

    private static WeakReference<BatchPlanGenerator> createLatestOnSpecWithWeakGenerator(
            CairoEngine engine,
            FunctionResolver resolver,
            FunctionInstantiator instantiator,
            LatestByPlan latest,
            RecordMetadata inputMeta,
            ObjList<LatestOnSpec> holder
    ) {
        final CairoConfiguration configuration = engine.getConfiguration();
        final PlanNodePools pools = new PlanNodePools(configuration);
        final TableFunctionSources sources = new TableFunctionSources(resolver, instantiator, pools);
        final BoundExpressionRewriter rewriter = new BoundExpressionRewriter(
                configuration, engine.getFunctionFactoryCache(), pools, new ObjList<>(), new IntList());
        BatchPlanGenerator generator = new BatchPlanGenerator(configuration, instantiator, sources, rewriter, new PlanTables());
        holder.add(new LatestOnSpec(generator, latest, inputMeta));
        final WeakReference<BatchPlanGenerator> weak = new WeakReference<>(generator);
        generator = null;
        return weak;
    }

    private static String dumpExplain(BatchExplain explain) {
        final StringSink sink = new StringSink();
        for (int i = 1, n = explain.getLineCount(); i <= n; i++) {
            sink.put(explain.getLine(i)).put('\n');
        }
        return sink.toString();
    }

    private static String renderExplain(ExplainNode root) {
        final BatchExplain explain = new BatchExplain(BatchExplain.LEVEL_ALL);
        explain.render(root, new ObjList<>());
        return dumpExplain(explain);
    }
}
