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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.griffin.CallBinder;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.engine.functions.cast.CastIntervalToIntervalFunctionFactory;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.jit.JitUtil;
import io.questdb.std.IntHashSet;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

/**
 * The query level the optimiser rewrites: the expression services of the binder that produced the plan, the
 * allocator of the column ids that rewrites define, and the settings of the execution that the logical passes
 * depend on, which {@link SqlOptimiser} passes in once per query level, see {@link #of}. It also holds the facts of
 * the whole statement, see {@link #hasSharedSources()}, which {@link #clear()} forgets when the statement starts.
 */
final class OptimiserContext implements Mutable {
    private static final int MAX_CACHED_FILTERED_DESCRIPTORS = 64;
    private final CallBinder callBinder;
    private final CharacterStore characterStore;
    private final ObjObjHashMap<FunctionFactoryDescriptor, FunctionFactoryDescriptor> filteredDescriptors = new ObjObjHashMap<>();
    private final TableFunctionSources functionSources;
    private final PlanHints planHints;
    private final BoundExpressionRewriter rewriter;
    private final PlanNodePools planNodes;
    private final UniqueColumnNames inputAliases = new UniqueColumnNames();
    // Column ids of DOUBLE/FLOAT join keys normalized via (+ 0.0 / + 0.0f) so -0.0 hashes as +0.0.
    private final IntHashSet normalizedFloatKeyIds = new IntHashSet();
    private final PlanTables planTables;
    private final UniqueColumnNames readNames = new UniqueColumnNames();
    private int copiedPlanNodes;
    private SqlExecutionContext executionContext;
    // whether a step of the optimiser may hold state, see hasRun(); true at first, as a clear also sets a new step up
    private boolean hasRun = true;
    private boolean hasSharedSources;
    private boolean isFullFatJoins;
    private boolean isParallelGroupByEnabled;
    private boolean isTimestampRequired;

    OptimiserContext(
            BoundExpressionRewriter rewriter,
            CallBinder callBinder,
            TableFunctionSources functionSources,
            PlanNodePools planNodes,
            PlanTables planTables,
            PlanHints planHints,
            CharacterStore characterStore
    ) {
        this.characterStore = characterStore;
        this.planNodes = planNodes;
        this.planTables = planTables;
        this.rewriter = rewriter;
        this.callBinder = callBinder;
        this.functionSources = functionSources;
        this.planHints = planHints;
    }

    /**
     * Number of {@link FilteredAggregateFactory} layers wrapping {@code aggregate}.
     */
    static int aggregateFilterCount(FunctionExpression aggregate) {
        int count = 0;
        FunctionFactoryDescriptor desc = aggregate.getOverload();
        while (desc.getImplementation() instanceof FilteredAggregateFactory filtered) {
            desc = filtered.getBase();
            count++;
        }
        return count;
    }

    /**
     * Base aggregate descriptor underneath any {@link FilteredAggregateFactory} wrappers.
     */
    static FunctionFactoryDescriptor baseAggregateOverload(FunctionExpression aggregate) {
        FunctionFactoryDescriptor desc = aggregate.getOverload();
        while (desc.getImplementation() instanceof FilteredAggregateFactory filtered) {
            desc = filtered.getBase();
        }
        return desc;
    }

    /**
     * Cached {@link FilteredAggregateFactory} descriptor wrapping {@code base}.
     */
    FunctionFactoryDescriptor filteredDescriptor(FunctionFactoryDescriptor base) throws SqlException {
        FunctionFactoryDescriptor descriptor = filteredDescriptors.get(base);
        if (descriptor == null) {
            descriptor = new FunctionFactoryDescriptor(new FilteredAggregateFactory(base));
            if (filteredDescriptors.size() < MAX_CACHED_FILTERED_DESCRIPTORS) {
                filteredDescriptors.put(base, descriptor);
            }
        }
        return descriptor;
    }

    /**
     * Starts a statement: forgets the query level and the facts of the previous statement.
     */
    @Override
    public void clear() {
        copiedPlanNodes = 0;
        executionContext = null;
        hasRun = false;
        hasSharedSources = false;
        isParallelGroupByEnabled = false;
        isTimestampRequired = false;
        normalizedFloatKeyIds.clear();
    }

    /**
     * Holds a second key of the step on the master column of its key at {@code keyIndex} as an equality between the
     * two slave columns of the step's input, {@code output}: the input rows that match the master column on both keys
     * are the rows whose two columns are equal, so the step filters its input on that equality and keys on the first
     * pair alone. The step must drop its unmatched input rows. A second key on the same slave column adds nothing.
     */
    void addKeyFilter(JoinInput step, int keyIndex, int slaveId, OutputSchema output, int position) throws SqlException {
        final BoundExpression equality = bindKeyFilter(step, keyIndex, slaveId, output, position);
        if (equality != null) {
            step.setKeyFilter(rewriter.combineConjunction(step.getKeyFilter(), equality, position));
        }
    }

    /**
     * Binds the aggregate {@code name} over the already-bound {@code argument}, or over no argument when it is null.
     */
    FunctionExpression bindAggregate(CharSequence name, int position, @Nullable BoundExpression argument, OutputSchema input) throws SqlException {
        final ObjList<BoundExpression> arguments = getCallArguments();
        final int base = arguments.size();
        try {
            if (argument != null) {
                arguments.add(argument);
            }
            return (FunctionExpression) bindCall(name, position, base, input);
        } finally {
            arguments.set(base, arguments.size(), null);
            arguments.setPos(base);
        }
    }

    /**
     * Binds the call {@code name} over the already-bound arguments {@link #getCallArguments} stacks from {@code base}
     * on, which it pops, see {@link CallBinder#bindCall(CharSequence, int, int, OutputSchema, SqlExecutionContext)}.
     */
    BoundExpression bindCall(CharSequence name, int position, int base, OutputSchema input) throws SqlException {
        return callBinder.bindCall(name, position, base, input, executionContext);
    }

    /**
     * Binds the call {@code name} over the two already-bound arguments.
     */
    BoundExpression bindCall(CharSequence name, int position, BoundExpression left, BoundExpression right, OutputSchema input) throws SqlException {
        return callBinder.bindCall(name, position, left, right, input, executionContext);
    }

    /**
     * Binds the cast of {@code value}, an expression over {@code input}, to {@code type}, that of an INTERVAL to one of
     * another precision included, which SQL cannot write.
     */
    BoundExpression bindCast(BoundExpression value, int type, int position, OutputSchema input) throws SqlException {
        final TypeExpression target = planNodes.types.next().of(type, position);
        return ColumnType.isInterval(type) && ColumnType.isInterval(value.getDataType())
                ? planNodes.functions.next().ofConversion(CastIntervalToIntervalFunctionFactory.DESCRIPTOR, value, target, position)
                : bindCall("cast", position, value, target, input);
    }

    /**
     * Binds the value an aggregate of {@code type} reports over no rows, see {@link CallBinder#bindEmptyGroupValue}.
     */
    BoundExpression bindEmptyGroupValue(FunctionFactory.EmptyGroupValue value, int type, int position, OutputSchema input) throws SqlException {
        return callBinder.bindEmptyGroupValue(value, type, position, input, executionContext);
    }

    /**
     * Binds the equality of the two columns of {@code output} as a join key compares them, see
     * {@link LogicalPlans#keyEqualityName}.
     */
    BoundExpression bindEquality(int leftId, int rightId, OutputSchema output, int position) throws SqlException {
        final ColumnExpression left = column(output, leftId, position);
        final ColumnExpression right = column(output, rightId, position);
        return bindCall(LogicalPlans.keyEqualityName(left.getDataType(), right.getDataType()), position, left, right, output);
    }

    /**
     * Binds the equality of the slave column of the step's key at {@code keyIndex} and the column {@code slaveId}, which
     * another key pairs with the same master column; null when both are one column.
     */
    @Nullable BoundExpression bindKeyFilter(JoinInput step, int keyIndex, int slaveId, OutputSchema output, int position) throws SqlException {
        final int keySlaveId = step.getKeys().getQuick(keyIndex).getSlaveColumnId();
        return keySlaveId == slaveId ? null : bindEquality(slaveId, keySlaveId, output, position);
    }

    /**
     * Binds the predicate that the column of {@code output} holds the value a NULL record reads for its type, see
     * {@link NullRecordFactory}: {@code = NULL}, the parser's spelling of {@code IS NULL}, whose NULL is a literal as
     * the parser's is, see {@link ConstantExpression#isLiteral}, or, for a type with no NULL sentinel, see
     * {@link ColumnType#isNoNullSentinelFixedType}, {@code =} its NULL constant, false or 0, which {@code = NULL} never
     * matches.
     */
    BoundExpression bindNullValueCheck(int columnId, OutputSchema output, int position) throws SqlException {
        final ColumnExpression column = column(output, columnId, position);
        final int type = column.getDataType();
        return bindCall("=", position, column, ColumnType.isNoNullSentinelFixedType(type)
                ? planNodes.constants.next().ofNullOfType(type, position)
                : planNodes.constants.next().ofNull(position).markLiteral(), output);
    }

    /**
     * The plan without the columns that it got after its first {@code columnCount} ones, which a plan above it may
     * forward.
     */
    LogicalPlan withoutAddedColumns(LogicalPlan plan, int columnCount) {
        return plan.getOutput().getColumnCount() > columnCount ? firstColumns(plan, columnCount) : plan;
    }

    /**
     * The first {@code columnCount} columns of the plan, for a consumer that reads every column of its input.
     */
    ProjectPlan firstColumns(LogicalPlan plan, int columnCount) {
        final ProjectPlan project = planNodes.projects.next().of(plan, plan.getPosition());
        final OutputSchema input = plan.getOutput();
        for (int i = 0; i < columnCount; i++) {
            project.getExpressions().add(columnAt(input, i, plan.getPosition()));
            project.getOutput().addColumnFrom(input, i);
        }
        return project;
    }

    /**
     * The constant call as binding folds it, see {@link CallBinder#foldConstantCall}; null when it fails.
     */
    @Nullable
    BoundExpression foldConstantCall(FunctionExpression call) {
        return callBinder.foldConstantCall(call, executionContext);
    }

    /**
     * The {@link NullValue} of the predicate, which reads no column, see {@link CallBinder#evaluatePredicate}.
     */
    int evaluatePredicate(BoundExpression predicate) {
        return callBinder.evaluatePredicate(predicate, executionContext);
    }

    /**
     * The stack of the arguments of the calls being bound, see {@link #bindCall(CharSequence, int, int, OutputSchema)}.
     */
    ObjList<BoundExpression> getCallArguments() {
        return callBinder.getCallArguments();
    }

    boolean hasIntrinsicIntegerCall(CharSequence name, BoundExpression left, BoundExpression right) {
        return callBinder.hasIntrinsicIntegerCall(name, left, right);
    }

    SqlExecutionContext getExecutionContext() {
        return executionContext;
    }

    TableFunctionSources getFunctionSources() {
        return functionSources;
    }

    /**
     * Where the optimiser records the plan hints it ignores, for EXPLAIN.
     */
    PlanHints getPlanHints() {
        return planHints;
    }

    BoundExpressionRewriter getRewriter() {
        return rewriter;
    }

    /**
     * The access facts of the table the scan reads, from the snapshot code generation reads too.
     */
    TableAccessInfo getTableAccessInfo(ScanPlan scan) {
        return planTables.of(scan);
    }

    /**
     * Whether the batch engine runs the statement.
     */
    boolean isBatch() {
        return executionContext.getQueryEngine() == QueryEngine.BATCH;
    }

    boolean isBoundCallPreserved(FunctionExpression call, OutputSchema input) {
        return callBinder.isBoundCallPreserved(call, input, executionContext);
    }

    /**
     * Whether a step of the optimiser ran since the last {@link #clear()}. Each of them starts a query level first, see
     * {@link #of}, so the steps hold no state otherwise, and there is nothing to clear.
     */
    boolean hasRun() {
        return hasRun;
    }

    /**
     * Whether the statement reads the rows of a node from another place in its plan, at any query level the optimiser
     * rewrote since the statement started, see {@link #recordSharedSource()}.
     */
    boolean hasSharedSources() {
        return hasSharedSources;
    }

    /**
     * Whether every join of the compiler keeps copies of its slave rows instead of reading them back by row id. The
     * switch belongs to the compiler, so {@link #clear()} keeps it.
     */
    boolean isFullFatJoins() {
        return isFullFatJoins;
    }

    /**
     * Whether the execution context lets the JIT compile a filter, of an UPDATE when {@code isUpdate}.
     */
    boolean isJitApplicable(boolean isUpdate) {
        return JitUtil.isJitApplicable(executionContext, isUpdate);
    }

    boolean isParquetRowGroupPruningEnabled() {
        return executionContext.isParquetRowGroupPruningEnabled();
    }

    boolean isParallelFilterEnabled() {
        return executionContext.isParallelFilterEnabled() && executionContext.getSharedQueryWorkerCount() > 0;
    }

    /**
     * Whether the generator may run a keyed GROUP BY of the query level in parallel, which emits its groups in no fixed
     * order: the stability policy every pass that judges whether a plan yields the same rows on each evaluation
     * applies, see {@link LogicalPlans#isResultStable}.
     */
    boolean isParallelGroupByEnabled() {
        return isParallelGroupByEnabled;
    }

    boolean isParallelHashJoinGroupByEnabled() {
        return executionContext.isParallelHashJoinGroupByEnabled() && executionContext.getSharedQueryWorkerCount() > 0;
    }

    boolean isParallelHorizonJoinEnabled() {
        return executionContext.isParallelHorizonJoinEnabled() && executionContext.getSharedQueryWorkerCount() > 0;
    }

    boolean isParallelTopKEnabled() {
        return executionContext.isParallelTopKEnabled() && executionContext.getSharedQueryWorkerCount() > 0;
    }

    boolean isParallelWindowJoinEnabled() {
        return executionContext.isParallelWindowJoinEnabled() && executionContext.getSharedQueryWorkerCount() > 0;
    }

    /**
     * Whether the statement that consumes the query level requires its designated timestamp.
     */
    boolean isTimestampRequired() {
        return isTimestampRequired;
    }

    /**
     * Allocates a column id no other column of the statement has.
     */
    int newColumnId() {
        return planNodes.nextColumnId();
    }

    /**
     * A read of the rows of the join input, see {@link SourceReadPlan}, which the caller gives its columns, see
     * {@link SourceReadPlan#addColumn}; records that the statement reads a shared source, see
     * {@link #recordSharedSource()}.
     */
    SourceReadPlan nextSourceRead(JoinInput source, int position) {
        recordSharedSource();
        return planNodes.sourceReads.next().of(source, position);
    }

    /**
     * The alias {@code alias}, or the alias with the lowest numeric suffix, that no input of {@code join} binds in any
     * case, for an input the caller adds to the join, which qualifies the input's columns by its alias.
     */
    CharSequence uniqueInputAlias(JoinPlan join, CharSequence alias) {
        inputAliases.clear();
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final CharSequence taken = inputs.getQuick(i).getBindingAlias();
            if (taken != null) {
                inputAliases.take(taken, characterStore);
            }
        }
        final CharSequence unique = inputAliases.take(alias, characterStore);
        inputAliases.clear();
        return unique;
    }

    /**
     * Gives each column of the read, once the caller added them, its name or the name with the lowest numeric
     * suffix that no column before it has in any case, keeping its id and qualifier: the output of a join input that
     * nests several, see {@link JoinNesting}, holds a name once for each input that has it, while a read selects its
     * columns into one record.
     */
    void uniqueReadNames(ReadPlan read) {
        final OutputSchema output = read.getOutput();
        readNames.clear();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            output.setColumnName(i, readNames.take(output.getColumnName(i), characterStore), output.getColumnQualifier(i));
        }
    }

    /**
     * Starts a query level that runs under {@code executionContext}, whose consumer requires its designated timestamp
     * when {@code isTimestampRequired}.
     */
    void of(SqlExecutionContext executionContext, boolean isTimestampRequired) {
        this.executionContext = executionContext;
        this.hasRun = true;
        this.isParallelGroupByEnabled = executionContext.isParallelGroupByEnabled() && executionContext.getSharedQueryWorkerCount() > 0;
        this.isTimestampRequired = isTimestampRequired;
    }

    /**
     * Binds the window call again under the window {@code spec} over {@code input}, see {@link CallBinder#rebindWindow}.
     */
    FunctionExpression rebindWindow(FunctionExpression call, WindowSpec spec, OutputSchema input) throws SqlException {
        return callBinder.rebindWindow(call, spec, input, executionContext);
    }

    /**
     * A join of the plan alone, for the steps that join it.
     */
    JoinPlan joinOf(LogicalPlan input, int position) {
        final JoinPlan join = planNodes.joins.next().of(position);
        join.addInput(planNodes.joinInputs.next().of(input, JoinKind.CROSS, null, position));
        join.getOutput().copyFrom(input.getOutput());
        return join;
    }

    /**
     * The name of the column of a join's {@code output}, qualified by the input it comes from.
     */
    CharSequence joinedName(OutputSchema output, int columnId) {
        final int index = output.getColumnIndexById(columnId);
        return qualifiedName(output.getColumnQualifier(index), output.getColumnName(index));
    }

    /**
     * Records that the ON residual of the outer step decides its NULL extension, see
     * {@link JoinNullExtension#BY_ON_RESIDUAL}: the keys of the step hold for every row the steps after it keep.
     */
    void nullExtendByOnResidual(JoinInput step) {
        requireOnResidual(step);
        step.setNullExtension(JoinNullExtension.BY_ON_RESIDUAL);
    }

    /**
     * The name under the qualifier, as a join condition prints it.
     */
    CharSequence qualifiedName(CharSequence qualifier, CharSequence name) {
        if (qualifier == null) {
            return name;
        }
        final CharacterStoreEntry entry = characterStore.newEntry();
        entry.put(qualifier).put('.').put(name);
        return entry.toImmutable();
    }

    /**
     * Counts a plan node the plan copier creates for the statement, see {@link LogicalPlanCopier}, and rejects the
     * statement, at {@code position}, the position of the plan node that needs the copy, once the count exceeds
     * {@link SqlOptimiser#MAX_COPIED_PLAN_NODES}.
     */
    void recordCopiedNode(int position) throws SqlException {
        if (++copiedPlanNodes > SqlOptimiser.MAX_COPIED_PLAN_NODES) {
            throw SqlException.$(position, "statement is too complex to plan [copiedPlanNodes=").put(copiedPlanNodes)
                    .put(", max=").put(SqlOptimiser.MAX_COPIED_PLAN_NODES).put(']');
        }
    }

    /**
     * Records that the statement reads the rows of a node from another place in its plan: a decorrelation domain reads
     * its master input, see {@link SourceReadPlan}, another consumer reads a domain, see {@link DomainReadPlan}, or a
     * consumer reads a plan that the statement holds twice, see {@link SharedReadPlan}.
     */
    void recordSharedSource() {
        hasSharedSources = true;
    }

    /**
     * Gives the step a constant-true ON residual when it has none: an ON clause without a residual matches every pair
     * of rows.
     */
    void requireOnResidual(JoinInput step) {
        if (step.getOnResidual() == null) {
            step.setOnResidual(planNodes.constants.next().ofBoolean(true, step.getPosition()));
        }
    }

    /**
     * An upper bound of the rows the factory of the plan returns, -1 when unknown: the row count of the table whose scan
     * bounds them, see {@link PhysicalProperties#rowBoundScan}, capped by the LIMITs along the way, see
     * {@link PhysicalProperties#rowBoundLimit}.
     */
    long rowBound(LogicalPlan plan) {
        final ScanPlan scan = PhysicalProperties.rowBoundScan(plan);
        final long limit = PhysicalProperties.rowBoundLimit(plan);
        if (scan != null) {
            return Math.min(getTableAccessInfo(scan).getRowCount(), limit);
        }
        return limit < Long.MAX_VALUE ? limit : -1;
    }

    /**
     * A lower bound of the rows the factory of the plan returns, apart from the LIMITs whose count only execution knows,
     * see {@link PhysicalProperties#hasRuntimeLimitsOf}: the row count of the table of {@code scan}, the plan's
     * {@link PhysicalProperties#rowCountScan} or {@link PhysicalProperties#rowFloorScan}, capped by the LIMITs of
     * constant bounds along the way, see {@link PhysicalProperties#rowBoundLimit}; 0 when {@code scan} is null.
     */
    long rowFloor(LogicalPlan plan, @Nullable ScanPlan scan) {
        return scan != null ? Math.min(getTableAccessInfo(scan).getRowCount(), PhysicalProperties.rowBoundLimit(plan)) : 0;
    }

    /**
     * The rows of {@code input} in the order of the one column.
     */
    SortPlan sorted(LogicalPlan input, int columnId, SortDirection direction, int position) {
        final SortPlan sort = planNodes.sorts.next().of(input, position);
        sort.getColumnIds().add(columnId);
        sort.getDirections().add(direction);
        sort.deriveOutput();
        return sort;
    }

    /**
     * An upper bound of the rows the scan returns before physical planning decides how it reads its table, -1 when
     * unknown: the row count of the table, see {@link PhysicalProperties#rowBoundScan}.
     */
    long tableRowBound(ScanPlan scan) {
        final TableAccessInfo table = getTableAccessInfo(scan);
        return scan.getTableToken().isLiveView() || table.hasDelta() ? -1 : table.getRowCount();
    }

    void setFullFatJoins(boolean isFullFatJoins) {
        this.isFullFatJoins = isFullFatJoins;
    }

    boolean isNormalizedFloatKey(int columnId) {
        return normalizedFloatKeyIds.contains(columnId);
    }

    void markNormalizedFloatKey(int columnId) {
        normalizedFloatKeyIds.add(columnId);
    }

    ConstantExpression doubleZero(int position) {
        return planNodes.constants.next().ofDouble(0.0, position);
    }

    ConstantExpression floatZero(int position) {
        return planNodes.constants.next().ofFloat(0.0f, position);
    }

    ColumnExpression column(int columnId, int type, int position) {
        return planNodes.columns.next().of(columnId, type, position);
    }

    ColumnExpression column(OutputSchema output, int columnId, int position) {
        return column(columnId, output.getColumnType(output.getColumnIndexById(columnId)), position);
    }

    ColumnExpression columnAt(OutputSchema output, int index, int position) {
        return column(output.getColumnId(index), output.getColumnType(index), position);
    }
}
