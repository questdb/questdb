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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.griffin.CallBinder;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.jit.JitUtil;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The query level the optimiser rewrites: the expression services of the binder that produced the plan, the
 * allocator of the column ids that rewrites define, and the settings of the execution that the logical passes
 * depend on, which {@link SqlOptimiser} passes in once per query level, see {@link #of}. It also holds the facts of
 * the whole statement, see {@link #hasSharedSources()}, which {@link #clear()} forgets when the statement starts.
 */
final class OptimiserContext implements Mutable {
    private static final int NULL_PROBE_REJECTED_FLAGS = BoundExpression.RUNTIME_CONSTANT | BoundExpression.NON_DETERMINISTIC | BoundExpression.RANDOM;
    private final CallBinder callBinder;
    private final TableFunctionSources functionSources;
    private final ExpressionVisitor nullProbeGate = this::checkNullProbe;
    // per nesting depth, the arguments of a call and their NullValue, see nullValueOf()
    private final ObjList<ObjList<BoundExpression>> nullValueArgs = new ObjList<>();
    private final ObjList<IntList> nullValues = new ObjList<>();
    private final BoundExpressionRewriter rewriter;
    private final PlanNodePools planNodes;
    private final PlanTables planTables;
    private int copiedPlanNodes;
    private SqlExecutionContext executionContext;
    private boolean hasSharedSources;
    private boolean isNullProbeColumnRead;
    private boolean isParallelGroupByEnabled;
    private boolean isTimestampRequired;

    OptimiserContext(
            BoundExpressionRewriter rewriter,
            CallBinder callBinder,
            TableFunctionSources functionSources,
            PlanNodePools planNodes,
            PlanTables planTables
    ) {
        this.planNodes = planNodes;
        this.planTables = planTables;
        this.rewriter = rewriter;
        this.callBinder = callBinder;
        this.functionSources = functionSources;
    }

    /**
     * Starts a statement: forgets the query level and the facts of the previous statement.
     */
    @Override
    public void clear() {
        copiedPlanNodes = 0;
        executionContext = null;
        hasSharedSources = false;
        isParallelGroupByEnabled = false;
        isTimestampRequired = false;
        if (nullValues.size() > OutputSchema.MAX_RETAINED_CAPACITY) {
            nullValues.clear();
            nullValueArgs.clear();
        }
    }

    /**
     * Holds a second key of the step on the master column of its key at {@code keyIndex} as an equality between the
     * two slave columns of the step's input, {@code output}: the input rows that match the master column on both keys
     * are the rows whose two columns are equal, so the step filters its input on that equality and keys on the first
     * pair alone. The step must drop its unmatched input rows. A second key on the same slave column adds nothing.
     */
    void addKeyFilter(JoinInput step, int keyIndex, int slaveId, OutputSchema output, int position) throws SqlException {
        final int keySlaveId = step.getKeys().getQuick(keyIndex).getSlaveColumnId();
        if (keySlaveId == slaveId) {
            return;
        }
        final BoundExpression equality = bindEquality(slaveId, keySlaveId, output, position);
        step.setKeyFilter(step.getKeyFilter() == null ? equality : rewriter.combineConjunction(step.getKeyFilter(), equality, position));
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
     * Binds the value an aggregate of {@code type} reports over no rows, see {@link CallBinder#bindEmptyGroupValue}.
     */
    BoundExpression bindEmptyGroupValue(FunctionFactory.EmptyGroupValue value, int type, int position, OutputSchema input) throws SqlException {
        return callBinder.bindEmptyGroupValue(value, type, position, input, executionContext);
    }

    /**
     * Binds the equality of the two columns of {@code output}.
     */
    BoundExpression bindEquality(int leftId, int rightId, OutputSchema output, int position) throws SqlException {
        return bindCall("=", position, column(output, leftId, position), column(output, rightId, position), output);
    }

    /**
     * Binds the predicate that the column of {@code output} holds the value a NULL record reads for its type, see
     * {@link NullRecordFactory}: {@code = NULL}, the parser's spelling of {@code IS NULL}, or, for a type with no NULL
     * sentinel, see {@link ColumnType#isNoNullSentinelFixedType}, {@code =} its NULL constant, false or 0, which
     * {@code = NULL} never matches.
     */
    BoundExpression bindNullValueCheck(int columnId, OutputSchema output, int position) throws SqlException {
        final ColumnExpression column = column(output, columnId, position);
        final int type = column.getDataType();
        return bindCall("=", position, column, ColumnType.isNoNullSentinelFixedType(type)
                ? planNodes.constants.next().ofNullOfType(type, position)
                : planNodes.constants.next().ofNull(position), output);
    }

    /**
     * The stack of the arguments of the calls being bound, see {@link #bindCall(CharSequence, int, int, OutputSchema)}.
     */
    ObjList<BoundExpression> getCallArguments() {
        return callBinder.getCallArguments();
    }

    SqlExecutionContext getExecutionContext() {
        return executionContext;
    }

    TableFunctionSources getFunctionSources() {
        return functionSources;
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
     * Whether the JIT may compile a filter: the execution context enables it, the platform supports it, and the filter
     * reads the target of an UPDATE, {@code isUpdate}, only while WAL application runs the UPDATE.
     */
    boolean isJitEnabled(boolean isUpdate) {
        return executionContext.getJitMode() != SqlJitMode.JIT_MODE_DISABLED && JitUtil.isJitSupported()
                && (!isUpdate || executionContext.isWalApplication());
    }

    /**
     * Whether the JIT may compile the filter of a LATEST BY scan, see {@link #isJitEnabled}, which the configuration
     * also enables.
     */
    boolean isLatestByJitEnabled(boolean isUpdate) {
        return executionContext.getCairoEngine().getConfiguration().isSqlLatestByJitEnabled() && isJitEnabled(isUpdate);
    }

    /**
     * Whether the predicate is false on the row whose every column it reads is NULL, as the row a join NULL-extends:
     * it reads at least one column, every part of it that reads no column is a compile-time constant, so the answer
     * holds for every execution, and the {@link NullValue} the factories of its calls declare, see
     * {@link FunctionFactory#getNullArgumentValue}, is false on that row. A bind variable, a runtime constant, a random
     * or non-deterministic call, a sub-query and an outer column reference fail it.
     */
    boolean isNullRejecting(BoundExpression predicate) {
        isNullProbeColumnRead = false;
        return predicate.walk(nullProbeGate) && isNullProbeColumnRead && nullValueOf(predicate, 0) == NullValue.FALSE;
    }

    boolean isBoundCallPreserved(FunctionExpression call, OutputSchema input) {
        return callBinder.isBoundCallPreserved(call, input, executionContext);
    }

    /**
     * Whether the statement reads the rows of a node from another place in its plan, at any query level the optimiser
     * rewrote since the statement started, see {@link #recordSharedSource()}.
     */
    boolean hasSharedSources() {
        return hasSharedSources;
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
     * Starts a query level that runs under {@code executionContext}, whose consumer requires its designated timestamp
     * when {@code isTimestampRequired}.
     */
    void of(SqlExecutionContext executionContext, boolean isTimestampRequired) {
        this.executionContext = executionContext;
        this.isParallelGroupByEnabled = executionContext.isParallelGroupByEnabled() && executionContext.getSharedQueryWorkerCount() > 0;
        this.isTimestampRequired = isTimestampRequired;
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
     * its master input, see {@link SourceReadPlan}, or another consumer reads a domain, see {@link DomainReadPlan}.
     */
    void recordSharedSource() {
        hasSharedSources = true;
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

    ColumnExpression column(int columnId, int type, int position) {
        return planNodes.columns.next().of(columnId, type, position);
    }

    ColumnExpression column(OutputSchema output, int columnId, int position) {
        return column(columnId, output.getColumnType(output.getColumnIndexById(columnId)), position);
    }

    ColumnExpression columnAt(OutputSchema output, int index, int position) {
        return column(output.getColumnId(index), output.getColumnType(index), position);
    }

    /**
     * Records whether the predicate reads a column, and stops at a part that may take another value in another
     * execution, see {@link #isNullRejecting}.
     */
    private TreeWalk checkNullProbe(BoundExpression expression) {
        switch (expression) {
            case ColumnExpression _ -> {
                isNullProbeColumnRead = true;
                return TreeWalk.CONTINUE;
            }
            case ConstantExpression _, TypeExpression _ -> {
                return TreeWalk.SKIP_CHILDREN;
            }
            case FunctionExpression call -> {
                return (call.getFunctionFlags() & NULL_PROBE_REJECTED_FLAGS) == 0 ? TreeWalk.CONTINUE : TreeWalk.STOP;
            }
            default -> {
                return TreeWalk.STOP;
            }
        }
    }

    /**
     * The type the parameter of the overload at {@code index} reads, or the type of the argument for a parameter of
     * any type.
     */
    private static int parameterType(FunctionFactoryDescriptor overload, int index, BoundExpression argument) {
        final int count = overload.getSigArgCount();
        if (count == 0) {
            return argument.getDataType();
        }
        final int typeWithFlags = overload.getArgTypeWithFlags(Math.min(index, count - 1));
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        return FunctionFactoryDescriptor.isArray(typeWithFlags) || tag == ColumnType.VAR_ARG ? argument.getDataType() : tag;
    }

    /**
     * The {@link NullValue} of the expression on the row whose every column it reads is NULL; {@code depth} is the
     * nesting of the expression in the predicate, which picks the scratch lists of its arguments.
     */
    private int nullValueOf(BoundExpression expression, int depth) {
        return switch (expression) {
            case ColumnExpression column -> NullValue.ofNullColumn(column.getDataType());
            case ConstantExpression constant -> NullValue.of(constant);
            case FunctionExpression call -> {
                while (nullValueArgs.size() <= depth) {
                    nullValueArgs.add(new ObjList<>());
                    nullValues.add(new IntList());
                }
                final int count = call.getArgumentCount();
                final IntList values = nullValues.getQuick(depth);
                values.clear();
                final FunctionFactoryDescriptor overload = call.getOverload();
                for (int i = 0; i < count; i++) {
                    final BoundExpression argument = call.argumentAt(i);
                    values.add(NullValue.asParameter(nullValueOf(argument, depth + 1), argument.getDataType(), parameterType(overload, i, argument)));
                }
                final ObjList<BoundExpression> args = nullValueArgs.getQuick(depth);
                args.clear();
                for (int i = 0; i < count; i++) {
                    args.add(call.argumentAt(i));
                }
                final int value = overload.getFactory().getNullArgumentValue(args, values);
                args.clear();
                yield value;
            }
            default -> NullValue.UNKNOWN;
        };
    }
}
