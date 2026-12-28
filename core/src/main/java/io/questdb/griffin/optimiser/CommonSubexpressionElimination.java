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
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.plan.BatchFallibility;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * Factors identical deterministic subtrees evaluated multiple times within one projection or
 * grouping operator into a shared child projection, for the batch engine alone. Uses a single-pass
 * bottom-up structural value-numbering pass (O(N)) so even deeply nested expressions compile in
 * linear time without heap allocations per expression node.
 * <p>
 * Safety invariants:
 * <ul>
 *     <li>Strictly gated on {@link OptimiserContext#isBatch()}: LEGACY plans stay untouched.</li>
 *     <li>Never hoists volatile, non-deterministic, random, observed, WAL-waiting, cursor,
 *     outer-column, folded-subquery, administrative-fact, or aggregate/window expressions.</li>
 *     <li>Never hoists any fallible subtree (including bind-dependent casts/divisions, cast columns,
 *     Host/legacy calls, and runtime-fallible batch ops), preserving exact per-expression error
 *     positions, short-circuiting, and evaluation order.</li>
 *     <li>Only hoists infallible subtrees when at least one occurrence runs unconditionally, so
 *     branch-only work is never computed speculatively on rows where no branch runs.</li>
 *     <li>Preserves Top-K and scan-backed {@code SortPlan} payload deferral by skipping CSE on
 *     projections whose sort keys pass through directly.</li>
 * </ul>
 */
final class CommonSubexpressionElimination implements OptimiserPass {
    private static final String COLUMN_NAME = "cse";
    private static final int FLAG_HOISTABLE = 1;
    private static final int INITIAL_BUCKETS = 32;
    private static final int MAX_DEPTH = 2;
    private static final int NONE = -1;
    // Bit flags in the low 32 bits returned by collect():
    // bit 0 = eligible (no volatile/observed/WAL/cursor/outer/agg/window/foldedSubqueries/adminFact),
    // bit 1 = reads at least one input column, bit 2 = may fail at runtime.
    private static final int WALK_ELIGIBLE = 1;
    private static final int WALK_FALLIBLE = 1 << 2;
    private static final int WALK_READS_COLUMN = 1 << 1;

    private final IntList argVnStack = new IntList();
    private final ObjList<BoundExpression> arguments = new ObjList<>();
    private final CharacterStore characterStore;
    private final OptimiserContext context;
    private final IntList entryFlags = new IntList();
    private final ObjList<BoundExpression> exprs = new ObjList<>();
    private final IntList hoistedColumnIndex = new IntList();
    // Open-addressed identity table mapping FunctionExpression instance -> candidate ID.
    private final ObjList<BoundExpression> idKeys = new ObjList<>();
    private final IntList idValues = new IntList();
    private final ObjList<BoundExpression> rehashIdKeys = new ObjList<>();
    private final IntList rehashIdValues = new IntList();
    private final IntList liveTotalCounts = new IntList();
    private final IntList liveUncondCounts = new IntList();
    private final IntHashSet neededIds = new IntHashSet();
    private final ObjectPool<ProjectPlan> projects;
    private final ExpressionVisitor neededIdCollector = expression -> {
        if (expression instanceof ColumnExpression column) {
            neededIds.add(column.getColumnId());
        }
        return TreeWalk.CONTINUE;
    };
    private final BoundExpressionRewriter.CallRule replaceRule = this::replaceCall;
    private final UniqueColumnNames takenNames;
    private final IntList totalCounts = new IntList();
    private final IntList uncondCounts = new IntList();
    // Value-numbering table: assigns each eligible AST node a canonical integer ID in O(arity).
    private final IntList vnBuckets = new IntList(INITIAL_BUCKETS);
    private final IntList vnCandidateIds = new IntList();
    private final IntList vnChildCounts = new IntList();
    private final IntList vnChildStarts = new IntList();
    private final IntList vnChildVns = new IntList();
    private final ObjList<BoundExpression> vnExprs = new ObjList<>();
    private final IntList vnHashes = new IntList();
    private @Nullable ProjectPlan activeCseProject;
    private @Nullable OutputSchema activeSelfOutput;
    private final ExpressionVisitor selfRefCheck = expression ->
            expression instanceof ColumnExpression col
                    && activeSelfOutput != null
                    && activeSelfOutput.getColumnIndexById(col.getColumnId()) >= 0
                    ? TreeWalk.STOP
                    : TreeWalk.CONTINUE;
    private int idSize;

    CommonSubexpressionElimination(
            OptimiserContext context,
            ObjectPool<ProjectPlan> projects,
            CharacterStore characterStore,
            UniqueColumnNames takenNames
    ) {
        this.context = context;
        this.projects = projects;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return context.isBatch() ? rewritePlan(plan, false) : plan;
    }

    @Override
    public void clear() {
        resetEntries();
        arguments.clear();
        neededIds.clear();
        activeCseProject = null;
        activeSelfOutput = null;
    }

    @Override
    public String getName() {
        return "common subexpression elimination";
    }

    private static int aggregateFilterCount(FunctionExpression agg) {
        int count = 0;
        FunctionFactoryDescriptor desc = agg.getOverload();
        while (desc.getImplementation() instanceof FilteredAggregateFactory filtered) {
            desc = filtered.getBase();
            count++;
        }
        return count;
    }

    private static FunctionFactoryDescriptor baseAggregateOverload(FunctionExpression agg) {
        FunctionFactoryDescriptor desc = agg.getOverload();
        while (desc.getImplementation() instanceof FilteredAggregateFactory filtered) {
            desc = filtered.getBase();
        }
        return desc;
    }

    private static boolean isCallLocallyFallible(FunctionExpression call) {
        final FunctionFactoryDescriptor overload = call.getOverload();
        if (!Fallibility.areArgumentsInfallible(call) || overload.getFactory().isFallible(call.getArguments())) {
            return true;
        }
        final ScalarLowering.Operation op = overload.getScalarLowering();
        if (op == null) {
            return true;
        }
        final FunctionFactory impl = overload.getImplementation();
        if (impl instanceof HostFunctionFactory || impl instanceof RecordFreeFunctionFactory) {
            return true;
        }
        if (BatchFallibility.canCallFail(call)) {
            return true;
        }
        final boolean opFallible = switch (op) {
            case ADD_TIMESTAMP_LONG, BAR, BASE64, CONCAT, EQ_GEOHASH_STR, EQ_INT_STR, EQ_LONG256_STR,
                 EQ_SYMBOL_LONG, EQ_SYMBOL_STR, EQ_UUID_STR, IPV4_CONTAINED_BY, IPV4_CONTAINED_BY_OR_EQUAL,
                 IPV4_CONTAINS, IPV4_CONTAINS_OR_EQUAL, LPAD, MAKE_GEOHASH, MATCH, NETMASK, NOT_MATCH,
                 QUOTE_IDENT, REPLACE, RPAD, SPLIT_PART, SUB_TIMESTAMP_LONG, TIMESTAMP_FLOOR_FROM,
                 TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC, TO_CHAR_BINARY, TO_DATE, TO_LONG128,
                 TO_LONG256, TO_PG_DATE, TO_STR, TO_TIMESTAMP, TO_TIMEZONE, TO_UTC, TO_UUID, WITHIN_BOX,
                 WITHIN_GEOHASH, WITHIN_RADIUS -> true;
            case CAST -> {
                if (call.getArgumentCount() == 0) {
                    yield true;
                }
                final int srcType = call.argumentAt(0).getDataType();
                final int dstType = call.getDataType();
                if (ColumnType.isDecimal(dstType)) {
                    yield !BatchFallibility.isExactDecimal(call);
                }
                if (ColumnType.isVarcharOrString(dstType)
                        && (ColumnType.isVarcharOrString(srcType) || ColumnType.isSymbol(srcType))) {
                    yield false;
                }
                yield !BatchFallibility.convertsWithoutFailure(srcType);
            }
            case SUBSTRING -> call.getArgumentCount() >= 3
                    && !(call.argumentAt(2) instanceof ConstantExpression c && !c.isNull() && c.getLongValue() >= 0);
            case LIKE, ILIKE, GLOB -> call.getArgumentCount() < 2 || !(call.argumentAt(1) instanceof ConstantExpression);
            case DATE_TRUNC, TIMESTAMP_FLOOR, TIMESTAMP_CEIL, EXTRACT ->
                    call.getArgumentCount() < 1 || !(call.argumentAt(0) instanceof ConstantExpression);
            case CASE, SWITCH, COALESCE ->
                    ColumnType.isDecimal(call.getDataType()) && !BatchFallibility.isExactDecimal(call);
            default -> false;
        };
        if (opFallible) {
            return true;
        }
        if (op == ScalarLowering.Operation.CAST || BatchFallibility.isExactDecimal(call)) {
            return false;
        }
        final int resultType = call.getDataType();
        final boolean isChoice = op == ScalarLowering.Operation.CASE
                || op == ScalarLowering.Operation.SWITCH
                || op == ScalarLowering.Operation.COALESCE
                || op == ScalarLowering.Operation.NULLIF
                || op == ScalarLowering.Operation.GREATEST
                || op == ScalarLowering.Operation.LEAST;
        boolean hasCoarseTime = false;
        boolean hasNanoTime = ColumnType.isTimestampNano(resultType);
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            final int argType = arg.getDataType();
            if (Fallibility.isCoarseTime(argType)) {
                hasCoarseTime = true;
            }
            if (ColumnType.isTimestampNano(argType)) {
                hasNanoTime = true;
            }
            if (BatchFallibility.convertsWithoutFailure(argType) || BatchFallibility.readsWithoutConversion(call, i)) {
                continue;
            }
            if (isChoice && (argType == resultType
                    || ColumnType.isVarcharOrString(resultType) && ColumnType.isVarcharOrString(argType))) {
                continue;
            }
            return true;
        }
        return hasCoarseTime && hasNanoTime;
    }

    private static boolean isCheapCastPrimitive(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT,
                 ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.DATE,
                 ColumnType.TIMESTAMP -> true;
            default -> false;
        };
    }

    /**
     * Returns true when native lowering depends on the enclosing AST node or lowers the call directly to a constant:
     * <ul>
     *     <li>{@code NativeTimeLowering.in()} lowers TODAY, TOMORROW, and YESTERDAY at the precision of the left-hand
     *     timestamp or date key, so hoisting them as standalone microsecond interval columns truncates nanosecond day
     *     boundaries.</li>
     *     <li>{@code FOLDED} calls lower directly to constants and may be inspected structurally by parent lowerings.</li>
     *     <li>Simplifiable 3-arg STRING {@code SUBSTRING} calls ({@code start + len < 1} in wrapping 32-bit int math)
     *     return NULL text but length 0 via {@code NativeExpressionLowering.lowerLength} ({@code SUBSTRING_LENGTH}),
     *     whereas hoisting them forces {@code LENGTH_STR(NULL) = -1}.</li>
     * </ul>
     */
    private static boolean isContextSensitive(FunctionExpression call) {
        final ScalarLowering.Operation op = call.getOverload().getScalarLowering();
        if (op == ScalarLowering.Operation.TODAY
                || op == ScalarLowering.Operation.TOMORROW
                || op == ScalarLowering.Operation.YESTERDAY
                || op == ScalarLowering.Operation.FOLDED) {
            return true;
        }
        return op == ScalarLowering.Operation.SUBSTRING
                && call.getDataType() == ColumnType.STRING
                && call.getArgumentCount() == 3
                && call.argumentAt(1) instanceof ConstantExpression start
                && call.argumentAt(2) instanceof ConstantExpression len
                && !start.isNull()
                && !len.isNull()
                && isIntOrNarrower(start.getDataType())
                && isIntOrNarrower(len.getDataType())
                && start.getInt() + len.getInt() < 1;
    }

    private static boolean isIntOrNarrower(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT -> true;
            default -> false;
        };
    }

    private static boolean isGroupingCall(FunctionExpression call) {
        return baseAggregateOverload(call).getAggregateLowering() == AggregateLowering.Family.GROUPING;
    }

    private static boolean isGuardedArgument(FunctionExpression call, int argIndex) {
        final ScalarLowering.Operation op = call.getOverload().getScalarLowering();
        if (op == null) {
            return true;
        }
        return switch (op) {
            case AND, OR, CASE, SWITCH, COALESCE, NULLIF, ARRAY_SUBSCRIPT, ARRAY_SHIFT,
                 ARRAY_SCALAR_DOT_PRODUCT, L2PRICE_ARRAY -> argIndex > 0;
            case SUBSTRING -> call.getArgumentCount() == 3 && argIndex > 0;
            case ARRAY_ADD, ARRAY_SUB, ARRAY_MUL, ARRAY_DIV -> {
                if (call.getArgumentCount() != 2) {
                    yield true;
                }
                final boolean leftArray = ColumnType.isArray(call.argumentAt(0).getDataType());
                final boolean rightArray = ColumnType.isArray(call.argumentAt(1).getDataType());
                yield leftArray != rightArray && ((argIndex == 0 && !leftArray) || (argIndex == 1 && !rightArray));
            }
            default -> false;
        };
    }

    private static boolean isHoistableType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.UNDEFINED, ColumnType.NULL, ColumnType.CURSOR, ColumnType.VAR_ARG,
                 ColumnType.RECORD, ColumnType.GEOHASH, ColumnType.PARAMETER, ColumnType.ARRAY_STRING -> false;
            default -> true;
        };
    }

    private static boolean isSortPayloadCandidate(SortPlan sort, ProjectPlan project, boolean hasEnclosingLimit) {
        if (sort.getColumnIds().size() == 0
                || !LogicalPlans.isComputedProjection(project)
                || project.hasUpdateConversions()) {
            return false;
        }
        LogicalPlan rows = project.getChild();
        while (rows instanceof FilterPlan) {
            rows = rows.inputAt(0);
        }
        final boolean isDirectSource = rows instanceof ScanPlan || rows instanceof FunctionSourcePlan;
        if (!isDirectSource && !hasEnclosingLimit) {
            return false;
        }
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        final IntList sortCols = sort.getColumnIds();
        for (int i = 0, n = sortCols.size(); i < n; i++) {
            final int index = output.getColumnIndexById(sortCols.getQuick(i));
            if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column)) {
                return false;
            }
            final int inputIndex = input.getColumnIndexById(column.getColumnId());
            if (inputIndex < 0 || input.getColumnType(inputIndex) != output.getColumnType(index)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isTrivialColumnCast(FunctionExpression call) {
        if (!call.isCast() || call.getArgumentCount() == 0 || !(call.argumentAt(0) instanceof ColumnExpression)) {
            return false;
        }
        final int src = call.argumentAt(0).getDataType();
        final int dst = call.getDataType();
        return isCheapCastPrimitive(src) && (isCheapCastPrimitive(dst) || ColumnType.isDecimal(dst));
    }

    private static long pack(int vn, int flags) {
        return ((long) vn << 32) | (flags & 0xFFFF_FFFFL);
    }

    private static boolean qualifies(int total, int uncond) {
        return total >= 2 && uncond >= 1;
    }

    private static int smear(int hash) {
        int h = hash;
        h ^= h >>> 16;
        h *= 0x7feb352d;
        h ^= h >>> 15;
        return h;
    }

    private ProjectPlan buildCseProject(LogicalPlan child, int position, int extraRequiredColumnId) {
        final OutputSchema input = child.getOutput();
        final ProjectPlan cse = projects.next().of(child, position).markCse();
        final OutputSchema cseOutput = cse.getOutput();
        final ObjList<BoundExpression> cseExprs = cse.getExpressions();

        // Pass through every input column still needed by the parent, preserving original column IDs
        // and the designated timestamp so downstream TimeOrder / SampleBy stay valid.
        final int tsIndex = input.getTimestampIndex();
        int newTsIndex = -1;
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            final int id = input.getColumnId(i);
            if (neededIds.contains(id) || i == tsIndex || id == extraRequiredColumnId) {
                if (i == tsIndex) {
                    newTsIndex = cseOutput.getColumnCount();
                }
                cseExprs.add(context.columnAt(input, i, position));
                cseOutput.addColumnFrom(input, i);
            }
        }
        cseOutput.setTimestampIndex(newTsIndex);

        takenNames.of(cseOutput);
        try {
            final BoundExpressionRewriter exprRewriter = context.getRewriter();
            for (int id = 0, n = exprs.size(); id < n; id++) {
                if (hoistedColumnIndex.getQuick(id) == 1) {
                    final BoundExpression expr = exprs.getQuick(id);
                    final int colIdx = cseOutput.getColumnCount();
                    hoistedColumnIndex.setQuick(id, colIdx);
                    // Copy the AST so no node is ever shared across sibling hoisted expressions.
                    cseExprs.add(exprRewriter.copy(expr));
                    cseOutput.add(
                            context.newColumnId(),
                            takenNames.take(COLUMN_NAME, characterStore),
                            expr.getDataType(),
                            false
                    );
                } else {
                    hoistedColumnIndex.setQuick(id, NONE);
                }
            }
        } finally {
            takenNames.clear();
        }
        return cse;
    }

    /**
     * Collects input columns still referenced outside hoisted subtrees, then builds the child CSE
     * {@link ProjectPlan}.
     */
    private ProjectPlan buildCseProjectFromUnrewritten(
            LogicalPlan child,
            @Nullable GroupingPlan grouping,
            @Nullable ProjectPlan project
    ) {
        neededIds.clear();
        int extraId = NONE;
        final int position;
        if (grouping != null) {
            position = grouping.getPosition();
            extraId = grouping.getTimestampColumnId();
            final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
            final int bucketKey = grouping.getBucketKeyIndex();
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (i == bucketKey) {
                    keys.getQuick(i).walk(neededIdCollector);
                } else {
                    collectSurvivingColumnIds(keys.getQuick(i));
                }
            }
            final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                final FunctionExpression agg = aggregates.getQuick(i);
                if (isGroupingCall(agg)) {
                    agg.walk(neededIdCollector);
                } else {
                    for (int j = 0, m = agg.getArgumentCount(); j < m; j++) {
                        collectSurvivingColumnIds(agg.argumentAt(j));
                    }
                }
            }
        } else {
            assert project != null;
            position = project.getPosition();
            final ObjList<BoundExpression> expressions = project.getExpressions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                collectSurvivingColumnIds(expressions.getQuick(i));
            }
        }
        return buildCseProject(child, position, extraId);
    }

    private long collect(BoundExpression expression, boolean isUnconditional) {
        if (expression instanceof FunctionExpression call) {
            return collectCall(call, isUnconditional);
        }
        if (expression.hasFoldedSubqueries()) {
            return switch (expression) {
                case ColumnExpression column -> pack(NONE, WALK_READS_COLUMN | (column.isCast() ? WALK_FALLIBLE : 0));
                default -> pack(NONE, 0);
            };
        }
        return switch (expression) {
            case ColumnExpression column -> {
                final int flags = WALK_ELIGIBLE | WALK_READS_COLUMN | (column.isCast() ? WALK_FALLIBLE : 0);
                final int hash = 31 * column.getDataType() + 2 * column.getColumnId() + (column.isCast() ? 1 : 0);
                yield pack(internLeaf(column, hash), flags);
            }
            case ConstantExpression constant -> {
                if (constant.getAdministrativeFact() != null) {
                    yield pack(NONE, 0);
                }
                final int hash = 31 * constant.getDataType() + constant.valueHash();
                yield pack(internLeaf(constant, hash), WALK_ELIGIBLE);
            }
            case BindVariableExpression variable -> {
                final int nameHash = variable.getName() == null ? 0 : Chars.hashCode(variable.getName());
                final int hash = 31 * variable.getDataType() + nameHash;
                yield pack(internLeaf(variable, hash), WALK_ELIGIBLE);
            }
            case TypeExpression typeExpr -> pack(internLeaf(typeExpr, 31 * typeExpr.getDataType()), WALK_ELIGIBLE);
            case CursorExpression _, OuterColumnExpression _, FunctionExpression _ -> pack(NONE, 0);
        };
    }

    private long collectCall(FunctionExpression call, boolean isUnconditional) {
        final FunctionFactoryDescriptor overload = call.getOverload();
        final FunctionFactory factory = overload.getFactory();
        boolean eligible = !call.hasFoldedSubqueries()
                && call.getAdministrativeFact() == null
                && !call.isProjectedOffset()
                && !factory.isGroupBy()
                && !factory.isWindow()
                && !call.isVolatile()
                && LogicalPlans.isStableWithinExecution(call)
                && (factory.getExecutionRequirements() & SqlExecutionRequirements.REQUIRES_LIVE_WAL_PROGRESS) == 0
                && !(overload.getImplementation() instanceof HostFunctionFactory host && !host.canReadAhead());

        boolean readsColumn = false;
        boolean argsMayFail = false;

        int argHash = System.identityHashCode(overload);
        argHash = 31 * argHash + call.getFunctionFlags();
        argHash = 31 * argHash + (call.isProjectedOffset() ? 1 : 0);
        argHash = 31 * argHash + (call.isSetOperation() ? 1 : 0);

        final int argCount = call.getArgumentCount();
        final int argBase = argVnStack.size();
        for (int i = 0; i < argCount; i++) {
            final boolean argUncond = isUnconditional && !isGuardedArgument(call, i);
            final long child = collect(call.argumentAt(i), argUncond);
            final int childFlags = (int) child;
            final int childVn = (int) (child >>> 32);
            eligible &= (childFlags & WALK_ELIGIBLE) != 0 && childVn != NONE;
            readsColumn |= (childFlags & WALK_READS_COLUMN) != 0;
            argsMayFail |= (childFlags & WALK_FALLIBLE) != 0;
            argVnStack.add(childVn);
            if (childVn != NONE) {
                argHash = 31 * argHash + vnHashes.getQuick(childVn);
            }
        }

        final boolean selfMayFail = argsMayFail || isCallLocallyFallible(call);
        final int flags = (eligible ? WALK_ELIGIBLE : 0)
                | (readsColumn ? WALK_READS_COLUMN : 0)
                | (selfMayFail ? WALK_FALLIBLE : 0);
        int vn = NONE;
        if (eligible) {
            final int hash = 31 * call.getDataType() + argHash;
            vn = internCall(call, hash, argBase, argCount);
            if (readsColumn && !selfMayFail && !isTrivialColumnCast(call) && isHoistableType(call.getDataType()) && !isContextSensitive(call)) {
                final int candId = recordCandidate(vn, call, isUnconditional);
                putNodeCandidate(call, candId);
            }
        }
        argVnStack.setPos(argBase);
        return pack(vn, flags);
    }

    private void collectGrouping(GroupingPlan grouping) {
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        final int bucketKey = grouping.getBucketKeyIndex();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (i != bucketKey) {
                collect(keys.getQuick(i), true);
            }
        }
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression agg = aggregates.getQuick(i);
            if (isGroupingCall(agg)) {
                continue;
            }
            final int totalArgCount = agg.getArgumentCount();
            final int filterCount = aggregateFilterCount(agg);
            final int baseArgCount = totalArgCount - filterCount;
            final boolean hasFilter = filterCount > 0;
            // Filter conditions evaluate unconditionally; aggregate arguments are guarded by them.
            for (int j = baseArgCount; j < totalArgCount; j++) {
                collect(agg.argumentAt(j), true);
            }
            for (int j = 0; j < baseArgCount; j++) {
                collect(agg.argumentAt(j), !hasFilter);
            }
        }
    }

    private void collectProject(ProjectPlan project) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            collect(expressions.getQuick(i), true);
        }
    }

    private void collectSurvivingColumnIds(BoundExpression expression) {
        if (expression instanceof ColumnExpression column) {
            neededIds.add(column.getColumnId());
            return;
        }
        if (expression instanceof FunctionExpression call) {
            final int id = lookupCandidate(call);
            if (id != NONE && hoistedColumnIndex.getQuick(id) == 1) {
                return;
            }
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectSurvivingColumnIds(call.argumentAt(i));
            }
            return;
        }
        expression.walk(neededIdCollector);
    }

    private void countLive(BoundExpression expression, boolean isUnconditional) {
        if (!(expression instanceof FunctionExpression call)) {
            return;
        }
        final int id = lookupCandidate(call);
        if (id != NONE && (entryFlags.getQuick(id) & FLAG_HOISTABLE) != 0) {
            liveTotalCounts.setQuick(id, liveTotalCounts.getQuick(id) + 1);
            if (isUnconditional) {
                liveUncondCounts.setQuick(id, liveUncondCounts.getQuick(id) + 1);
            }
            // Stop descending: replacing this maximal subtree eliminates its descendant occurrences.
            return;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            countLive(call.argumentAt(i), isUnconditional && !isGuardedArgument(call, i));
        }
    }

    private void countLiveGrouping(GroupingPlan grouping) {
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        final int bucketKey = grouping.getBucketKeyIndex();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (i != bucketKey) {
                countLive(keys.getQuick(i), true);
            }
        }
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression agg = aggregates.getQuick(i);
            if (isGroupingCall(agg)) {
                continue;
            }
            final int totalArgCount = agg.getArgumentCount();
            final int filterCount = aggregateFilterCount(agg);
            final int baseArgCount = totalArgCount - filterCount;
            final boolean hasFilter = filterCount > 0;
            for (int j = baseArgCount; j < totalArgCount; j++) {
                countLive(agg.argumentAt(j), true);
            }
            for (int j = 0; j < baseArgCount; j++) {
                countLive(agg.argumentAt(j), !hasFilter);
            }
        }
    }

    private void countLiveProject(ProjectPlan project) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            countLive(expressions.getQuick(i), true);
        }
    }

    private LogicalPlan eliminateDepth(LogicalPlan plan, int depth) {
        if (depth >= MAX_DEPTH) {
            return plan;
        }
        if (plan instanceof ProjectPlan project) {
            return eliminateProject(project, depth);
        }
        if (plan instanceof GroupingPlan grouping) {
            return eliminateGrouping(grouping, depth);
        }
        return plan;
    }

    private LogicalPlan eliminateGrouping(GroupingPlan grouping, int depth) {
        if (grouping.getChild() instanceof HorizonJoinPlan) {
            return grouping;
        }
        if (grouping instanceof AggregatePlan aggregate && aggregate.hasGroupingSets()) {
            return grouping;
        }
        resetEntries();
        collectGrouping(grouping);
        if (!markHoistable()) {
            return grouping;
        }
        countLiveGrouping(grouping);
        if (!selectMaximal()) {
            return grouping;
        }

        final LogicalPlan child = grouping.getChild();
        final ProjectPlan cse = buildCseProjectFromUnrewritten(child, grouping, null);
        activeCseProject = cse;
        try {
            final BoundExpressionRewriter exprRewriter = context.getRewriter();
            final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
            final int bucketKey = grouping.getBucketKeyIndex();
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (i != bucketKey) {
                    keys.setQuick(i, exprRewriter.replaceCalls(keys.getQuick(i), replaceRule));
                }
            }
            final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                final FunctionExpression agg = aggregates.getQuick(i);
                if (isGroupingCall(agg)) {
                    continue;
                }
                boolean changed = false;
                arguments.clear();
                for (int j = 0, m = agg.getArgumentCount(); j < m; j++) {
                    final BoundExpression orig = agg.argumentAt(j);
                    final BoundExpression next = exprRewriter.replaceCalls(orig, replaceRule);
                    arguments.add(next);
                    changed |= next != orig;
                }
                if (changed) {
                    aggregates.setQuick(i, exprRewriter.overArguments(agg, arguments));
                }
                arguments.clear();
            }
        } finally {
            activeCseProject = null;
        }
        grouping.replaceInput(0, eliminateDepth(cse, depth + 1));
        return grouping;
    }

    private LogicalPlan eliminateProject(ProjectPlan project, int depth) {
        if (project.hasUpdateConversions()
                || project.getExpressions().size() == 0
                || LogicalPlans.isColumnProjection(project)
                || isSelfReferencing(project)) {
            return project;
        }
        resetEntries();
        collectProject(project);
        if (!markHoistable()) {
            return project;
        }
        countLiveProject(project);
        if (!selectMaximal()) {
            return project;
        }

        final ProjectPlan cse = buildCseProjectFromUnrewritten(project.getChild(), null, project);
        activeCseProject = cse;
        try {
            final BoundExpressionRewriter exprRewriter = context.getRewriter();
            final ObjList<BoundExpression> expressions = project.getExpressions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                expressions.setQuick(i, exprRewriter.replaceCalls(expressions.getQuick(i), replaceRule));
            }
        } finally {
            activeCseProject = null;
        }
        project.replaceInput(0, eliminateDepth(cse, depth + 1));
        return project;
    }

    private void ensureIdCapacity() {
        final int cap = idKeys.size();
        if (cap == 0) {
            idKeys.setPos(INITIAL_BUCKETS);
            idValues.setPos(INITIAL_BUCKETS);
            for (int i = 0; i < INITIAL_BUCKETS; i++) {
                idKeys.setQuick(i, null);
                idValues.setQuick(i, NONE);
            }
            return;
        }
        if ((idSize + 1) * 2 < cap) {
            return;
        }
        final int newCap = cap << 1;
        rehashIdKeys.clear();
        rehashIdValues.clear();
        for (int i = 0; i < cap; i++) {
            final BoundExpression key = idKeys.getQuick(i);
            if (key != null) {
                rehashIdKeys.add(key);
                rehashIdValues.add(idValues.getQuick(i));
            }
        }
        idKeys.setPos(newCap);
        idValues.setPos(newCap);
        for (int i = 0; i < newCap; i++) {
            idKeys.setQuick(i, null);
            idValues.setQuick(i, NONE);
        }
        final int mask = newCap - 1;
        for (int i = 0, n = rehashIdKeys.size(); i < n; i++) {
            final BoundExpression key = rehashIdKeys.getQuick(i);
            int slot = smear(System.identityHashCode(key)) & mask;
            while (idKeys.getQuick(slot) != null) {
                slot = (slot + 1) & mask;
            }
            idKeys.setQuick(slot, key);
            idValues.setQuick(slot, rehashIdValues.getQuick(i));
        }
        rehashIdKeys.clear();
        rehashIdValues.clear();
    }

    private void ensureVnBucketCapacity() {
        final int cap = vnBuckets.size();
        if (cap == 0) {
            vnBuckets.setPos(INITIAL_BUCKETS);
            for (int i = 0; i < INITIAL_BUCKETS; i++) {
                vnBuckets.setQuick(i, NONE);
            }
            return;
        }
        if ((vnExprs.size() + 1) * 2 < cap) {
            return;
        }
        final int newCap = cap << 1;
        vnBuckets.setPos(newCap);
        for (int i = 0; i < newCap; i++) {
            vnBuckets.setQuick(i, NONE);
        }
        final int mask = newCap - 1;
        for (int vn = 0, n = vnExprs.size(); vn < n; vn++) {
            int slot = smear(vnHashes.getQuick(vn)) & mask;
            while (vnBuckets.getQuick(slot) != NONE) {
                slot = (slot + 1) & mask;
            }
            vnBuckets.setQuick(slot, vn);
        }
    }

    private int internCall(FunctionExpression call, int hash, int argBase, int argCount) {
        ensureVnBucketCapacity();
        final int mask = vnBuckets.size() - 1;
        int slot = smear(hash) & mask;
        while (true) {
            final int vn = vnBuckets.getQuick(slot);
            if (vn == NONE) {
                final int newVn = vnExprs.size();
                vnExprs.add(call);
                vnHashes.add(hash);
                vnChildStarts.add(vnChildVns.size());
                vnChildCounts.add(argCount);
                for (int i = 0; i < argCount; i++) {
                    vnChildVns.add(argVnStack.getQuick(argBase + i));
                }
                vnCandidateIds.add(NONE);
                vnBuckets.setQuick(slot, newVn);
                return newVn;
            }
            if (vnHashes.getQuick(vn) == hash && sameInternedCall(vn, call, argBase, argCount)) {
                return vn;
            }
            slot = (slot + 1) & mask;
        }
    }

    private int internLeaf(BoundExpression leaf, int hash) {
        ensureVnBucketCapacity();
        final int mask = vnBuckets.size() - 1;
        int slot = smear(hash) & mask;
        while (true) {
            final int vn = vnBuckets.getQuick(slot);
            if (vn == NONE) {
                final int newVn = vnExprs.size();
                vnExprs.add(leaf);
                vnHashes.add(hash);
                vnChildStarts.add(0);
                vnChildCounts.add(0);
                vnCandidateIds.add(NONE);
                vnBuckets.setQuick(slot, newVn);
                return newVn;
            }
            if (vnHashes.getQuick(vn) == hash
                    && vnChildCounts.getQuick(vn) == 0
                    && LogicalPlans.isSameExpression(vnExprs.getQuick(vn), leaf)) {
                return vn;
            }
            slot = (slot + 1) & mask;
        }
    }

    private boolean isSelfReferencing(ProjectPlan project) {
        activeSelfOutput = project.getOutput();
        try {
            final ObjList<BoundExpression> expressions = project.getExpressions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                if (!expressions.getQuick(i).walk(selfRefCheck)) {
                    return true;
                }
            }
            return false;
        } finally {
            activeSelfOutput = null;
        }
    }

    private int lookupCandidate(FunctionExpression call) {
        final int cap = idKeys.size();
        if (cap == 0) {
            return NONE;
        }
        final int mask = cap - 1;
        int slot = smear(System.identityHashCode(call)) & mask;
        while (true) {
            final BoundExpression key = idKeys.getQuick(slot);
            if (key == null) {
                return NONE;
            }
            if (key == call) {
                return idValues.getQuick(slot);
            }
            slot = (slot + 1) & mask;
        }
    }

    private boolean markHoistable() {
        boolean any = false;
        for (int id = 0, n = exprs.size(); id < n; id++) {
            if (qualifies(totalCounts.getQuick(id), uncondCounts.getQuick(id))) {
                entryFlags.setQuick(id, entryFlags.getQuick(id) | FLAG_HOISTABLE);
                any = true;
            }
        }
        return any;
    }

    private void putNodeCandidate(FunctionExpression call, int candId) {
        ensureIdCapacity();
        final int mask = idKeys.size() - 1;
        int slot = smear(System.identityHashCode(call)) & mask;
        while (true) {
            final BoundExpression key = idKeys.getQuick(slot);
            if (key == null) {
                idKeys.setQuick(slot, call);
                idValues.setQuick(slot, candId);
                idSize++;
                return;
            }
            if (key == call) {
                idValues.setQuick(slot, candId);
                return;
            }
            slot = (slot + 1) & mask;
        }
    }

    private int recordCandidate(int vn, FunctionExpression call, boolean isUnconditional) {
        final int existing = vnCandidateIds.getQuick(vn);
        if (existing != NONE) {
            totalCounts.setQuick(existing, totalCounts.getQuick(existing) + 1);
            if (isUnconditional) {
                uncondCounts.setQuick(existing, uncondCounts.getQuick(existing) + 1);
            }
            return existing;
        }
        final int newId = exprs.size();
        exprs.add(call);
        totalCounts.add(1);
        uncondCounts.add(isUnconditional ? 1 : 0);
        liveTotalCounts.add(0);
        liveUncondCounts.add(0);
        entryFlags.add(0);
        hoistedColumnIndex.add(NONE);
        vnCandidateIds.setQuick(vn, newId);
        return newId;
    }

    private @Nullable BoundExpression replaceCall(FunctionExpression call) {
        final int id = lookupCandidate(call);
        if (id == NONE) {
            return null;
        }
        final int colIdx = hoistedColumnIndex.getQuick(id);
        if (colIdx < 0) {
            return null;
        }
        assert activeCseProject != null;
        return context.columnAt(activeCseProject.getOutput(), colIdx, call.getPosition());
    }

    private void resetEntries() {
        argVnStack.clear();
        exprs.clear();
        totalCounts.clear();
        uncondCounts.clear();
        liveTotalCounts.clear();
        liveUncondCounts.clear();
        entryFlags.clear();
        hoistedColumnIndex.clear();
        vnExprs.clear();
        vnHashes.clear();
        vnChildStarts.clear();
        vnChildCounts.clear();
        vnChildVns.clear();
        vnCandidateIds.clear();
        vnBuckets.clear();
        idKeys.clear();
        idValues.clear();
        rehashIdKeys.clear();
        rehashIdValues.clear();
        idSize = 0;
    }

    private LogicalPlan rewritePlan(LogicalPlan plan, boolean hasEnclosingLimit) throws SqlException {
        if (plan instanceof LimitPlan) {
            final LogicalPlan child = plan.inputAt(0);
            final LogicalPlan next = rewritePlan(child, true);
            if (next != child) {
                plan.replaceInput(0, next);
            }
            return plan;
        }
        if (plan instanceof SortPlan sort
                && sort.getChild() instanceof ProjectPlan payload
                && isSortPayloadCandidate(sort, payload, hasEnclosingLimit)) {
            // Preserve Top-K / scan-backed sortPayload deferral: do not factor CSE beneath the sort,
            // but still optimize below the deferred projection.
            final LogicalPlan grandChild = payload.getChild();
            final LogicalPlan next = rewritePlan(grandChild, false);
            if (next != grandChild) {
                payload.replaceInput(0, next);
            }
            return sort;
        }
        final boolean childHasLimit = hasEnclosingLimit
                && plan instanceof ProjectPlan project
                && LogicalPlans.isColumnProjection(project);
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            final LogicalPlan rewritten = rewritePlan(input, childHasLimit);
            if (rewritten != input) {
                plan.replaceInput(i, rewritten);
            }
        }
        return eliminateDepth(plan, 0);
    }

    private boolean sameInternedCall(int vn, FunctionExpression call, int argBase, int argCount) {
        if (vnChildCounts.getQuick(vn) != argCount) {
            return false;
        }
        final BoundExpression existing = vnExprs.getQuick(vn);
        if (!(existing instanceof FunctionExpression other)
                || call.getDataType() != other.getDataType()
                || !LogicalPlans.isSameFunction(call, other)
                || call.isProjectedOffset() != other.isProjectedOffset()) {
            return false;
        }
        final int start = vnChildStarts.getQuick(vn);
        for (int i = 0; i < argCount; i++) {
            if (vnChildVns.getQuick(start + i) != argVnStack.getQuick(argBase + i)) {
                return false;
            }
        }
        return true;
    }

    private boolean selectMaximal() {
        boolean any = false;
        for (int id = 0, n = exprs.size(); id < n; id++) {
            if ((entryFlags.getQuick(id) & FLAG_HOISTABLE) != 0
                    && qualifies(liveTotalCounts.getQuick(id), liveUncondCounts.getQuick(id))) {
                // Temporarily mark with 1; buildCseProject replaces with actual column index.
                hoistedColumnIndex.setQuick(id, 1);
                any = true;
            } else {
                hoistedColumnIndex.setQuick(id, NONE);
            }
        }
        return any;
    }
}
