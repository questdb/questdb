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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.agg.AggregateFilters;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.plan.BatchFallibility;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.IdentityHashMap;

/**
 * Decomposes mixed master+slave aggregates in a {@link WindowJoinPlan} into pure-slave aggregates
 * plus a post-join {@link ProjectPlan} computing the algebraic reconstruction, unlocking dense
 * range aggregation ({@code Adder::Ranges} with segment-tree blocks and sliding prefix sums in
 * the batch engine, and vectorized window-join execution in the legacy engine).
 * <p>
 * Applies depth-bounded recursive peel-one-layer rewrites (depth &lt;= 6):
 * <ul>
 *     <li>Rule 1: {@code FILTER (WHERE cond)} splitting top-level {@code AND} conjuncts into
 *         pure-master and pure-slave predicates, hoisting the master predicate out via {@code CASE}.</li>
 *     <li>Rule 2: {@code CASE WHEN l_pred THEN e1 [ELSE e2] END} and {@code CASE l_key WHEN c1 THEN e1 ... END}
 *         (up to 4 {@code WHEN} branches), guarding non-nullable fixed types under {@code ELSE NULL}.</li>
 *     <li>Rule 3: Additive {@code SUM} / {@code AVG} over {@code x + l}, {@code l + x}, {@code x - l},
 *         {@code l - x}, {@code -x} (for {@code INT}, {@code LONG}, {@code FLOAT}, {@code DOUBLE}).</li>
 *     <li>Rule 4: Multiplicative {@code SUM} / {@code AVG} over {@code x * l}, {@code l * x} and
 *         floating-point {@code x / l} (excluding integer division and {@code DECIMAL}), plus
 *         {@code COUNT} of null-propagating arithmetic over a pure-master operand.</li>
 *     <li>Rule 5: {@code MIN} / {@code MAX} over {@code x +/- l}, {@code l - x}, {@code -x},
 *         {@code x * l}, and floating-point {@code x / l}, using {@code atan2(0.0, l::DOUBLE) < 1.0}
 *         and {@code sign(l)} for exact floating-point sign checks and a finite guard so
 *         {@code +/-Infinity} yields {@code NULL}.</li>
 * </ul>
 * <p>
 * Like {@link SumNormalisation}, arithmetic Rules 3 and 4 assume non-overflowing integer operands
 * and finite IEEE-754 slave values: reassociating floating-point sums/averages may differ by a few
 * ULPs, and finite-vs-infinite cancellation ({@code +Inf - +Inf}) or wrapping integer overflow can
 * change order of evaluation. Users who require strict un-reassociated evaluation can disable the
 * pass via {@code cairo.sql.window.join.decompose.enabled=false}.
 * <p>
 * The pass rewrites each step all-or-nothing only when every aggregate becomes pure-slave and
 * dense-eligible, the step filter has no non-key residual conjunct, no later step references a
 * rewritten aggregate column, and every hoisted expression is non-volatile, non-observed,
 * subquery-free, and infallible.
 */
final class WindowJoinDecomposition implements OptimiserPass {
    private static final int MAX_CACHED_FILTERED_DESCRIPTORS = 64;
    private static final int MAX_CASE_BRANCHES = 4;
    private static final int MAX_DEPTH = 6;
    private static final int MAX_RECONSTRUCTED_NODES = 256;
    private static final ExpressionVisitor NO_SUBQUERY =
            expression -> expression instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final int READS_MASTER = 1;
    private static final int READS_OTHER = 4;
    private static final int READS_SLAVE = 2;

    private final CharacterStore characterStore;
    private final CairoConfiguration configuration;
    private final OptimiserContext context;
    private final IdentityHashMap<FunctionFactoryDescriptor, FunctionFactoryDescriptor> filteredDescriptors = new IdentityHashMap<>();
    private final ObjList<BoundExpression> filterConjuncts = new ObjList<>();
    private final ObjList<BoundExpression> masterFilterConjuncts = new ObjList<>();
    private final OutputSchema origOutput = new OutputSchema();
    private final PlanNodePools planNodes;
    // Per original output column index: reconstructed expression when rewritten, null when passed through.
    private final ObjList<BoundExpression> reconstructedByOutputIndex = new ObjList<>();
    private final IntHashSet rewrittenStepIds = new IntHashSet();
    private final ObjList<BoundExpression> scratchCaseArgs = new ObjList<>();
    private final ObjList<BoundExpression> slaveFilterConjuncts = new ObjList<>();
    private final ObjList<FunctionExpression> stagedAggregates = new ObjList<>();
    private final IntList stagedColumnIds = new IntList();
    private final OutputSchema stagedSchema = new OutputSchema();
    private final ObjList<BoundExpression> stepReconstructed = new ObjList<>();
    private final UniqueColumnNames takenNames;
    private final PlanRewriter windowJoins = this::rewriteNode;
    private final ExpressionVisitor rewrittenIdChecker = expression -> {
        if (expression instanceof ColumnExpression column && rewrittenStepIds.contains(column.getColumnId())) {
            hasReferencedRewrittenId = true;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    };

    private LogicalPlan currentMaster;
    private OutputSchema currentMasterScope;
    private LogicalPlan currentSlave;
    private OutputSchema currentSlaveOutput;
    private WindowJoinStep currentStep;
    private int currentStepIndex;
    private WindowJoinPlan currentWindowJoin;
    private boolean hasReferencedRewrittenId;
    private boolean hasRewrittenAny;
    private int maxStagedAggregates;

    WindowJoinDecomposition(
            CairoConfiguration configuration,
            OptimiserContext context,
            PlanNodePools planNodes,
            CharacterStore characterStore,
            UniqueColumnNames takenNames
    ) {
        this.configuration = configuration;
        this.context = context;
        this.planNodes = planNodes;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!configuration.isSqlWindowJoinDecomposeEnabled()) {
            return plan;
        }
        hasRewrittenAny = false;
        final LogicalPlan rewritten = plan.rewriteBottomUp(windowJoins);
        if (hasRewrittenAny) {
            SymbolTablePropagation.syncTree(rewritten, planNodes);
        }
        return rewritten;
    }

    @Override
    public void clear() {
        filterConjuncts.clear();
        masterFilterConjuncts.clear();
        origOutput.clearAndTrim();
        reconstructedByOutputIndex.clear();
        rewrittenStepIds.clear();
        scratchCaseArgs.clear();
        slaveFilterConjuncts.clear();
        stagedAggregates.clear();
        stagedColumnIds.clear();
        stagedSchema.clearAndTrim();
        stepReconstructed.clear();
        currentMaster = null;
        currentMasterScope = null;
        currentSlave = null;
        currentSlaveOutput = null;
        currentStep = null;
        currentStepIndex = -1;
        currentWindowJoin = null;
        hasReferencedRewrittenId = false;
        hasRewrittenAny = false;
        maxStagedAggregates = 0;
    }

    @Override
    public String getName() {
        return "window join decomposition";
    }

    private static int classifyReads(BoundExpression expression, OutputSchema masterScope, OutputSchema slaveOutput) {
        if (expression instanceof ColumnExpression column) {
            final int id = column.getColumnId();
            if (slaveOutput.getColumnIndexById(id) >= 0) {
                return READS_SLAVE;
            }
            if (masterScope.getColumnIndexById(id) >= 0) {
                return READS_MASTER;
            }
            return READS_OTHER;
        }
        if (expression instanceof FunctionExpression call) {
            int mask = 0;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                mask |= classifyReads(call.argumentAt(i), masterScope, slaveOutput);
                if ((mask & READS_OTHER) != 0) {
                    return mask;
                }
            }
            return mask;
        }
        if (expression instanceof CursorExpression || expression instanceof OuterColumnExpression) {
            return READS_OTHER;
        }
        return 0;
    }

    private static int countNodes(BoundExpression expr, int limit) {
        if (limit <= 0) {
            return 1;
        }
        int count = 1;
        if (expr instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                count += countNodes(call.argumentAt(i), limit - count);
                if (count > limit) {
                    return count;
                }
            }
        }
        return count;
    }

    private static @Nullable CharSequence familyName(AggregateLowering.Family family) {
        return switch (family) {
            case SUM -> "sum";
            case AVG -> "avg";
            case MIN -> "min";
            case MAX -> "max";
            case COUNT -> "count";
            default -> null;
        };
    }

    private static AggregateLowering.Family flipExtreme(AggregateLowering.Family family) {
        return family == AggregateLowering.Family.MIN ? AggregateLowering.Family.MAX : AggregateLowering.Family.MIN;
    }

    private static boolean hasComputedSymbol(FunctionExpression call, FunctionFactoryDescriptor baseOverload, int baseArgCount) {
        final AggregateLowering.Family family = baseOverload.getAggregateLowering();
        if (family == null) {
            return false;
        }
        final int kernelArgs = kernelArgCount(family, call, baseArgCount);
        final int sigCount = baseOverload.getSigArgCount();
        for (int i = 0; i < kernelArgs && i < baseArgCount && i < sigCount; i++) {
            final int argType = baseOverload.getArgTypeWithFlags(i);
            if (!FunctionFactoryDescriptor.isArray(argType)
                    && ColumnType.isSymbol(FunctionFactoryDescriptor.toTypeTag(argType))
                    && !(call.argumentAt(i) instanceof ColumnExpression column && !column.isCast())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isAllowedNumericOperand(int operandType, int opType) {
        return switch (opType) {
            case ColumnType.INT -> operandType == ColumnType.BYTE || operandType == ColumnType.SHORT || operandType == ColumnType.INT;
            case ColumnType.LONG -> operandType == ColumnType.BYTE || operandType == ColumnType.SHORT
                    || operandType == ColumnType.INT || operandType == ColumnType.LONG;
            case ColumnType.FLOAT -> operandType == ColumnType.BYTE || operandType == ColumnType.SHORT
                    || operandType == ColumnType.INT || operandType == ColumnType.LONG || operandType == ColumnType.FLOAT;
            case ColumnType.DOUBLE -> operandType == ColumnType.BYTE || operandType == ColumnType.SHORT
                    || operandType == ColumnType.INT || operandType == ColumnType.LONG
                    || operandType == ColumnType.FLOAT || operandType == ColumnType.DOUBLE;
            default -> false;
        };
    }

    private static boolean isCaseEligibleFamily(AggregateLowering.Family family) {
        return switch (family) {
            case APPROX_COUNT_DISTINCT, AVG, BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR, COUNT, COUNT_DISTINCT,
                 FIRST, FIRST_NOT_NULL, KSUM, LAST, LAST_NOT_NULL, MAX, MIN, MODE, NSUM,
                 STDDEV_POP, STDDEV_SAMP, STRING_AGG, STRING_DISTINCT_AGG, SUM, VAR_POP, VAR_SAMP -> true;
            default -> false;
        };
    }

    private static boolean isConstantNull(BoundExpression expr) {
        if (!(expr instanceof ConstantExpression constant)) {
            return false;
        }
        final int type = constant.getDataType();
        if (type == ColumnType.DOUBLE) {
            return Double.isNaN(constant.getDoubleValue());
        }
        if (type == ColumnType.FLOAT) {
            return Float.isNaN(constant.getFloatValue());
        }
        return constant.isNull();
    }

    private static boolean isFloatOrDouble(int type) {
        return type == ColumnType.FLOAT || type == ColumnType.DOUBLE;
    }

    private static boolean isNonNullInCount(int type) {
        final int tag = ColumnType.tagOf(type);
        return tag == ColumnType.BOOLEAN || tag == ColumnType.BYTE || tag == ColumnType.SHORT;
    }

    private static boolean isNumericArithmeticType(int type) {
        return type == ColumnType.INT || type == ColumnType.LONG || type == ColumnType.FLOAT || type == ColumnType.DOUBLE;
    }

    private static int sumResultType(int type) {
        return switch (type) {
            case ColumnType.FLOAT -> ColumnType.FLOAT;
            case ColumnType.DOUBLE -> ColumnType.DOUBLE;
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> ColumnType.LONG;
            default -> ColumnType.UNDEFINED;
        };
    }

    private static boolean isSameAggregate(FunctionExpression a, FunctionExpression b) {
        if (LogicalPlans.isSameExpression(a, b)) {
            return true;
        }
        if (a.getDataType() != b.getDataType()
                || a.getFunctionFlags() != b.getFunctionFlags()
                || a.getArgumentCount() != b.getArgumentCount()) {
            return false;
        }
        if (a.getOverload().getImplementation() instanceof FilteredAggregateFactory fa
                && b.getOverload().getImplementation() instanceof FilteredAggregateFactory fb
                && fa.getBase() == fb.getBase()) {
            for (int i = 0, n = a.getArgumentCount(); i < n; i++) {
                if (!LogicalPlans.isSameExpression(a.argumentAt(i), b.argumentAt(i))) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    private static boolean isSymbolAcceptingFamily(AggregateLowering.Family family) {
        return switch (family) {
            case APPROX_COUNT_DISTINCT, COUNT, COUNT_DISTINCT, FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL, MODE -> true;
            default -> false;
        };
    }

    private static boolean isWideningNumeric(int fromType, int toType) {
        if (fromType == toType) {
            return true;
        }
        return switch (toType) {
            case ColumnType.INT -> fromType == ColumnType.BYTE || fromType == ColumnType.SHORT;
            case ColumnType.LONG -> fromType == ColumnType.BYTE || fromType == ColumnType.SHORT || fromType == ColumnType.INT;
            case ColumnType.FLOAT -> fromType == ColumnType.BYTE || fromType == ColumnType.SHORT || fromType == ColumnType.INT;
            case ColumnType.DOUBLE -> fromType == ColumnType.BYTE || fromType == ColumnType.SHORT
                    || fromType == ColumnType.INT || fromType == ColumnType.LONG || fromType == ColumnType.FLOAT;
            default -> false;
        };
    }

    private static int kernelArgCount(AggregateLowering.Family family, FunctionExpression call, int baseArgCount) {
        return switch (family) {
            case COUNT_STAR, GROUPING -> 0;
            case GEOMEAN -> baseArgCount > 0 && (call.argumentAt(0).getFunctionFlags() & BoundExpression.CONSTANT) != 0 ? 0 : 1;
            case ARG_MAX, ARG_MIN, CORR, COVAR_POP, COVAR_SAMP, REGR_INTERCEPT, REGR_R2, REGR_SLOPE, TWAP, VWAP,
                 WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ, WEIGHTED_STDDEV_REL -> 2;
            case HAVERSINE_DIST_DEG -> 3;
            default -> 1;
        };
    }

    private static boolean hasSubquery(@Nullable BoundExpression expression) {
        return expression != null && !expression.walk(NO_SUBQUERY);
    }

    private static FunctionFactoryDescriptor unwrapBaseOverload(FunctionExpression call) {
        FunctionFactoryDescriptor overload = call.getOverload();
        while (overload.getImplementation() instanceof FilteredAggregateFactory filter) {
            overload = filter.getBase();
        }
        return overload;
    }

    private static int filterLayerCount(FunctionExpression call) {
        int count = 0;
        FunctionFactoryDescriptor overload = call.getOverload();
        while (overload.getImplementation() instanceof FilteredAggregateFactory filter) {
            overload = filter.getBase();
            count++;
        }
        return count;
    }

    private @Nullable BoundExpression bindAdditiveAvg(
            ScalarLowering.Operation op,
            BoundExpression x,
            BoundExpression l,
            boolean isSlaveOnLeft,
            @Nullable BoundExpression slaveFilter,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeMaster(l)) {
            return null;
        }
        final BoundExpression inner = decomposeAvg(x, slaveFilter, pos, depth + 1, isUnderConditional);
        if (inner == null) {
            return null;
        }
        final BoundExpression masterVal = castIfNeeded(context.getRewriter().copy(l), ColumnType.DOUBLE, pos, stagedSchema);
        if (masterVal == null) {
            return null;
        }
        final boolean isSub = op == ScalarLowering.Operation.SUB_INT || op == ScalarLowering.Operation.SUB_LONG
                || op == ScalarLowering.Operation.SUB_FLOAT || op == ScalarLowering.Operation.SUB_DOUBLE;
        final String opName = isSub ? "-" : "+";
        final BoundExpression leftArg = isSlaveOnLeft ? inner : masterVal;
        final BoundExpression rightArg = isSlaveOnLeft ? masterVal : inner;
        return bindBinary(opName, pos, leftArg, rightArg, ColumnType.DOUBLE);
    }

    private @Nullable BoundExpression bindAdditiveMinMax(
            AggregateLowering.Family family,
            ScalarLowering.Operation op,
            int opType,
            BoundExpression x,
            BoundExpression l,
            boolean isSlaveOnLeft,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeMaster(l)) {
            return null;
        }
        final boolean isSub = op == ScalarLowering.Operation.SUB_INT || op == ScalarLowering.Operation.SUB_LONG
                || op == ScalarLowering.Operation.SUB_FLOAT || op == ScalarLowering.Operation.SUB_DOUBLE;
        final AggregateLowering.Family innerFamily = (isSub && !isSlaveOnLeft) ? flipExtreme(family) : family;
        final BoundExpression inner = decomposeMinMax(innerFamily, x, slaveFilter, pos, depth + 1, isUnderConditional);
        if (inner == null) {
            return null;
        }
        final BoundExpression castedInner = castIfNeeded(inner, opType, pos, stagedSchema);
        final BoundExpression castedMaster = castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema);
        if (castedInner == null || castedMaster == null) {
            return null;
        }
        final String opName = isSub ? "-" : "+";
        final BoundExpression combined = bindBinary(opName, pos, isSlaveOnLeft ? castedInner : castedMaster,
                isSlaveOnLeft ? castedMaster : castedInner, opType);
        if (combined == null) {
            return null;
        }
        final BoundExpression guarded = bindFloatFiniteGuard(combined, opType, pos);
        return guarded != null ? castIfNeeded(guarded, targetType, pos, stagedSchema) : null;
    }

    private @Nullable BoundExpression bindAdditiveSum(
            ScalarLowering.Operation op,
            int opType,
            BoundExpression x,
            BoundExpression l,
            boolean isSlaveOnLeft,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeMaster(l)) {
            return null;
        }
        final int sumType = sumResultType(opType);
        if (sumType != targetType) {
            return null;
        }
        final BoundExpression innerSum = decomposeSum(x, slaveFilter, sumType, pos, depth + 1, isUnderConditional);
        if (innerSum == null) {
            return null;
        }
        final BoundExpression innerCount = decomposeCount(x, slaveFilter, pos, depth + 1, isUnderConditional);
        if (innerCount == null) {
            return null;
        }
        final BoundExpression castedSum = castIfNeeded(innerSum, sumType, pos, stagedSchema);
        final BoundExpression castedMaster = castIfNeeded(context.getRewriter().copy(l), sumType, pos, stagedSchema);
        final BoundExpression castedCount = castIfNeeded(innerCount, sumType, pos, stagedSchema);
        if (castedSum == null || castedMaster == null || castedCount == null) {
            return null;
        }
        final BoundExpression scaled = bindBinary("*", pos, castedMaster, castedCount, sumType);
        if (scaled == null) {
            return null;
        }
        final boolean isSub = op == ScalarLowering.Operation.SUB_INT || op == ScalarLowering.Operation.SUB_LONG
                || op == ScalarLowering.Operation.SUB_FLOAT || op == ScalarLowering.Operation.SUB_DOUBLE;
        final String opName = isSub ? "-" : "+";
        return bindBinary(opName, pos, isSlaveOnLeft ? castedSum : scaled, isSlaveOnLeft ? scaled : castedSum, sumType);
    }

    private @Nullable BoundExpression bindBinary(
            CharSequence opName,
            int pos,
            BoundExpression left,
            BoundExpression right,
            int expectedType
    ) throws SqlException {
        final BoundExpression call = context.bindCall(opName, pos, left, right, stagedSchema);
        return call != null && call.getDataType() == expectedType ? call : null;
    }

    private @Nullable BoundExpression bindCase2(int pos, BoundExpression pred, BoundExpression thenExpr, int expectedType) throws SqlException {
        final ObjList<BoundExpression> callArgs = context.getCallArguments();
        final int base = callArgs.size();
        final BoundExpression result;
        try {
            callArgs.add(pred);
            callArgs.add(thenExpr);
            result = context.bindCall("case", pos, base, stagedSchema);
        } finally {
            callArgs.set(base, callArgs.size(), null);
            callArgs.setPos(base);
        }
        return finishConditionalResult(result, expectedType, pos);
    }

    private @Nullable BoundExpression bindCase3(
            int pos,
            BoundExpression pred,
            BoundExpression thenExpr,
            BoundExpression elseExpr,
            int expectedType
    ) throws SqlException {
        final ObjList<BoundExpression> callArgs = context.getCallArguments();
        final int base = callArgs.size();
        final BoundExpression result;
        try {
            callArgs.add(pred);
            callArgs.add(thenExpr);
            callArgs.add(elseExpr);
            result = context.bindCall("case", pos, base, stagedSchema);
        } finally {
            callArgs.set(base, callArgs.size(), null);
            callArgs.setPos(base);
        }
        return finishConditionalResult(result, expectedType, pos);
    }

    private @Nullable BoundExpression bindConditionalFromScratch(CharSequence name, int pos, int scratchBase, int expectedType) throws SqlException {
        final ObjList<BoundExpression> callArgs = context.getCallArguments();
        final int callBase = callArgs.size();
        final BoundExpression result;
        try {
            for (int i = scratchBase, n = scratchCaseArgs.size(); i < n; i++) {
                callArgs.add(scratchCaseArgs.getQuick(i));
            }
            result = context.bindCall(name, pos, callBase, stagedSchema);
        } finally {
            callArgs.set(callBase, callArgs.size(), null);
            callArgs.setPos(callBase);
        }
        return finishConditionalResult(result, expectedType, pos);
    }

    private @Nullable BoundExpression bindEmptyValue(FunctionFactory.EmptyGroupValue emptyVal, int targetType, int pos) throws SqlException {
        return switch (emptyVal) {
            case NULL -> planNodes.constants.next().ofNullOfType(targetType, pos);
            case ZERO, TRUE -> context.bindEmptyGroupValue(emptyVal, targetType, pos, stagedSchema);
        };
    }

    private @Nullable BoundExpression bindFloatFiniteGuard(BoundExpression expr, int type, int pos) throws SqlException {
        if (type == ColumnType.DOUBLE) {
            return bindBinary("/", pos, expr, planNodes.constants.next().ofDouble(1.0, pos), ColumnType.DOUBLE);
        }
        if (type == ColumnType.FLOAT) {
            return bindBinary("/", pos, expr, planNodes.constants.next().ofFloat(1.0f, pos), ColumnType.FLOAT);
        }
        return expr;
    }

    private @Nullable BoundExpression bindIsNotNull(BoundExpression expr, int pos) throws SqlException {
        final int type = expr.getDataType();
        if (isNonNullInCount(type)) {
            return planNodes.constants.next().ofBoolean(true, pos);
        }
        if (type == ColumnType.BINARY || type == ColumnType.LONG128 || ColumnType.isArray(type)) {
            return null;
        }
        // CountDouble / CountFloat treat +/-Infinity as NULL (Numbers.isFinite); apply the finite guard
        // so +/-Infinity evaluates to NaN before comparing != NULL.
        final BoundExpression checked = isFloatOrDouble(type) ? bindFloatFiniteGuard(expr, type, pos) : expr;
        if (checked == null) {
            return null;
        }
        final BoundExpression nullLit = planNodes.constants.next().ofNull(pos).markLiteral();
        final BoundExpression pred = context.bindCall("!=", pos, checked, nullLit, stagedSchema);
        return pred != null && pred.getDataType() == ColumnType.BOOLEAN ? pred : null;
    }

    private @Nullable BoundExpression bindMultiplicativeOrDivAvg(
            boolean isDiv,
            BoundExpression x,
            BoundExpression l,
            @Nullable BoundExpression slaveFilter,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeMaster(l)) {
            return null;
        }
        final BoundExpression inner = decomposeAvg(x, slaveFilter, pos, depth + 1, isUnderConditional);
        if (inner == null) {
            return null;
        }
        final BoundExpression masterVal = castIfNeeded(context.getRewriter().copy(l), ColumnType.DOUBLE, pos, stagedSchema);
        if (masterVal == null) {
            return null;
        }
        return bindBinary(isDiv ? "/" : "*", pos, inner, masterVal, ColumnType.DOUBLE);
    }

    private @Nullable BoundExpression bindMultiplicativeOrDivMinMax(
            AggregateLowering.Family family,
            boolean isDiv,
            int opType,
            BoundExpression x,
            BoundExpression l,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeMaster(l)) {
            return null;
        }
        final String opName = isDiv ? "/" : "*";
        final boolean isFloat = isFloatOrDouble(opType);

        // Constant-sign fast path: avoids dual MIN+MAX emission when l is a known finite non-zero constant.
        if (l instanceof ConstantExpression constant) {
            if (isConstantNull(constant)) {
                return planNodes.constants.next().ofNullOfType(targetType, pos);
            }
            if (isFloat) {
                final double dv = constant.getDouble();
                if (Numbers.isFinite(dv) && dv != 0.0) {
                    final AggregateLowering.Family chosen = dv > 0.0 ? family : flipExtreme(family);
                    final BoundExpression inner = decomposeMinMax(chosen, x, slaveFilter, pos, depth + 1, isUnderConditional);
                    if (inner == null) {
                        return null;
                    }
                    final BoundExpression castedInner = castIfNeeded(inner, opType, pos, stagedSchema);
                    final BoundExpression castedMaster = castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema);
                    if (castedInner == null || castedMaster == null) {
                        return null;
                    }
                    final BoundExpression combined = bindBinary(opName, pos, castedInner, castedMaster, opType);
                    if (combined == null) {
                        return null;
                    }
                    final BoundExpression guarded = isDiv ? combined : bindFloatFiniteGuard(combined, opType, pos);
                    return guarded != null ? castIfNeeded(guarded, targetType, pos, stagedSchema) : null;
                }
            } else {
                final long lv = constant.getLong();
                if (lv != 0L) {
                    final AggregateLowering.Family chosen = lv > 0L ? family : flipExtreme(family);
                    final BoundExpression inner = decomposeMinMax(chosen, x, slaveFilter, pos, depth + 1, isUnderConditional);
                    if (inner == null) {
                        return null;
                    }
                    final BoundExpression castedInner = castIfNeeded(inner, opType, pos, stagedSchema);
                    final BoundExpression castedMaster = castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema);
                    if (castedInner == null || castedMaster == null) {
                        return null;
                    }
                    final BoundExpression combined = bindBinary(opName, pos, castedInner, castedMaster, opType);
                    return combined != null ? castIfNeeded(combined, targetType, pos, stagedSchema) : null;
                }
            }
        }

        final int masterLimit = MAX_RECONSTRUCTED_NODES / 4;
        if (countNodes(l, masterLimit) > masterLimit) {
            return null;
        }
        final BoundExpression sameInner = decomposeMinMax(family, x, slaveFilter, pos, depth + 1, isUnderConditional);
        if (sameInner == null) {
            return null;
        }
        final int sameNodes = countNodes(sameInner, MAX_RECONSTRUCTED_NODES);
        if (sameNodes > MAX_RECONSTRUCTED_NODES) {
            return null;
        }
        final BoundExpression flippedInner = decomposeMinMax(flipExtreme(family), x, slaveFilter, pos, depth + 1, isUnderConditional);
        if (flippedInner == null
                || sameNodes + countNodes(flippedInner, MAX_RECONSTRUCTED_NODES - sameNodes) > MAX_RECONSTRUCTED_NODES) {
            return null;
        }
        final BoundExpression castedSame = castIfNeeded(sameInner, opType, pos, stagedSchema);
        final BoundExpression castedFlipped = castIfNeeded(flippedInner, opType, pos, stagedSchema);
        final BoundExpression masterA = castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema);
        final BoundExpression masterB = castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema);
        if (castedSame == null || castedFlipped == null || masterA == null || masterB == null) {
            return null;
        }
        final BoundExpression posBranch = bindBinary(opName, pos, castedSame, masterA, opType);
        final BoundExpression negBranch = bindBinary(opName, pos, castedFlipped, masterB, opType);
        if (posBranch == null || negBranch == null) {
            return null;
        }

        final ObjList<BoundExpression> caseArgs = context.getCallArguments();
        final int base = caseArgs.size();
        final BoundExpression caseExpr;
        try {
            if (isDiv) {
                // Float/double division: use sign(l) > 0.0 / sign(l) < 0.0 so DOUBLE_TOLERANCE (1e-10)
                // never misclassifies tiny non-zero values, and l == 0 / l IS NULL yields NULL.
                final BoundExpression signPos = bindSign(castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema), pos);
                final BoundExpression signNeg = bindSign(castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema), pos);
                if (signPos == null || signNeg == null) {
                    return null;
                }
                final BoundExpression gtZero = bindBinary(">", pos, signPos, planNodes.constants.next().ofDouble(0.0, pos), ColumnType.BOOLEAN);
                final BoundExpression ltZero = bindBinary("<", pos, signNeg, planNodes.constants.next().ofDouble(0.0, pos), ColumnType.BOOLEAN);
                if (gtZero == null || ltZero == null) {
                    return null;
                }
                caseArgs.add(gtZero);
                caseArgs.add(posBranch);
                caseArgs.add(ltZero);
                caseArgs.add(negBranch);
                caseExpr = context.bindCall("case", pos, base, stagedSchema);
            } else {
                final BoundExpression cond;
                if (isFloat) {
                    // Use atan2(0.0, l::DOUBLE) < 1.0: returns 0.0 (TRUE) when the IEEE-754 sign bit of l is 0
                    // (l > 0, +0.0, +Inf), PI (FALSE) when the sign bit is 1 (l < 0, -0.0, -Inf), and NaN (FALSE)
                    // for NaN. Immune to DOUBLE_TOLERANCE (1e-10) AND preserves exact -0.0 vs +0.0 ordering.
                    final BoundExpression asDouble = castIfNeeded(context.getRewriter().copy(l), ColumnType.DOUBLE, pos, stagedSchema);
                    if (asDouble == null) {
                        return null;
                    }
                    final BoundExpression atan2 = bindBinary("atan2", pos, planNodes.constants.next().ofDouble(0.0, pos), asDouble, ColumnType.DOUBLE);
                    if (atan2 == null) {
                        return null;
                    }
                    cond = bindBinary("<", pos, atan2, planNodes.constants.next().ofDouble(1.0, pos), ColumnType.BOOLEAN);
                } else {
                    final BoundExpression masterCond = castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema);
                    if (masterCond == null) {
                        return null;
                    }
                    final ConstantExpression zero = opType == ColumnType.LONG
                            ? planNodes.constants.next().ofLong(0L, pos)
                            : planNodes.constants.next().ofInt(0, pos);
                    cond = bindBinary(">=", pos, masterCond, zero, ColumnType.BOOLEAN);
                }
                if (cond == null) {
                    return null;
                }
                caseArgs.add(cond);
                caseArgs.add(posBranch);
                caseArgs.add(negBranch);
                caseExpr = context.bindCall("case", pos, base, stagedSchema);
            }
        } finally {
            caseArgs.set(base, caseArgs.size(), null);
            caseArgs.setPos(base);
        }
        final BoundExpression finished = finishConditionalResult(caseExpr, opType, pos);
        if (finished == null) {
            return null;
        }
        final BoundExpression guarded = isDiv ? finished : bindFloatFiniteGuard(finished, opType, pos);
        return guarded != null ? castIfNeeded(guarded, targetType, pos, stagedSchema) : null;
    }

    private @Nullable BoundExpression bindMultiplicativeOrDivSum(
            boolean isDiv,
            int opType,
            BoundExpression x,
            BoundExpression l,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeMaster(l)) {
            return null;
        }
        final int sumType = sumResultType(opType);
        if (sumType != targetType) {
            return null;
        }
        final BoundExpression innerSum = decomposeSum(x, slaveFilter, sumType, pos, depth + 1, isUnderConditional);
        if (innerSum == null) {
            return null;
        }
        final BoundExpression castedSum = castIfNeeded(innerSum, sumType, pos, stagedSchema);
        final BoundExpression castedMaster = castIfNeeded(context.getRewriter().copy(l), sumType, pos, stagedSchema);
        if (castedSum == null || castedMaster == null) {
            return null;
        }
        return bindBinary(isDiv ? "/" : "*", pos, castedSum, castedMaster, sumType);
    }

    private @Nullable BoundExpression bindSign(@Nullable BoundExpression expr, int pos) throws SqlException {
        if (expr == null) {
            return null;
        }
        final ObjList<BoundExpression> args = context.getCallArguments();
        final int base = args.size();
        try {
            args.add(expr);
            return context.bindCall("sign", pos, base, stagedSchema);
        } finally {
            args.set(base, args.size(), null);
            args.setPos(base);
        }
    }

    private @Nullable BoundExpression bindUnaryMinus(BoundExpression operand, int pos, int expectedType) throws SqlException {
        final ObjList<BoundExpression> args = context.getCallArguments();
        final int base = args.size();
        final BoundExpression result;
        try {
            args.add(operand);
            result = context.bindCall("-", pos, base, stagedSchema);
        } finally {
            args.set(base, args.size(), null);
            args.setPos(base);
        }
        return result != null && result.getDataType() == expectedType ? result : null;
    }

    private @Nullable BoundExpression castIfNeeded(BoundExpression expr, int targetType, int pos, OutputSchema schema) throws SqlException {
        if (expr.getDataType() == targetType) {
            return expr;
        }
        final BoundExpression casted = context.bindCast(expr, targetType, pos, schema);
        return casted != null && casted.getDataType() == targetType ? casted : null;
    }

    private @Nullable BoundExpression decomposeAggregate(FunctionExpression agg) throws SqlException {
        final int pos = agg.getPosition();
        final int targetType = agg.getDataType();
        final FunctionFactoryDescriptor baseOverload = unwrapBaseOverload(agg);
        final AggregateLowering.Family family = baseOverload.getAggregateLowering();
        if (family == null || agg.isVolatile() || SqlExecutionRequirements.isObserved(agg) || hasSubquery(agg)) {
            return null;
        }
        final int filterLayers = filterLayerCount(agg);
        final int baseArgCount = agg.getArgumentCount() - filterLayers;

        // Rule 1: FILTER (WHERE cond) splitting into pure-master L and pure-slave R.
        if (filterLayers > 0) {
            return decomposeFiltered(agg, baseOverload, family, baseArgCount, filterLayers, targetType, pos);
        }

        // Unfiltered aggregate: must be a 1-arg (or 1-arg + trailing constant params) aggregate.
        if (baseArgCount == 0) {
            return null;
        }
        return decomposeUnfiltered(agg, baseOverload, family, baseArgCount, null, targetType, pos, 0, false);
    }

    private @Nullable BoundExpression decomposeAvg(
            BoundExpression expr,
            @Nullable BoundExpression slaveFilter,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (depth > MAX_DEPTH) {
            return null;
        }
        final int reads = classifyReads(expr, currentMasterScope, currentSlaveOutput);
        if ((reads & READS_OTHER) != 0) {
            return null;
        }
        if ((reads & READS_SLAVE) == 0) {
            return decomposePureMaster(AggregateLowering.Family.AVG, expr, slaveFilter, ColumnType.DOUBLE, pos, isUnderConditional);
        }
        if ((reads & READS_MASTER) == 0) {
            return emitPureSlaveSingleArg("avg", expr, slaveFilter, ColumnType.DOUBLE, pos, isUnderConditional);
        }
        return decomposeMixedNumeric(AggregateLowering.Family.AVG, expr, null, 1, slaveFilter, ColumnType.DOUBLE, pos, depth, isUnderConditional);
    }

    private @Nullable BoundExpression decomposeCase(
            FunctionExpression baseRef,
            FunctionFactoryDescriptor baseOverload,
            AggregateLowering.Family family,
            int baseArgCount,
            FunctionExpression caseCall,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth
    ) throws SqlException {
        if (!isCaseEligibleFamily(family)) {
            return null;
        }
        // Trailing arguments (e.g. string_agg delimiter) must be compile-time constants.
        for (int i = 1; i < baseArgCount; i++) {
            if ((baseRef.argumentAt(i).getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
                return null;
            }
        }
        final int argCount = caseCall.getArgumentCount();
        final boolean hasElse = (argCount & 1) == 1;
        final int branchCount = argCount / 2;
        if (branchCount < 1 || branchCount > MAX_CASE_BRANCHES) {
            return null;
        }

        final int caseType = caseCall.getDataType();
        final boolean isNoNullType = ColumnType.isNoNullSentinelFixedType(caseType);
        if (!hasElse && isNoNullType) {
            return null;
        }

        // Validate all predicates are pure-master, safe, and BOOLEAN, and guard NULL branches on non-nullable types.
        for (int i = 0; i < branchCount; i++) {
            final BoundExpression pred = caseCall.argumentAt(2 * i);
            final BoundExpression val = caseCall.argumentAt(2 * i + 1);
            if (pred.getDataType() != ColumnType.BOOLEAN
                    || (classifyReads(pred, currentMasterScope, currentSlaveOutput) & (READS_SLAVE | READS_OTHER)) != 0
                    || !isSafeMaster(pred)) {
                return null;
            }
            if (isNoNullType && isConstantNull(val)) {
                return null;
            }
        }
        if (hasElse && isNoNullType && isConstantNull(caseCall.argumentAt(argCount - 1))) {
            return null;
        }

        // Decompose every branch using the reusable scratch stack (nested depth <= 6).
        final int scratchBase = scratchCaseArgs.size();
        try {
            final FunctionFactory.EmptyGroupValue emptyVal = baseOverload.getFactory().getEmptyGroupValue();
            for (int i = 0; i < branchCount; i++) {
                final BoundExpression branchExpr = decomposeConditionalBranch(
                        baseRef, baseOverload, family, baseArgCount, caseCall.argumentAt(2 * i + 1),
                        caseType, slaveFilter, emptyVal, targetType, pos, depth
                );
                if (branchExpr == null) {
                    return null;
                }
                scratchCaseArgs.add(context.getRewriter().copy(caseCall.argumentAt(2 * i)));
                scratchCaseArgs.add(branchExpr);
            }
            if (hasElse) {
                final BoundExpression elseExpr = decomposeConditionalBranch(
                        baseRef, baseOverload, family, baseArgCount, caseCall.argumentAt(argCount - 1),
                        caseType, slaveFilter, emptyVal, targetType, pos, depth
                );
                if (elseExpr == null) {
                    return null;
                }
                scratchCaseArgs.add(elseExpr);
            } else if (emptyVal != FunctionFactory.EmptyGroupValue.NULL) {
                final BoundExpression emptyExpr = bindEmptyValue(emptyVal, targetType, pos);
                if (emptyExpr == null) {
                    return null;
                }
                scratchCaseArgs.add(emptyExpr);
            }
            return bindConditionalFromScratch("case", pos, scratchBase, targetType);
        } finally {
            scratchCaseArgs.set(scratchBase, scratchCaseArgs.size(), null);
            scratchCaseArgs.setPos(scratchBase);
        }
    }

    private @Nullable BoundExpression decomposeConditionalBranch(
            FunctionExpression baseRef,
            FunctionFactoryDescriptor baseOverload,
            AggregateLowering.Family family,
            int baseArgCount,
            BoundExpression branchVal,
            int caseType,
            @Nullable BoundExpression slaveFilter,
            FunctionFactory.EmptyGroupValue emptyVal,
            int targetType,
            int pos,
            int depth
    ) throws SqlException {
        if (isConstantNull(branchVal)) {
            return bindEmptyValue(emptyVal, targetType, pos);
        }
        final int branchReads = classifyReads(branchVal, currentMasterScope, currentSlaveOutput);
        if ((branchReads & READS_OTHER) != 0) {
            return null;
        }
        // Check type alignment between branchVal and caseType.
        BoundExpression effectiveVal = branchVal;
        final int valType = branchVal.getDataType();
        if (valType != caseType) {
            if (caseType == ColumnType.STRING && ColumnType.isSymbol(valType)) {
                if (!isSymbolAcceptingFamily(family)) {
                    final BoundExpression casted = castIfNeeded(context.getRewriter().copy(branchVal), ColumnType.STRING, branchVal.getPosition(), currentStep.getScope());
                    if (casted == null || !isSafeScopeExpr(casted, branchReads)) {
                        return null;
                    }
                    effectiveVal = casted;
                }
            } else if (isWideningNumeric(valType, caseType) && (family == AggregateLowering.Family.SUM
                    || family == AggregateLowering.Family.AVG
                    || family == AggregateLowering.Family.MIN
                    || family == AggregateLowering.Family.MAX
                    || family == AggregateLowering.Family.COUNT)) {
                // Keep numeric branch unwrapped so recursive arithmetic peeling still matches;
                // emitPureSlaveExpr widens pure-slave LONG/FLOAT leaves to DOUBLE when targetType is DOUBLE.
            } else {
                // Non-trivial conversion (e.g. INT -> DOUBLE for STDDEV/COUNT_DISTINCT, DECIMAL widening):
                // cast branchVal to caseType only if infallible.
                if ((branchReads & READS_MASTER) != 0 && (branchReads & READS_SLAVE) != 0) {
                    return null;
                }
                final BoundExpression casted = castIfNeeded(context.getRewriter().copy(branchVal), caseType, branchVal.getPosition(), currentStep.getScope());
                if (casted == null || !isSafeScopeExpr(casted, branchReads)) {
                    return null;
                }
                effectiveVal = casted;
            }
        }
        final BoundExpression decomposed = decomposeExpr(
                baseRef, baseOverload, family, baseArgCount, effectiveVal, slaveFilter, targetType, pos, depth + 1, true
        );
        if (decomposed == null) {
            return null;
        }
        if (decomposed.getDataType() == targetType) {
            return decomposed;
        }
        if (ColumnType.isSymbol(decomposed.getDataType()) && targetType == ColumnType.STRING) {
            // Outer CASE converts SYMBOL to STRING automatically.
            return decomposed;
        }
        if (isWideningNumeric(decomposed.getDataType(), targetType)) {
            return castIfNeeded(decomposed, targetType, pos, stagedSchema);
        }
        return null;
    }

    private @Nullable BoundExpression decomposeCount(
            BoundExpression expr,
            @Nullable BoundExpression slaveFilter,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (depth > MAX_DEPTH) {
            return null;
        }
        final int reads = classifyReads(expr, currentMasterScope, currentSlaveOutput);
        if ((reads & READS_OTHER) != 0) {
            return null;
        }
        if ((reads & READS_SLAVE) == 0) {
            return decomposePureMaster(AggregateLowering.Family.COUNT, expr, slaveFilter, ColumnType.LONG, pos, isUnderConditional);
        }
        if ((reads & READS_MASTER) == 0) {
            if (!isSafeSlave(expr)) {
                return null;
            }
            if (isNonNullInCount(expr.getDataType())) {
                return emitPureSlaveCountStar(slaveFilter, pos, isUnderConditional);
            }
            return emitPureSlaveSingleArg("count", expr, slaveFilter, ColumnType.LONG, pos, isUnderConditional);
        }
        if (!(expr instanceof FunctionExpression op) || op.isVolatile() || SqlExecutionRequirements.isObserved(op)) {
            return null;
        }
        final ScalarLowering.Operation scalarOp = op.getOverload().getScalarLowering();
        if (scalarOp == null) {
            return null;
        }
        if (scalarOp == ScalarLowering.Operation.CASE) {
            final FunctionFactoryDescriptor countOverload = countOverloadPlaceholder();
            return countOverload != null
                    ? decomposeCase(op, countOverload, AggregateLowering.Family.COUNT, 1, op, slaveFilter, ColumnType.LONG, pos, depth) : null;
        }
        if (scalarOp == ScalarLowering.Operation.SWITCH) {
            final FunctionFactoryDescriptor countOverload = countOverloadPlaceholder();
            return countOverload != null
                    ? decomposeSwitch(op, countOverload, AggregateLowering.Family.COUNT, 1, op, slaveFilter, ColumnType.LONG, pos, depth) : null;
        }
        if (scalarOp == ScalarLowering.Operation.CAST && op.getArgumentCount() >= 1) {
            final BoundExpression inner = op.argumentAt(0);
            if (isWideningNumeric(inner.getDataType(), op.getDataType())) {
                return decomposeCount(inner, slaveFilter, pos, depth + 1, isUnderConditional);
            }
            return null;
        }
        final int opType = op.getDataType();
        if (!isNumericArithmeticType(opType)) {
            return null;
        }
        return switch (scalarOp) {
            case NEG_INT, NEG_LONG, NEG_FLOAT, NEG_DOUBLE -> {
                final BoundExpression inner = op.argumentAt(0);
                yield isAllowedNumericOperand(inner.getDataType(), opType)
                        ? decomposeCount(inner, slaveFilter, pos, depth + 1, isUnderConditional) : null;
            }
            case ADD_INT, ADD_LONG, ADD_FLOAT, ADD_DOUBLE,
                 SUB_INT, SUB_LONG, SUB_FLOAT, SUB_DOUBLE,
                 MUL_INT, MUL_LONG, MUL_FLOAT, MUL_DOUBLE -> {
                final BoundExpression a = op.argumentAt(0);
                final BoundExpression b = op.argumentAt(1);
                if (!isAllowedNumericOperand(a.getDataType(), opType) || !isAllowedNumericOperand(b.getDataType(), opType)) {
                    yield null;
                }
                final int aReads = classifyReads(a, currentMasterScope, currentSlaveOutput);
                final int bReads = classifyReads(b, currentMasterScope, currentSlaveOutput);
                if ((aReads & READS_OTHER) != 0 || (bReads & READS_OTHER) != 0) {
                    yield null;
                }
                final BoundExpression x;
                final BoundExpression l;
                if ((bReads & READS_SLAVE) == 0) {
                    x = a;
                    l = b;
                } else if ((aReads & READS_SLAVE) == 0) {
                    x = b;
                    l = a;
                } else {
                    yield null;
                }
                if (!isSafeMaster(l)) {
                    yield null;
                }
                final BoundExpression innerCnt = decomposeCount(x, slaveFilter, pos, depth + 1, isUnderConditional);
                if (innerCnt == null) {
                    yield null;
                }
                if (isNonNullInCount(l.getDataType())) {
                    yield innerCnt;
                }
                final BoundExpression masterVal = castIfNeeded(context.getRewriter().copy(l), opType, pos, stagedSchema);
                if (masterVal == null) {
                    yield null;
                }
                final BoundExpression notNull = bindIsNotNull(masterVal, pos);
                if (notNull == null) {
                    yield null;
                }
                yield wrapCountWithPredicate(notNull, innerCnt, pos);
            }
            case DIV_FLOAT, DIV_DOUBLE -> {
                final BoundExpression a = op.argumentAt(0);
                final BoundExpression b = op.argumentAt(1);
                if (!isAllowedNumericOperand(a.getDataType(), opType) || !isAllowedNumericOperand(b.getDataType(), opType)) {
                    yield null;
                }
                final int bReads = classifyReads(b, currentMasterScope, currentSlaveOutput);
                if ((bReads & (READS_SLAVE | READS_OTHER)) != 0 || !isSafeMaster(b)) {
                    yield null;
                }
                final BoundExpression innerCnt = decomposeCount(a, slaveFilter, pos, depth + 1, isUnderConditional);
                if (innerCnt == null) {
                    yield null;
                }
                // For float/double division, x / l is finite iff x is finite and l != 0 and l is not NaN.
                // Use sign(l) > 0.0 OR sign(l) < 0.0 to avoid DOUBLE_TOLERANCE and NaN != 0.0 quirks.
                final BoundExpression signPos = bindSign(castIfNeeded(context.getRewriter().copy(b), opType, pos, stagedSchema), pos);
                final BoundExpression signNeg = bindSign(castIfNeeded(context.getRewriter().copy(b), opType, pos, stagedSchema), pos);
                if (signPos == null || signNeg == null) {
                    yield null;
                }
                final BoundExpression gt = bindBinary(">", pos, signPos, planNodes.constants.next().ofDouble(0.0, pos), ColumnType.BOOLEAN);
                final BoundExpression lt = bindBinary("<", pos, signNeg, planNodes.constants.next().ofDouble(0.0, pos), ColumnType.BOOLEAN);
                if (gt == null || lt == null) {
                    yield null;
                }
                final BoundExpression nonZero = bindBinary("or", pos, gt, lt, ColumnType.BOOLEAN);
                if (nonZero == null) {
                    yield null;
                }
                yield wrapCountWithPredicate(nonZero, innerCnt, pos);
            }
            default -> null;
        };
    }

    private @Nullable BoundExpression decomposeExpr(
            @Nullable FunctionExpression baseRef,
            @Nullable FunctionFactoryDescriptor baseOverload,
            AggregateLowering.Family family,
            int baseArgCount,
            BoundExpression expr,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (depth > MAX_DEPTH) {
            return null;
        }
        final int reads = classifyReads(expr, currentMasterScope, currentSlaveOutput);
        if ((reads & READS_OTHER) != 0) {
            return null;
        }
        if ((reads & READS_SLAVE) == 0) {
            return decomposePureMaster(family, expr, slaveFilter, targetType, pos, isUnderConditional);
        }
        if ((reads & READS_MASTER) == 0) {
            return emitPureSlaveExpr(baseRef, baseOverload, family, baseArgCount, expr, slaveFilter, targetType, pos, isUnderConditional);
        }
        // Mixed expression: dispatch to CASE/SWITCH (Rule 2) or numeric arithmetic (Rules 3-5).
        if (!(expr instanceof FunctionExpression call) || call.isVolatile() || SqlExecutionRequirements.isObserved(call)) {
            return null;
        }
        final ScalarLowering.Operation scalarOp = call.getOverload().getScalarLowering();
        if (scalarOp == ScalarLowering.Operation.CASE && baseRef != null && baseOverload != null) {
            return decomposeCase(baseRef, baseOverload, family, baseArgCount, call, slaveFilter, targetType, pos, depth);
        }
        if (scalarOp == ScalarLowering.Operation.SWITCH && baseRef != null && baseOverload != null) {
            return decomposeSwitch(baseRef, baseOverload, family, baseArgCount, call, slaveFilter, targetType, pos, depth);
        }
        if (family == AggregateLowering.Family.COUNT && baseArgCount == 1) {
            return decomposeCount(expr, slaveFilter, pos, depth, isUnderConditional);
        }
        if (baseArgCount == 1 && (family == AggregateLowering.Family.SUM
                || family == AggregateLowering.Family.AVG
                || family == AggregateLowering.Family.MIN
                || family == AggregateLowering.Family.MAX)) {
            return decomposeMixedNumeric(family, expr, baseRef, baseArgCount, slaveFilter, targetType, pos, depth, isUnderConditional);
        }
        return null;
    }

    private @Nullable BoundExpression decomposeFiltered(
            FunctionExpression agg,
            FunctionFactoryDescriptor baseOverload,
            AggregateLowering.Family family,
            int baseArgCount,
            int filterLayers,
            int targetType,
            int pos
    ) throws SqlException {
        masterFilterConjuncts.clear();
        slaveFilterConjuncts.clear();
        for (int i = baseArgCount, n = agg.getArgumentCount(); i < n; i++) {
            filterConjuncts.clear();
            LogicalPlans.collectConjuncts(agg.argumentAt(i), filterConjuncts);
            for (int c = 0, cn = filterConjuncts.size(); c < cn; c++) {
                final BoundExpression conjunct = filterConjuncts.getQuick(c);
                if (conjunct.getDataType() != ColumnType.BOOLEAN) {
                    return null;
                }
                final int reads = classifyReads(conjunct, currentMasterScope, currentSlaveOutput);
                if ((reads & READS_OTHER) != 0) {
                    return null;
                }
                if ((reads & READS_SLAVE) == 0) {
                    if (!isSafeMaster(conjunct)) {
                        return null;
                    }
                    masterFilterConjuncts.add(conjunct);
                } else if ((reads & READS_MASTER) == 0) {
                    if (!isSafeSlave(conjunct)) {
                        return null;
                    }
                    slaveFilterConjuncts.add(conjunct);
                } else {
                    // Reject mixed conjuncts; hoisting them out of FILTER would alter semantics.
                    return null;
                }
            }
        }

        BoundExpression slaveFilter = null;
        for (int i = 0, n = slaveFilterConjuncts.size(); i < n; i++) {
            slaveFilter = context.getRewriter().combineConjunction(slaveFilter, context.getRewriter().copy(slaveFilterConjuncts.getQuick(i)), pos);
        }

        if (masterFilterConjuncts.size() == 0) {
            // FILTER is already pure-slave: keep slaveFilter and decompose the base aggregate arguments.
            return baseArgCount > 0
                    ? decomposeUnfiltered(agg, baseOverload, family, baseArgCount, slaveFilter, targetType, pos, 0, false)
                    : null;
        }

        BoundExpression masterPred = null;
        for (int i = 0, n = masterFilterConjuncts.size(); i < n; i++) {
            masterPred = context.getRewriter().combineConjunction(masterPred, context.getRewriter().copy(masterFilterConjuncts.getQuick(i)), pos);
        }
        assert masterPred != null;

        // Decompose the inner base aggregate under the remaining pure-slave filter (if any).
        final BoundExpression innerExpr;
        if (baseArgCount == 0) {
            // COUNT(*) FILTER (WHERE l_pred [AND r_pred])
            innerExpr = emitPureSlaveCountStar(slaveFilter, pos, true);
        } else {
            // Check if all base args are already pure-slave (handles multi-arg aggregates like corr, string_agg, arg_min, etc.).
            boolean isAllSlave = true;
            for (int i = 0; i < baseArgCount; i++) {
                final int reads = classifyReads(agg.argumentAt(i), currentMasterScope, currentSlaveOutput);
                if ((reads & (READS_MASTER | READS_OTHER)) != 0) {
                    isAllSlave = false;
                    break;
                }
            }
            if (isAllSlave) {
                innerExpr = emitPureSlaveMultiArg(agg, baseOverload, baseArgCount, slaveFilter, targetType, pos, true);
            } else {
                // Recurse into argument decomposition under conditional safety.
                innerExpr = decomposeUnfiltered(agg, baseOverload, family, baseArgCount, slaveFilter, targetType, pos, 1, true);
            }
        }
        if (innerExpr == null) {
            return null;
        }

        final FunctionFactory.EmptyGroupValue emptyVal = baseOverload.getFactory().getEmptyGroupValue();
        if (emptyVal != FunctionFactory.EmptyGroupValue.NULL) {
            final BoundExpression emptyExpr = bindEmptyValue(emptyVal, targetType, pos);
            if (emptyExpr == null) {
                return null;
            }
            return bindCase3(pos, masterPred, innerExpr, emptyExpr, targetType);
        }
        return bindCase2(pos, masterPred, innerExpr, targetType);
    }

    private @Nullable BoundExpression decomposeMinMax(
            AggregateLowering.Family family,
            BoundExpression expr,
            @Nullable BoundExpression slaveFilter,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (depth > MAX_DEPTH) {
            return null;
        }
        final int reads = classifyReads(expr, currentMasterScope, currentSlaveOutput);
        if ((reads & READS_OTHER) != 0) {
            return null;
        }
        final int exprType = expr.getDataType();
        final int naturalTarget = (exprType == ColumnType.BYTE || exprType == ColumnType.SHORT) ? ColumnType.INT : exprType;
        if ((reads & READS_SLAVE) == 0) {
            return decomposePureMaster(family, expr, slaveFilter, naturalTarget, pos, isUnderConditional);
        }
        if ((reads & READS_MASTER) == 0) {
            final String name = family == AggregateLowering.Family.MIN ? "min" : "max";
            return emitPureSlaveSingleArg(name, expr, slaveFilter, naturalTarget, pos, isUnderConditional);
        }
        return decomposeMixedNumeric(family, expr, null, 1, slaveFilter, naturalTarget, pos, depth, isUnderConditional);
    }

    private @Nullable BoundExpression decomposeMixedNumeric(
            AggregateLowering.Family family,
            BoundExpression expr,
            @Nullable FunctionExpression baseRef,
            int baseArgCount,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (depth > MAX_DEPTH || !(expr instanceof FunctionExpression op)) {
            return null;
        }
        if (op.isVolatile() || SqlExecutionRequirements.isObserved(op)) {
            return null;
        }
        final ScalarLowering.Operation scalarOp = op.getOverload().getScalarLowering();
        if (scalarOp == null) {
            return null;
        }
        if (scalarOp == ScalarLowering.Operation.CASE) {
            final FunctionFactoryDescriptor overload = baseRef != null ? unwrapBaseOverload(baseRef) : aggOverloadPlaceholder(family, expr.getDataType(), pos);
            if (overload == null) {
                return null;
            }
            return decomposeCase(baseRef != null ? baseRef : op, overload, family, baseArgCount, op, slaveFilter, targetType, pos, depth);
        }
        if (scalarOp == ScalarLowering.Operation.SWITCH) {
            final FunctionFactoryDescriptor overload = baseRef != null ? unwrapBaseOverload(baseRef) : aggOverloadPlaceholder(family, expr.getDataType(), pos);
            if (overload == null) {
                return null;
            }
            return decomposeSwitch(baseRef != null ? baseRef : op, overload, family, baseArgCount, op, slaveFilter, targetType, pos, depth);
        }

        // Peel infallible widening numeric casts (e.g. AVG((p.bid - t.price)::DOUBLE), SUM((p.qty - t.qty)::LONG)).
        if (scalarOp == ScalarLowering.Operation.CAST && op.getArgumentCount() >= 1) {
            final BoundExpression inner = op.argumentAt(0);
            final int fromType = inner.getDataType();
            final int toType = op.getDataType();
            if (family == AggregateLowering.Family.AVG && toType == ColumnType.DOUBLE && isWideningNumeric(fromType, ColumnType.DOUBLE)) {
                return decomposeAvg(inner, slaveFilter, pos, depth + 1, isUnderConditional);
            }
            if (family == AggregateLowering.Family.SUM && toType == ColumnType.LONG && isWideningNumeric(fromType, ColumnType.LONG) && targetType == ColumnType.LONG) {
                return decomposeSum(inner, slaveFilter, ColumnType.LONG, pos, depth + 1, isUnderConditional);
            }
            if ((family == AggregateLowering.Family.MIN || family == AggregateLowering.Family.MAX)
                    && (fromType == ColumnType.BYTE || fromType == ColumnType.SHORT || fromType == ColumnType.INT)
                    && (toType == ColumnType.LONG || toType == ColumnType.DOUBLE)) {
                final BoundExpression innerRes = decomposeMinMax(family, inner, slaveFilter, pos, depth + 1, isUnderConditional);
                return innerRes != null ? castIfNeeded(innerRes, targetType, pos, stagedSchema) : null;
            }
            return null;
        }

        final int opType = op.getDataType();
        if (!isNumericArithmeticType(opType)) {
            return null;
        }

        // Unary negation: -x
        if (scalarOp == ScalarLowering.Operation.NEG_INT || scalarOp == ScalarLowering.Operation.NEG_LONG
                || scalarOp == ScalarLowering.Operation.NEG_FLOAT || scalarOp == ScalarLowering.Operation.NEG_DOUBLE) {
            final BoundExpression inner = op.argumentAt(0);
            if (!isAllowedNumericOperand(inner.getDataType(), opType)) {
                return null;
            }
            return switch (family) {
                case SUM -> {
                    final BoundExpression s = decomposeSum(inner, slaveFilter, targetType, pos, depth + 1, isUnderConditional);
                    if (s == null) {
                        yield null;
                    }
                    final BoundExpression casted = castIfNeeded(s, targetType, pos, stagedSchema);
                    yield casted != null ? bindUnaryMinus(casted, pos, targetType) : null;
                }
                case AVG -> {
                    final BoundExpression a = decomposeAvg(inner, slaveFilter, pos, depth + 1, isUnderConditional);
                    yield a != null ? bindUnaryMinus(a, pos, ColumnType.DOUBLE) : null;
                }
                case MIN, MAX -> {
                    final BoundExpression m = decomposeMinMax(flipExtreme(family), inner, slaveFilter, pos, depth + 1, isUnderConditional);
                    if (m == null) {
                        yield null;
                    }
                    final BoundExpression casted = castIfNeeded(m, opType, pos, stagedSchema);
                    if (casted == null) {
                        yield null;
                    }
                    final BoundExpression neg = bindUnaryMinus(casted, pos, opType);
                    yield neg != null ? castIfNeeded(neg, targetType, pos, stagedSchema) : null;
                }
                default -> null;
            };
        }

        // Binary arithmetic: +, -, *, / (float/double only)
        final boolean isAdd = scalarOp == ScalarLowering.Operation.ADD_INT || scalarOp == ScalarLowering.Operation.ADD_LONG
                || scalarOp == ScalarLowering.Operation.ADD_FLOAT || scalarOp == ScalarLowering.Operation.ADD_DOUBLE;
        final boolean isSub = scalarOp == ScalarLowering.Operation.SUB_INT || scalarOp == ScalarLowering.Operation.SUB_LONG
                || scalarOp == ScalarLowering.Operation.SUB_FLOAT || scalarOp == ScalarLowering.Operation.SUB_DOUBLE;
        final boolean isMul = scalarOp == ScalarLowering.Operation.MUL_INT || scalarOp == ScalarLowering.Operation.MUL_LONG
                || scalarOp == ScalarLowering.Operation.MUL_FLOAT || scalarOp == ScalarLowering.Operation.MUL_DOUBLE;
        final boolean isDiv = scalarOp == ScalarLowering.Operation.DIV_FLOAT || scalarOp == ScalarLowering.Operation.DIV_DOUBLE;
        if (!isAdd && !isSub && !isMul && !isDiv) {
            return null;
        }
        final BoundExpression left = op.argumentAt(0);
        final BoundExpression right = op.argumentAt(1);
        if (!isAllowedNumericOperand(left.getDataType(), opType) || !isAllowedNumericOperand(right.getDataType(), opType)) {
            return null;
        }
        final int leftReads = classifyReads(left, currentMasterScope, currentSlaveOutput);
        final int rightReads = classifyReads(right, currentMasterScope, currentSlaveOutput);
        if ((leftReads & READS_OTHER) != 0 || (rightReads & READS_OTHER) != 0) {
            return null;
        }

        final BoundExpression x;
        final BoundExpression l;
        final boolean isSlaveOnLeft;
        if ((rightReads & READS_SLAVE) == 0) {
            // x op l (right is pure-master or constant)
            x = left;
            l = right;
            isSlaveOnLeft = true;
        } else if (!isDiv && (leftReads & READS_SLAVE) == 0) {
            // l op x (left is pure-master or constant; forbidden for /)
            x = right;
            l = left;
            isSlaveOnLeft = false;
        } else {
            return null;
        }

        if (isAdd || isSub) {
            return switch (family) {
                case SUM -> bindAdditiveSum(scalarOp, opType, x, l, isSlaveOnLeft, slaveFilter, targetType, pos, depth, isUnderConditional);
                case AVG -> bindAdditiveAvg(scalarOp, x, l, isSlaveOnLeft, slaveFilter, pos, depth, isUnderConditional);
                case MIN, MAX -> bindAdditiveMinMax(family, scalarOp, opType, x, l, isSlaveOnLeft, slaveFilter, targetType, pos, depth, isUnderConditional);
                default -> null;
            };
        }
        // Multiplication or floating-point division.
        return switch (family) {
            case SUM -> bindMultiplicativeOrDivSum(isDiv, opType, x, l, slaveFilter, targetType, pos, depth, isUnderConditional);
            case AVG -> bindMultiplicativeOrDivAvg(isDiv, x, l, slaveFilter, pos, depth, isUnderConditional);
            case MIN, MAX -> bindMultiplicativeOrDivMinMax(family, isDiv, opType, x, l, slaveFilter, targetType, pos, depth, isUnderConditional);
            default -> null;
        };
    }

    private @Nullable BoundExpression decomposePureMaster(
            AggregateLowering.Family family,
            BoundExpression masterExpr,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeMaster(masterExpr)) {
            return null;
        }
        final BoundExpression cntStar = emitPureSlaveCountStar(slaveFilter, pos, isUnderConditional);
        if (cntStar == null) {
            return null;
        }
        final int exprType = masterExpr.getDataType();
        return switch (family) {
            case COUNT -> {
                if (isNonNullInCount(exprType)) {
                    yield cntStar;
                }
                final BoundExpression notNull = bindIsNotNull(context.getRewriter().copy(masterExpr), pos);
                yield notNull != null ? wrapCountWithPredicate(notNull, cntStar, pos) : null;
            }
            case COUNT_DISTINCT -> {
                final BoundExpression gtZero = bindBinary(">", pos, cntStar, planNodes.constants.next().ofLong(0L, pos), ColumnType.BOOLEAN);
                if (gtZero == null) {
                    yield null;
                }
                final BoundExpression cond;
                if (isNonNullInCount(exprType)) {
                    cond = gtZero;
                } else {
                    final BoundExpression notNull = bindIsNotNull(context.getRewriter().copy(masterExpr), pos);
                    if (notNull == null) {
                        yield null;
                    }
                    cond = context.getRewriter().combineConjunction(gtZero, notNull, pos);
                }
                yield bindCase3(pos, cond, planNodes.constants.next().ofLong(1L, pos), planNodes.constants.next().ofLong(0L, pos), ColumnType.LONG);
            }
            case SUM -> {
                if (!isWideningNumeric(exprType, targetType) && exprType != targetType) {
                    yield null;
                }
                if (targetType != ColumnType.LONG && targetType != ColumnType.FLOAT && targetType != ColumnType.DOUBLE) {
                    yield null;
                }
                final BoundExpression gtZero = bindBinary(">", pos, cntStar, planNodes.constants.next().ofLong(0L, pos), ColumnType.BOOLEAN);
                final BoundExpression castedMaster = castIfNeeded(context.getRewriter().copy(masterExpr), targetType, pos, stagedSchema);
                final BoundExpression castedCnt = castIfNeeded(context.getRewriter().copy(cntStar), targetType, pos, stagedSchema);
                if (gtZero == null || castedMaster == null || castedCnt == null) {
                    yield null;
                }
                final BoundExpression prod = bindBinary("*", pos, castedMaster, castedCnt, targetType);
                if (prod == null) {
                    yield null;
                }
                yield bindCase2(pos, gtZero, prod, targetType);
            }
            case AVG -> {
                if (targetType != ColumnType.DOUBLE || !isWideningNumeric(exprType, ColumnType.DOUBLE)) {
                    yield null;
                }
                final BoundExpression gtZero = bindBinary(">", pos, cntStar, planNodes.constants.next().ofLong(0L, pos), ColumnType.BOOLEAN);
                final BoundExpression castedMaster = castIfNeeded(context.getRewriter().copy(masterExpr), ColumnType.DOUBLE, pos, stagedSchema);
                if (gtZero == null || castedMaster == null) {
                    yield null;
                }
                yield bindCase2(pos, gtZero, castedMaster, ColumnType.DOUBLE);
            }
            case MIN, MAX -> {
                if (exprType == ColumnType.BOOLEAN) {
                    yield null;
                }
                final BoundExpression gtZero = bindBinary(">", pos, cntStar, planNodes.constants.next().ofLong(0L, pos), ColumnType.BOOLEAN);
                if (gtZero == null) {
                    yield null;
                }
                BoundExpression val = context.getRewriter().copy(masterExpr);
                if (val.getDataType() != targetType) {
                    if (isWideningNumeric(val.getDataType(), targetType)) {
                        val = castIfNeeded(val, targetType, pos, stagedSchema);
                    } else {
                        yield null;
                    }
                }
                if (val == null) {
                    yield null;
                }
                if (isFloatOrDouble(targetType)) {
                    val = bindFloatFiniteGuard(val, targetType, pos);
                    if (val == null) {
                        yield null;
                    }
                }
                yield bindCase2(pos, gtZero, val, targetType);
            }
            case FIRST, LAST, FIRST_NOT_NULL, LAST_NOT_NULL -> {
                final BoundExpression gtZero = bindBinary(">", pos, cntStar, planNodes.constants.next().ofLong(0L, pos), ColumnType.BOOLEAN);
                if (gtZero == null) {
                    yield null;
                }
                BoundExpression val = context.getRewriter().copy(masterExpr);
                if (val.getDataType() != targetType && !(ColumnType.isSymbol(val.getDataType()) && targetType == ColumnType.STRING)) {
                    yield null;
                }
                // FirstNotNullDouble/Float and LastNotNullDouble/Float skip +/-Infinity as NULL.
                if ((family == AggregateLowering.Family.FIRST_NOT_NULL || family == AggregateLowering.Family.LAST_NOT_NULL)
                        && isFloatOrDouble(targetType)) {
                    val = bindFloatFiniteGuard(val, targetType, pos);
                    if (val == null) {
                        yield null;
                    }
                }
                yield bindCase2(pos, gtZero, val, targetType);
            }
            default -> null;
        };
    }

    private @Nullable BoundExpression decomposeSum(
            BoundExpression expr,
            @Nullable BoundExpression slaveFilter,
            int desiredSumType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (depth > MAX_DEPTH) {
            return null;
        }
        final int reads = classifyReads(expr, currentMasterScope, currentSlaveOutput);
        if ((reads & READS_OTHER) != 0) {
            return null;
        }
        final int exprType = expr.getDataType();
        final int naturalSumType = sumResultType(exprType);
        if (naturalSumType == ColumnType.UNDEFINED) {
            return null;
        }
        final int effectiveSumType = desiredSumType == ColumnType.DOUBLE && isWideningNumeric(exprType, ColumnType.DOUBLE)
                ? ColumnType.DOUBLE : naturalSumType;
        if ((reads & READS_SLAVE) == 0) {
            return decomposePureMaster(AggregateLowering.Family.SUM, expr, slaveFilter, effectiveSumType, pos, isUnderConditional);
        }
        if ((reads & READS_MASTER) == 0) {
            // Widen pure-slave LONG/FLOAT leaves to DOUBLE on the slave when accumulating into a DOUBLE sum,
            // preventing 64-bit integer wrap or 24-bit float overflow/precision loss.
            if (effectiveSumType == ColumnType.DOUBLE && (exprType == ColumnType.LONG || exprType == ColumnType.FLOAT)) {
                final BoundExpression casted = castIfNeeded(context.getRewriter().copy(expr), ColumnType.DOUBLE, expr.getPosition(), currentStep.getScope());
                if (casted == null || !isSafeSlave(casted)) {
                    return null;
                }
                return emitPureSlaveSingleArg("sum", casted, slaveFilter, ColumnType.DOUBLE, pos, isUnderConditional);
            }
            return emitPureSlaveSingleArg("sum", expr, slaveFilter, naturalSumType, pos, isUnderConditional);
        }
        return decomposeMixedNumeric(AggregateLowering.Family.SUM, expr, null, 1, slaveFilter, effectiveSumType, pos, depth, isUnderConditional);
    }

    private @Nullable BoundExpression decomposeSwitch(
            FunctionExpression baseRef,
            FunctionFactoryDescriptor baseOverload,
            AggregateLowering.Family family,
            int baseArgCount,
            FunctionExpression switchCall,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth
    ) throws SqlException {
        if (!isCaseEligibleFamily(family)) {
            return null;
        }
        for (int i = 1; i < baseArgCount; i++) {
            if ((baseRef.argumentAt(i).getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
                return null;
            }
        }
        final int argCount = switchCall.getArgumentCount();
        if (argCount < 3) {
            return null;
        }
        final BoundExpression key = switchCall.argumentAt(0);
        if ((classifyReads(key, currentMasterScope, currentSlaveOutput) & (READS_SLAVE | READS_OTHER)) != 0
                || !isSafeMaster(key)) {
            return null;
        }
        final boolean hasElse = (argCount & 1) == 0;
        final int branchCount = (argCount - 1) / 2;
        if (branchCount < 1 || branchCount > MAX_CASE_BRANCHES) {
            return null;
        }
        final int switchType = switchCall.getDataType();
        final boolean isNoNullType = ColumnType.isNoNullSentinelFixedType(switchType);
        if (!hasElse && isNoNullType) {
            return null;
        }
        for (int i = 0; i < branchCount; i++) {
            final BoundExpression whenVal = switchCall.argumentAt(1 + 2 * i);
            if ((classifyReads(whenVal, currentMasterScope, currentSlaveOutput) & (READS_SLAVE | READS_OTHER)) != 0
                    || !isSafeMaster(whenVal)) {
                return null;
            }
            if (isNoNullType && isConstantNull(switchCall.argumentAt(2 + 2 * i))) {
                return null;
            }
        }
        if (hasElse && isNoNullType && isConstantNull(switchCall.argumentAt(argCount - 1))) {
            return null;
        }

        final int scratchBase = scratchCaseArgs.size();
        try {
            scratchCaseArgs.add(context.getRewriter().copy(key));
            final FunctionFactory.EmptyGroupValue emptyVal = baseOverload.getFactory().getEmptyGroupValue();
            for (int i = 0; i < branchCount; i++) {
                final BoundExpression branchExpr = decomposeConditionalBranch(
                        baseRef, baseOverload, family, baseArgCount, switchCall.argumentAt(2 + 2 * i),
                        switchType, slaveFilter, emptyVal, targetType, pos, depth
                );
                if (branchExpr == null) {
                    return null;
                }
                scratchCaseArgs.add(context.getRewriter().copy(switchCall.argumentAt(1 + 2 * i)));
                scratchCaseArgs.add(branchExpr);
            }
            if (hasElse) {
                final BoundExpression elseExpr = decomposeConditionalBranch(
                        baseRef, baseOverload, family, baseArgCount, switchCall.argumentAt(argCount - 1),
                        switchType, slaveFilter, emptyVal, targetType, pos, depth
                );
                if (elseExpr == null) {
                    return null;
                }
                scratchCaseArgs.add(elseExpr);
            } else if (emptyVal != FunctionFactory.EmptyGroupValue.NULL) {
                final BoundExpression emptyExpr = bindEmptyValue(emptyVal, targetType, pos);
                if (emptyExpr == null) {
                    return null;
                }
                scratchCaseArgs.add(emptyExpr);
            }
            return bindConditionalFromScratch("switch", pos, scratchBase, targetType);
        } finally {
            scratchCaseArgs.set(scratchBase, scratchCaseArgs.size(), null);
            scratchCaseArgs.setPos(scratchBase);
        }
    }

    private @Nullable BoundExpression decomposeUnfiltered(
            FunctionExpression baseRef,
            FunctionFactoryDescriptor baseOverload,
            AggregateLowering.Family family,
            int baseArgCount,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            int depth,
            boolean isUnderConditional
    ) throws SqlException {
        if (baseArgCount < 1) {
            return null;
        }
        // Any trailing arguments beyond arg 0 must be compile-time constants to peel arg 0.
        for (int i = 1; i < baseArgCount; i++) {
            if ((baseRef.argumentAt(i).getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
                return null;
            }
        }
        return decomposeExpr(baseRef, baseOverload, family, baseArgCount, baseRef.argumentAt(0), slaveFilter, targetType, pos, depth, isUnderConditional);
    }

    private boolean canAggregateFail(FunctionExpression agg, LogicalPlan slave) {
        if (BatchAggregateCompiler.canFinishFail(agg, slave) || BatchAggregateCompiler.limitsTexts(agg)) {
            return true;
        }
        if (ColumnType.isArray(agg.getDataType())) {
            return true;
        }
        final FunctionFactoryDescriptor baseOverload = unwrapBaseOverload(agg);
        final AggregateLowering.Family family = baseOverload.getAggregateLowering();
        if (family == null) {
            return true;
        }
        switch (family) {
            case ARRAY_AGG, ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM -> {
                return true;
            }
            default -> {
                // fall through to inspect base arguments
            }
        }
        final int baseArgCount = agg.getArgumentCount() - filterLayerCount(agg);
        for (int i = 0; i < baseArgCount; i++) {
            if (ColumnType.isArray(agg.argumentAt(i).getDataType())) {
                return true;
            }
        }
        return false;
    }

    private @Nullable BoundExpression emitPureSlaveAggregate(FunctionExpression pureAgg, int pos, boolean isUnderConditional) throws SqlException {
        if (!isDenseEligible(pureAgg, currentStep)) {
            return null;
        }
        if (isUnderConditional && canAggregateFail(pureAgg, currentSlave)) {
            return null;
        }
        for (int i = 0, n = stagedAggregates.size(); i < n; i++) {
            if (isSameAggregate(stagedAggregates.getQuick(i), pureAgg)) {
                return context.column(stagedColumnIds.getQuick(i), pureAgg.getDataType(), pos);
            }
        }
        if (stagedAggregates.size() >= maxStagedAggregates) {
            return null;
        }
        final int columnId = context.newColumnId();
        stagedAggregates.add(pureAgg);
        stagedColumnIds.add(columnId);
        stagedSchema.addFunctionColumn(columnId, takenNames.take(pureAgg.getName(), characterStore), pureAgg, false);
        return context.column(columnId, pureAgg.getDataType(), pos);
    }

    private @Nullable BoundExpression emitPureSlaveCountStar(@Nullable BoundExpression slaveFilter, int pos, boolean isUnderConditional) throws SqlException {
        final FunctionExpression baseAgg = context.bindAggregate("count", pos, null, currentStep.getScope());
        final FunctionExpression agg = wrapWithSlaveFilter(baseAgg, slaveFilter);
        return emitPureSlaveAggregate(agg, pos, isUnderConditional);
    }

    private @Nullable BoundExpression emitPureSlaveExpr(
            @Nullable FunctionExpression baseRef,
            @Nullable FunctionFactoryDescriptor baseOverload,
            AggregateLowering.Family family,
            int baseArgCount,
            BoundExpression slaveExpr,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeSlave(slaveExpr)) {
            return null;
        }
        if (family == AggregateLowering.Family.COUNT && baseArgCount == 1 && isNonNullInCount(slaveExpr.getDataType())) {
            return emitPureSlaveCountStar(slaveFilter, pos, isUnderConditional);
        }
        final CharSequence name = baseOverload != null ? baseOverload.getName() : familyName(family);
        if (name == null) {
            return null;
        }
        // Widen pure-slave LONG/FLOAT leaves to DOUBLE on the slave when accumulating into a DOUBLE sum,
        // preventing 64-bit integer wrap or 24-bit float overflow/precision loss across CASE, SWITCH, and arithmetic nesting.
        BoundExpression arg0 = null;
        if (family == AggregateLowering.Family.SUM
                && targetType == ColumnType.DOUBLE
                && baseArgCount == 1
                && (slaveExpr.getDataType() == ColumnType.LONG || slaveExpr.getDataType() == ColumnType.FLOAT)) {
            final BoundExpression casted = castIfNeeded(
                    context.getRewriter().copy(slaveExpr),
                    ColumnType.DOUBLE,
                    slaveExpr.getPosition(),
                    currentStep.getScope()
            );
            if (casted == null || !isSafeSlave(casted)) {
                return null;
            }
            arg0 = casted;
        }
        final ObjList<BoundExpression> callArgs = context.getCallArguments();
        final int base = callArgs.size();
        final BoundExpression bound;
        try {
            callArgs.add(arg0 != null ? arg0 : context.getRewriter().copy(slaveExpr));
            if (baseRef != null) {
                for (int i = 1; i < baseArgCount; i++) {
                    callArgs.add(context.getRewriter().copy(baseRef.argumentAt(i)));
                }
            }
            bound = context.bindCall(name, pos, base, currentStep.getScope());
        } finally {
            callArgs.set(base, callArgs.size(), null);
            callArgs.setPos(base);
        }
        if (!(bound instanceof FunctionExpression baseAgg) || !baseAgg.isAggregate()) {
            return null;
        }
        final FunctionExpression agg = wrapWithSlaveFilter(baseAgg, slaveFilter);
        final BoundExpression ref = emitPureSlaveAggregate(agg, pos, isUnderConditional);
        if (ref == null) {
            return null;
        }
        if (ref.getDataType() == targetType
                || (ColumnType.isSymbol(ref.getDataType()) && targetType == ColumnType.STRING)
                || isWideningNumeric(ref.getDataType(), targetType)) {
            return ref;
        }
        return null;
    }

    private @Nullable BoundExpression emitPureSlaveMultiArg(
            FunctionExpression origAgg,
            FunctionFactoryDescriptor baseOverload,
            int baseArgCount,
            @Nullable BoundExpression slaveFilter,
            int targetType,
            int pos,
            boolean isUnderConditional
    ) throws SqlException {
        for (int i = 0; i < baseArgCount; i++) {
            if (!isSafeSlave(origAgg.argumentAt(i))) {
                return null;
            }
        }
        final ObjList<BoundExpression> callArgs = context.getCallArguments();
        final int base = callArgs.size();
        final BoundExpression bound;
        try {
            for (int i = 0; i < baseArgCount; i++) {
                callArgs.add(context.getRewriter().copy(origAgg.argumentAt(i)));
            }
            bound = context.bindCall(baseOverload.getName(), pos, base, currentStep.getScope());
        } finally {
            callArgs.set(base, callArgs.size(), null);
            callArgs.setPos(base);
        }
        if (!(bound instanceof FunctionExpression baseAgg) || !baseAgg.isAggregate() || baseAgg.getDataType() != targetType) {
            return null;
        }
        final FunctionExpression agg = wrapWithSlaveFilter(baseAgg, slaveFilter);
        return emitPureSlaveAggregate(agg, pos, isUnderConditional);
    }

    private @Nullable BoundExpression emitPureSlaveSingleArg(
            CharSequence aggName,
            BoundExpression slaveExpr,
            @Nullable BoundExpression slaveFilter,
            int expectedType,
            int pos,
            boolean isUnderConditional
    ) throws SqlException {
        if (!isSafeSlave(slaveExpr)) {
            return null;
        }
        final FunctionExpression baseAgg = context.bindAggregate(aggName, pos, context.getRewriter().copy(slaveExpr), currentStep.getScope());
        if (baseAgg == null || !baseAgg.isAggregate() || baseAgg.getDataType() != expectedType) {
            return null;
        }
        final FunctionExpression agg = wrapWithSlaveFilter(baseAgg, slaveFilter);
        return emitPureSlaveAggregate(agg, pos, isUnderConditional);
    }

    private @Nullable FunctionFactoryDescriptor aggOverloadPlaceholder(AggregateLowering.Family family, int argType, int pos) throws SqlException {
        final CharSequence name = familyName(family);
        if (name == null) {
            return null;
        }
        final FunctionExpression probe = context.bindAggregate(name, pos, planNodes.constants.next().ofNullOfType(argType, pos), currentStep.getScope());
        return probe != null && probe.isAggregate() ? probe.getOverload() : null;
    }

    private @Nullable FunctionFactoryDescriptor countOverloadPlaceholder() throws SqlException {
        final FunctionExpression probe = context.bindAggregate("count", 0, planNodes.constants.next().ofLong(0L, 0), currentStep.getScope());
        return probe != null && probe.isAggregate() ? probe.getOverload() : null;
    }

    private FunctionFactoryDescriptor filteredDescriptor(FunctionFactoryDescriptor base) throws SqlException {
        FunctionFactoryDescriptor descriptor = filteredDescriptors.get(base);
        if (descriptor == null) {
            descriptor = new FunctionFactoryDescriptor(new FilteredAggregateFactory(base));
            if (filteredDescriptors.size() < MAX_CACHED_FILTERED_DESCRIPTORS) {
                filteredDescriptors.put(base, descriptor);
            }
        }
        return descriptor;
    }

    private @Nullable BoundExpression finishConditionalResult(@Nullable BoundExpression result, int expectedType, int pos) throws SqlException {
        if (result == null) {
            return null;
        }
        if (result.getDataType() == expectedType) {
            return result;
        }
        if (result.getDataType() == ColumnType.NULL) {
            return planNodes.constants.next().ofNullOfType(expectedType, pos);
        }
        if (ColumnType.isSymbol(expectedType) && result.getDataType() == ColumnType.STRING) {
            return castIfNeeded(result, ColumnType.SYMBOL, pos, stagedSchema);
        }
        return null;
    }

    private boolean hasLaterStepReference(WindowJoinPlan windowJoin, int stepIndex) {
        if (rewrittenStepIds.size() == 0) {
            return false;
        }
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        hasReferencedRewrittenId = false;
        for (int t = stepIndex + 1, m = steps.size(); t < m; t++) {
            final WindowJoinStep later = steps.getQuick(t);
            if (later.getFilter() != null) {
                later.getFilter().walk(rewrittenIdChecker);
            }
            if (later.getLoExpression() != null) {
                later.getLoExpression().walk(rewrittenIdChecker);
            }
            if (later.getHiExpression() != null) {
                later.getHiExpression().walk(rewrittenIdChecker);
            }
            final ObjList<FunctionExpression> laterAggs = later.getAggregates();
            for (int i = 0, n = laterAggs.size(); i < n && !hasReferencedRewrittenId; i++) {
                laterAggs.getQuick(i).walk(rewrittenIdChecker);
            }
            if (hasReferencedRewrittenId) {
                return true;
            }
        }
        return false;
    }

    private boolean hasNoResidualFilter(WindowJoinStep step) {
        final BoundExpression filter = step.getFilter();
        if (filter == null) {
            return true;
        }
        filterConjuncts.clear();
        LogicalPlans.collectConjuncts(filter, filterConjuncts);
        final OutputSchema scope = step.getScope();
        final OutputSchema slaveOut = step.getSlave().getOutput();
        final int splitIndex = scope.getColumnCount() - slaveOut.getColumnCount();
        final boolean isBatch = context.isBatch();
        int legacyKeyCount = 0;
        for (int i = 0, n = filterConjuncts.size(); i < n; i++) {
            final BoundExpression conjunct = filterConjuncts.getQuick(i);
            if (LogicalPlans.constantTruth(conjunct) == 1) {
                continue;
            }
            if (!isBatch && step.isDynamic()) {
                return false;
            }
            if (!(conjunct instanceof FunctionExpression call) || !call.isEquality()
                    || call.getArgumentCount() != 2
                    || !(call.argumentAt(0) instanceof ColumnExpression left)
                    || !(call.argumentAt(1) instanceof ColumnExpression right)
                    || left.isCast() || right.isCast()) {
                return false;
            }
            final int leftIdx = scope.getColumnIndexById(left.getColumnId());
            final int rightIdx = scope.getColumnIndexById(right.getColumnId());
            if (leftIdx < 0 || rightIdx < 0 || (leftIdx < splitIndex) == (rightIdx < splitIndex)) {
                return false;
            }
            final int masterIdx = Math.min(leftIdx, rightIdx);
            final int slaveIdx = Math.max(leftIdx, rightIdx);
            final int masterType = scope.getColumnType(masterIdx);
            final int slaveType = scope.getColumnType(slaveIdx);
            if (isBatch) {
                if (!LogicalPlans.isExactKeyType(masterType, slaveType)) {
                    return false;
                }
            } else {
                if (++legacyKeyCount > 1
                        || masterType != ColumnType.SYMBOL || slaveType != ColumnType.SYMBOL
                        || !scope.isSymbolTableStatic(masterIdx) || !scope.isSymbolTableStatic(slaveIdx)) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean isDenseEligible(FunctionExpression call, WindowJoinStep step) {
        if (!LogicalPlans.readsOnly(call, currentSlaveOutput)
                || call.isVolatile()
                || !SqlExecutionRequirements.isComputedAhead(call)) {
            return false;
        }
        final int filterLayers = filterLayerCount(call);
        final FunctionFactoryDescriptor baseOverload = unwrapBaseOverload(call);
        if (baseOverload.getAggregateLowering() == null) {
            return false;
        }
        if (filterLayers > 0 && !AggregateFilters.canMask(call)) {
            return false;
        }
        return !step.isIncludePrevailing() || !hasComputedSymbol(call, baseOverload, call.getArgumentCount() - filterLayers);
    }

    private boolean canColumnFailOnPlan(LogicalPlan input, int columnId, ColumnExpression colRef, int depth) {
        if (depth > 16) {
            return true;
        }
        LogicalPlan owner = LogicalPlans.columnOwner(input, columnId);
        while (owner instanceof WindowJoinPlan wj) {
            if (wj.getMaster().getOutput().getColumnIndexById(columnId) >= 0) {
                owner = LogicalPlans.columnOwner(wj.getMaster(), columnId);
                continue;
            }
            final ObjList<WindowJoinStep> steps = wj.getSteps();
            for (int s = 0, m = steps.size(); s < m; s++) {
                final WindowJoinStep step = steps.getQuick(s);
                final IntList ids = step.getAggregateColumnIds();
                for (int i = 0, n = ids.size(); i < n; i++) {
                    if (ids.getQuick(i) == columnId) {
                        return canAggregateFail(step.getAggregates().getQuick(i), step.getSlave());
                    }
                }
            }
            return true;
        }
        if (owner instanceof ProjectPlan project) {
            final int index = project.getOutput().getColumnIndexById(columnId);
            return index < 0 || canExprFailOnPlan(project.getChild(), project.getExpressions().getQuick(index), depth + 1);
        }
        if (owner.getOutput().getColumnIndexById(columnId) < 0) {
            return true;
        }
        return BatchFallibility.canFail(owner, colRef);
    }

    private boolean canExprFailOnPlan(LogicalPlan input, BoundExpression expr, int depth) {
        if (depth > 16) {
            return true;
        }
        return switch (expr) {
            case ConstantExpression _, BindVariableExpression _, TypeExpression _ -> false;
            case ColumnExpression column -> {
                if (column.isCast()) {
                    yield true;
                }
                final int id = column.getColumnId();
                if (input == currentMaster && currentStepIndex > 0 && currentMaster.getOutput().getColumnIndexById(id) < 0) {
                    yield isEarlierStepColumnFallible(id);
                }
                yield canColumnFailOnPlan(input, id, column, depth + 1);
            }
            case FunctionExpression call -> {
                if (BatchFallibility.isExactDecimal(call)) {
                    boolean canFail = false;
                    for (int i = 0, n = call.getArgumentCount(); i < n && !canFail; i++) {
                        canFail = canExprFailOnPlan(input, call.argumentAt(i), depth + 1);
                    }
                    yield canFail;
                }
                if (BatchFallibility.canCallFail(call) || !BatchFallibility.convertsWithoutFailure(call.getDataType())) {
                    yield true;
                }
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    final BoundExpression operand = call.argumentAt(i);
                    if ((operand.getFunctionFlags() & BoundExpression.CONSTANT) == 0
                            && !BatchFallibility.readsWithoutConversion(call, i)
                            && !BatchFallibility.convertsWithoutFailure(operand.getDataType())) {
                        yield true;
                    }
                    if (canExprFailOnPlan(input, operand, depth + 1)) {
                        yield true;
                    }
                }
                yield false;
            }
            default -> true;
        };
    }

    private boolean canMasterExprFail(BoundExpression expr) {
        return canExprFailOnPlan(currentMaster, expr, 0);
    }

    private boolean isEarlierStepColumnFallible(int columnId) {
        if (currentWindowJoin == null || currentStepIndex <= 0) {
            return true;
        }
        final ObjList<WindowJoinStep> steps = currentWindowJoin.getSteps();
        for (int k = 0; k < currentStepIndex; k++) {
            final WindowJoinStep earlier = steps.getQuick(k);
            final IntList ids = earlier.getAggregateColumnIds();
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (ids.getQuick(i) == columnId) {
                    return canAggregateFail(earlier.getAggregates().getQuick(i), earlier.getSlave());
                }
            }
        }
        return true;
    }

    private boolean isSafeMaster(BoundExpression expr) {
        return !expr.isVolatile()
                && !SqlExecutionRequirements.isObserved(expr)
                && !hasSubquery(expr)
                && !Fallibility.mayFailOnColumnValue(expr)
                && !canMasterExprFail(expr);
    }

    private boolean isSafeScopeExpr(BoundExpression expr, int reads) {
        if ((reads & READS_SLAVE) == 0) {
            return isSafeMaster(expr);
        }
        if ((reads & READS_MASTER) == 0) {
            return isSafeSlave(expr);
        }
        return !expr.isVolatile()
                && !SqlExecutionRequirements.isObserved(expr)
                && !hasSubquery(expr)
                && !Fallibility.mayFailOnColumnValue(expr);
    }

    private boolean isSafeSlave(BoundExpression expr) {
        return !expr.isVolatile()
                && !SqlExecutionRequirements.isObserved(expr)
                && !hasSubquery(expr)
                && !Fallibility.mayFailOnColumnValue(expr)
                && !BatchFallibility.canFail(currentSlave, expr);
    }

    private @Nullable BoundExpression preserveMetadata(FunctionExpression origAgg, BoundExpression reconstructed) {
        final RequirementFact fact = RequirementFact.firstAdministrative(origAgg);
        BoundExpression result = reconstructed;
        if (fact != null && RequirementFact.firstAdministrative(result) == null) {
            if (result instanceof FunctionExpression fn) {
                fn.setAdministrativeFact(fact);
            } else if (result instanceof ConstantExpression c) {
                result = context.getRewriter().withAdministrativeFact(c, fact);
            } else {
                return null;
            }
        }
        if (context.getRewriter().hasTrackedSubqueries(origAgg)) {
            context.getRewriter().collectSubqueriesOnto(result, origAgg);
        }
        return result;
    }

    private void rebuildWindowJoinSchema(WindowJoinPlan windowJoin) {
        final OutputSchema output = windowJoin.getOutput();
        final int timestampId = origOutput.getTimestampColumnId();
        output.clear();
        final OutputSchema masterOut = windowJoin.getMaster().getOutput();
        for (int i = 0, n = masterOut.getColumnCount(); i < n; i++) {
            final int origIdx = origOutput.getColumnIndexById(masterOut.getColumnId(i));
            if (origIdx >= 0) {
                output.addColumnFrom(origOutput, origIdx);
            } else {
                output.add(masterOut.getColumnId(i), masterOut.getColumnName(i), masterOut.getColumnType(i),
                        masterOut.getMetadata(i), false, masterOut.getColumnQualifier(i));
            }
            output.setSymbolTableStatic(output.getColumnCount() - 1, masterOut.isSymbolTableStatic(i));
        }
        output.setTimestampColumnId(timestampId);

        takenNames.of(output);
        try {
            final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
            for (int s = 0, m = steps.size(); s < m; s++) {
                final WindowJoinStep step = steps.getQuick(s);
                step.getMasterScope().copyFrom(output);
                final OutputSchema scope = step.getScope();
                scope.copyFrom(output);
                scope.addColumnsFrom(step.getSlave().getOutput(), step.getSlaveAlias());

                final ObjList<FunctionExpression> aggs = step.getAggregates();
                final IntList ids = step.getAggregateColumnIds();
                for (int i = 0, n = aggs.size(); i < n; i++) {
                    final int colId = ids.getQuick(i);
                    final FunctionExpression fn = aggs.getQuick(i);
                    final int origIdx = origOutput.getColumnIndexById(colId);
                    if (origIdx >= 0) {
                        output.addColumnFrom(origOutput, origIdx);
                        output.setSymbolTableStatic(output.getColumnCount() - 1, fn.isSymbolTableStatic());
                        takenNames.take(output.getColumnName(output.getColumnCount() - 1), characterStore);
                    } else {
                        output.addFunctionColumn(colId, takenNames.take(fn.getName(), characterStore), fn, false);
                    }
                }
            }
        } finally {
            takenNames.clear();
        }
    }

    private LogicalPlan rewriteNode(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof WindowJoinPlan windowJoin) || windowJoin.isEmpty()) {
            return plan;
        }
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        final int stepCount = steps.size();
        if (stepCount == 0) {
            return plan;
        }

        origOutput.copyFrom(windowJoin.getOutput());
        final int origCount = origOutput.getColumnCount();
        reconstructedByOutputIndex.clear();
        for (int i = 0; i < origCount; i++) {
            reconstructedByOutputIndex.add(null);
        }

        boolean isAnyStepRewritten = false;
        currentWindowJoin = windowJoin;
        currentMaster = windowJoin.getMaster();
        try {
            int outputOffset = windowJoin.getMaster().getOutput().getColumnCount();
            for (int s = 0; s < stepCount; s++) {
                final WindowJoinStep step = steps.getQuick(s);
                final int aggCount = step.getAggregates().size();
                if (tryDecomposeStep(windowJoin, step, s, outputOffset)) {
                    isAnyStepRewritten = true;
                }
                outputOffset += aggCount;
            }
        } finally {
            currentWindowJoin = null;
            currentMaster = null;
            currentMasterScope = null;
            currentSlave = null;
            currentSlaveOutput = null;
            currentStep = null;
            currentStepIndex = -1;
        }

        if (!isAnyStepRewritten) {
            return plan;
        }

        rebuildWindowJoinSchema(windowJoin);

        // Wrap WindowJoinPlan in a ProjectPlan that restores exact original IDs, names, types, and timestamp.
        final ProjectPlan project = planNodes.projects.next().of(windowJoin, windowJoin.getPosition());
        final OutputSchema joinOutput = windowJoin.getOutput();
        final OutputSchema projOutput = project.getOutput();
        final ObjList<BoundExpression> projExprs = project.getExpressions();
        for (int i = 0; i < origCount; i++) {
            final BoundExpression reconstructed = reconstructedByOutputIndex.getQuick(i);
            if (reconstructed != null) {
                assert reconstructed.getDataType() == origOutput.getColumnType(i);
                projExprs.add(reconstructed);
                projOutput.addColumnFrom(origOutput, i);
                if (ColumnType.isSymbol(origOutput.getColumnType(i))) {
                    final boolean isStatic;
                    if (reconstructed instanceof ColumnExpression col) {
                        final int joinIdx = joinOutput.getColumnIndexById(col.getColumnId());
                        isStatic = joinIdx >= 0 && joinOutput.isSymbolTableStatic(joinIdx);
                    } else {
                        isStatic = false;
                    }
                    projOutput.setSymbolTableStatic(i, isStatic);
                }
            } else {
                projExprs.add(context.columnAt(origOutput, i, windowJoin.getPosition()));
                projOutput.addColumnFrom(origOutput, i);
                if (ColumnType.isSymbol(origOutput.getColumnType(i))) {
                    final int joinIdx = joinOutput.getColumnIndexById(origOutput.getColumnId(i));
                    projOutput.setSymbolTableStatic(i, joinIdx >= 0 && joinOutput.isSymbolTableStatic(joinIdx));
                }
            }
        }
        projOutput.setTimestampIndex(origOutput.getTimestampIndex());
        hasRewrittenAny = true;
        return project;
    }

    private boolean tryDecomposeStep(WindowJoinPlan windowJoin, WindowJoinStep step, int stepIndex, int outputOffset) throws SqlException {
        final ObjList<FunctionExpression> aggregates = step.getAggregates();
        final IntList aggregateIds = step.getAggregateColumnIds();
        final int aggCount = aggregates.size();
        if (aggCount == 0 || step.getNullExtension() != WindowJoinStep.NullExtension.NONE) {
            return false;
        }

        currentStep = step;
        currentStepIndex = stepIndex;
        currentMasterScope = step.getMasterScope();
        currentSlave = step.getSlave();
        currentSlaveOutput = currentSlave.getOutput();

        // Check whether at least one aggregate reads something outside slaveOutput, and gather rewritten IDs.
        rewrittenStepIds.clear();
        for (int i = 0; i < aggCount; i++) {
            if (!LogicalPlans.readsOnly(aggregates.getQuick(i), currentSlaveOutput)) {
                rewrittenStepIds.add(aggregateIds.getQuick(i));
            }
        }
        if (rewrittenStepIds.size() == 0) {
            return false;
        }

        // Step-level gates: no residual filter, no later step referencing rewritten aggregate IDs.
        if (!hasNoResidualFilter(step) || hasLaterStepReference(windowJoin, stepIndex)) {
            return false;
        }

        // Stage untouched pure-slave aggregates first (preserving their column IDs and verifying dense eligibility).
        stagedAggregates.clear();
        stagedColumnIds.clear();
        stagedSchema.copyFrom(currentMasterScope);
        maxStagedAggregates = Math.max(32, aggCount * 4);
        stepReconstructed.clear();
        for (int i = 0; i < aggCount; i++) {
            stepReconstructed.add(null);
        }

        takenNames.of(stagedSchema);
        try {
            for (int i = 0; i < aggCount; i++) {
                final FunctionExpression agg = aggregates.getQuick(i);
                final int colId = aggregateIds.getQuick(i);
                if (!rewrittenStepIds.contains(colId)) {
                    if (!isDenseEligible(agg, step)) {
                        return false;
                    }
                    stagedAggregates.add(agg);
                    stagedColumnIds.add(colId);
                    stagedSchema.addColumnFrom(origOutput, outputOffset + i);
                    takenNames.take(origOutput.getColumnName(outputOffset + i), characterStore);
                }
            }

            // Speculatively decompose every non-pure-slave aggregate in the step (all-or-nothing).
            for (int i = 0; i < aggCount; i++) {
                final int colId = aggregateIds.getQuick(i);
                if (!rewrittenStepIds.contains(colId)) {
                    continue;
                }
                final FunctionExpression origAgg = aggregates.getQuick(i);
                final BoundExpression decomposed = decomposeAggregate(origAgg);
                if (decomposed == null || decomposed.getDataType() != origAgg.getDataType()) {
                    return false;
                }
                final BoundExpression preserved = preserveMetadata(origAgg, decomposed);
                if (preserved == null || context.getRewriter().isDeepened(origAgg, preserved)) {
                    return false;
                }
                final int origNodes = countNodes(origAgg, MAX_RECONSTRUCTED_NODES);
                final int nodeBudget = Math.max(MAX_RECONSTRUCTED_NODES, origNodes * 8);
                if (countNodes(preserved, nodeBudget) > nodeBudget) {
                    return false;
                }
                stepReconstructed.setQuick(i, preserved);
            }
        } finally {
            takenNames.clear();
            maxStagedAggregates = 0;
        }

        // Commit this step's decomposed aggregates and outer reconstructed expressions.
        aggregates.clear();
        aggregates.addAll(stagedAggregates);
        aggregateIds.clear();
        aggregateIds.addAll(stagedColumnIds);
        for (int i = 0; i < aggCount; i++) {
            final BoundExpression expr = stepReconstructed.getQuick(i);
            if (expr != null) {
                reconstructedByOutputIndex.setQuick(outputOffset + i, expr);
            }
        }
        return true;
    }

    private @Nullable BoundExpression wrapCountWithPredicate(BoundExpression predicate, BoundExpression countExpr, int pos) throws SqlException {
        return bindCase3(pos, predicate, countExpr, planNodes.constants.next().ofLong(0L, pos), ColumnType.LONG);
    }

    private FunctionExpression wrapWithSlaveFilter(FunctionExpression baseAgg, @Nullable BoundExpression slaveFilter) throws SqlException {
        if (slaveFilter == null) {
            return baseAgg;
        }
        return planNodes.functions.next().ofFiltered(
                baseAgg,
                filteredDescriptor(baseAgg.getOverload()),
                context.getRewriter().copy(slaveFilter)
        );
    }
}
