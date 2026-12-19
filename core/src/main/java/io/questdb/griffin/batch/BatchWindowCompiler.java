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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.functions.cast.CastStrToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndIntCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndLongCCFunctionFactory;
import io.questdb.griffin.engine.functions.window.EmaDoubleWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.LttbFunctionFactory;
import io.questdb.griffin.engine.functions.window.VwemaDoubleWindowFunctionFactory;
import io.questdb.griffin.engine.table.LttbAlgorithm;
import io.questdb.griffin.engine.table.M4Algorithm;
import io.questdb.griffin.engine.table.MinMaxAlgorithm;
import io.questdb.griffin.engine.table.SubsampleAlgorithm;
import io.questdb.griffin.engine.functions.window.FollowingRowsFrame;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Decimals;
import io.questdb.std.DoubleList;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The routing table of the window families: the kernel a bound window call binds, an exhaustive switch over
 * {@link WindowLowering.Family}. A call whose factory declares no family has no kernel yet, and a window runs on
 * kernels only when every call of it has one, see {@link #isRouted}.
 */
public final class BatchWindowCompiler {
    private BatchWindowCompiler() {
    }

    private static final ObjList<BoundExpression> NO_PARTITION_KEYS = new ObjList<>(0);

    /** The partition expressions this ordinary window's bound SQL function visits. */
    static ObjList<BoundExpression> partitionInputs(FunctionExpression call, WindowSpec spec) {
        final ObjList<BoundExpression> keys = spec.getPartitionBy();
        if (keys.size() == 0 || spec.getExclusionKind() != WindowExpression.EXCLUDE_NO_OTHERS || spec.getRowsHi() != 0) {
            return keys;
        }
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        if (family == WindowLowering.Family.LAST_VALUE && !spec.isIgnoreNulls() && spec.getOrderByColumnIds().size() > 0
                && spec.getRowsLo() <= 0) {
            // The inclusive LAST getter takes its value directly from the current record, including at RANGE peers.
            return NO_PARTITION_KEYS;
        }
        if (spec.getFramingMode() != WindowExpression.FRAMING_ROWS || spec.getRowsLo() != 0 || family == null) {
            return keys;
        }
        return switch (family) {
            case AVG, COUNT, KSUM, LAST_VALUE, MAX, MIN, SUM -> NO_PARTITION_KEYS;
            default -> keys;
        };
    }

    /**
     * Whether each call has a kernel for the input and frame. Ordinary windows with random arguments visit each
     * call in its window order. Ordinary windows can read completed values from their WAL pre-evaluation stage.
     * A checkpointed refresh schedules its own arguments.
     * <ul>
     *     <li>A rank() over rows its input delivers in the window's order keeps the keys of its partition's last row, so
     *     they have a fixed-width representation. An indexed SYMBOL supplies its static dictionary key.</li>
     * </ul>
     */
    static boolean isRouted(WindowPlan plan) {
        return isRouted(plan, true);
    }

    static boolean isRouted(WindowPlan plan, boolean isOrdinaryWindow) {
        boolean readsRandom = false;
        boolean hasVolatileWholeKey = false;
        final OutputSchema input = plan.getChild().getOutput();
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            if (family == null) {
                return false;
            }
            for (int a = 0, m = call.getArgumentCount(); a < m; a++) {
                final BoundExpression value = call.argumentAt(a);
                readsRandom |= (value.getFunctionFlags() & BoundExpression.RANDOM) != 0;
                if (SqlExecutionRequirements.requiresLiveWalProgress(value) && !(isOrdinaryWindow && PreEvaluation.isComputed(value)
                        && readsStagedArgument(plan, call, a))) {
                    return false;
                }
            }
            final ObjList<BoundExpression> keys = isOrdinaryWindow ? partitionInputs(call, spec) : spec.getPartitionBy();
            for (int k = 0, m = keys.size(); k < m; k++) {
                final BoundExpression key = keys.getQuick(k);
                readsRandom |= (key.getFunctionFlags() & BoundExpression.RANDOM) != 0;
                hasVolatileWholeKey |= materializesVolatileWholeKey(call, spec, key);
                if (SqlExecutionRequirements.requiresLiveWalProgress(key)
                        && !(isOrdinaryWindow && PreEvaluation.isComputed(key) && (BatchOperatorLowering.stagesWindowWaits(plan) || canResumeSlidingMax(plan)))) {
                    return false;
                }
            }
            if ((family == WindowLowering.Family.RANK || family == WindowLowering.Family.DENSE_RANK) && spec.isOrderDelivered()
                    && !canStorePeerKeys(spec, input)) {
                return false;
            }
        }
        if (isOrdinaryWindow && hasVolatileWholeKey && !canMaterializeBeforeWindowInputs(plan)
                && !readsWholeKeyWithValue(plan) && !readsWholeFirstAsRowsArrive(plan) && wholeInputKeyCall(plan) < 0) {
            return false;
        }
        if (readsRandom) {
            if (!isOrdinaryWindow) {
                return false;
            }
            for (int i = 0; i < plan.getFunctions().size(); i++) {
                if (!canStreamInWindowOrder(plan.getFunctions().getQuick(i), plan.getSpecs().getQuick(i))) {
                    return canPrepareRetainedInputs(plan);
                }
            }
        }
        return true;
    }

    /** The two changing partitions are acquired in their common comparator traversal. */
    private static boolean sharesWholeComparator(WindowPlan plan) {
        if (plan.getAlgorithm() != WindowPlan.Algorithm.CACHED || plan.getFunctions().size() != 2) {
            return false;
        }
        final WindowSpec first = plan.getSpecs().getQuick(0);
        final WindowSpec second = plan.getSpecs().getQuick(1);
        return !first.isOrderDelivered() && !second.isOrderDelivered()
                && first.getOrderByColumnIds().equals(second.getOrderByColumnIds())
                && first.getOrderByDirections().equals(second.getOrderByDirections())
                && !hasStablePartitionKeys(plan, first.getPartitionBy()) && !hasStablePartitionKeys(plan, second.getPartitionBy());
    }

    /** The whole-window call that records a changing partition during the input pass. */
    static int wholeInputKeyCall(WindowPlan plan) {
        final int calls = plan.getFunctions().size();
        final boolean sortedCount = calls == 1 && plan.getAlgorithm() == WindowPlan.Algorithm.CACHED
                && plan.getFunctions().getQuick(0).getOverload().getWindowLowering() == WindowLowering.Family.COUNT
                && plan.getSpecs().getQuick(0).getOrderByColumnIds().size() > 0 && !plan.getSpecs().getQuick(0).isOrderDelivered();
        if (calls < 2 && !sortedCount) {
            return -1;
        }
        int count = -1;
        int pair = -1;
        boolean onlyDecimalSums = true;
        for (int i = 0; i < calls; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final WindowFrame frame = shapeOf(spec);
            if (!frame.isWhole() || frame.isExcludingCurrent || spec.getFramingMode() != WindowExpression.FRAMING_ROWS
                    && !(sortedCount && spec.getFramingMode() == WindowExpression.FRAMING_RANGE)
                    || spec.getOrderByColumnIds().size() > 0 && !spec.isOrderDelivered() && !sortedCount && !sharesWholeComparator(plan)) {
                return -1;
            }
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            if (hasStablePartitionKeys(plan, spec.getPartitionBy())) {
                final boolean decimalSum = family == WindowLowering.Family.SUM && isDecimal(call);
                if (!decimalSum && !(family == WindowLowering.Family.AVG && isDecimal(call))
                        && family != WindowLowering.Family.COUNT && family != WindowLowering.Family.LAST_VALUE
                        || PlanRules.firstUnstable(call.getArguments()) != null || SqlExecutionRequirements.requiresLiveWalProgress(call)) {
                    return -1;
                }
                onlyDecimalSums &= decimalSum;
                continue;
            }
            if (family == WindowLowering.Family.COUNT && count < 0) {
                count = i;
            } else if (pair < 0 && (family == WindowLowering.Family.CORR || family == WindowLowering.Family.COVAR_POP || family == WindowLowering.Family.COVAR_SAMP)) {
                pair = i;
            } else {
                return -1;
            }
            boolean observesKey = false;
            for (int k = 0; k < spec.getPartitionBy().size(); k++) {
                final BoundExpression key = spec.getPartitionBy().getQuick(k);
                if (SqlExecutionRequirements.requiresLiveWalProgress(key)) {
                    return -1;
                }
                if (key.isVolatile() || (key.getFunctionFlags() & BoundExpression.RANDOM) != 0) {
                    if (!materializesVolatileWholeKey(call, spec, key)) {
                        return -1;
                    }
                    observesKey = true;
                }
            }
            if (!observesKey) {
                return -1;
            }
        }
        if (sortedCount) {
            // An undelivered COUNT first sees each changing key in its sorted pass, even without an operand.
            return count;
        }
        final int owner;
        if (count >= 0 && pair >= 0) {
            if (calls != 2) {
                return -1;
            }
            // COUNT observes every row of a shared window. An independent pair defers its missing values to the result pass.
            owner = WindowKernels.samePartitionSource(plan.getSpecs().getQuick(count).getPartitionBy(),
                    plan.getSpecs().getQuick(pair).getPartitionBy()) ? count : pair;
        } else if (pair >= 0) {
            owner = pair;
        } else if (count >= 0 && onlyDecimalSums && plan.getFunctions().getQuick(count).getArgumentCount() == 1) {
            owner = count;
        } else {
            return -1;
        }
        return BatchOperatorLowering.windowWaits(plan) || !canMaterializeBeforeWindowInputs(plan) ? owner : -1;
    }

    /** A retained call observes the partition and value in its own input or result traversal. */
    static boolean readsWholeKeyWithValue(WindowPlan plan) {
        if (!recordsSingleWholeKeys(plan)) {
            return false;
        }
        final FunctionExpression call = plan.getFunctions().getQuick(0);
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        if (SqlExecutionRequirements.requiresLiveWalProgress(call)
                || family == WindowLowering.Family.LAST_VALUE && !canMaterializeBeforeWindowInputs(plan)) {
            return true;
        }
        if (family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG || readsFiniteValuesBeforeKey(call)) {
            return !canMaterializeBeforeWindowInputs(plan);
        }
        if (family == WindowLowering.Family.COUNT) {
            return call.getArgumentCount() == 1 && !isInfallibleWindowInput(plan.getChild(), call.argumentAt(0));
        }
        final BoundExpression value = call.argumentAt(0);
        final LogicalPlan input = plan.getChild();
        if (value.isVolatile() || (value.getFunctionFlags() & BoundExpression.RANDOM) != 0 || !isInfallibleWindowInput(input, value)) {
            return true;
        }
        final ObjList<BoundExpression> keys = plan.getSpecs().getQuick(0).getPartitionBy();
        for (int i = 0; i < keys.size(); i++) {
            if (!isInfallibleWindowInput(input, keys.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /** A stored text conversion can prepare a block and retain its first failed cell until that row's key has run. */
    static boolean canBatchCheckedCount(WindowPlan plan, BoundExpression value) {
        return plan.getFunctions().getQuick(0).getOverload().getWindowLowering() == WindowLowering.Family.COUNT
                && value instanceof FunctionExpression cast
                && (cast.getOverload().getImplementation() instanceof CastStrToDecimalFunctionFactory
                || cast.getOverload().getImplementation() instanceof CastVarcharToDecimalFunctionFactory)
                && cast.argumentAt(0) instanceof ColumnExpression column
                && LogicalPlans.columnSource(plan.getChild(), column.getColumnId()) instanceof ScanPlan;
    }

    static boolean readsFiniteValuesBeforeKey(FunctionExpression call) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        return family != null && call.getDataType() == ColumnType.DOUBLE && switch (family) {
            case AVG, CORR, COVAR_POP, COVAR_SAMP, KSUM, MAX, MIN, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP -> true;
            default -> false;
        };
    }

    /** A stored operand or COUNT(*) leaves just the keys to observe during the first pass. */
    private static boolean canRecordKeysBeforeWholeCount(WindowPlan plan) {
        if (!recordsSingleWholeKeys(plan)) {
            return false;
        }
        final FunctionExpression call = plan.getFunctions().getQuick(0);
        if (call.getOverload().getWindowLowering() != WindowLowering.Family.COUNT) {
            return false;
        }
        if (call.getArgumentCount() == 0) {
            return true;
        }
        final BoundExpression value = call.argumentAt(0);
        final int type = argumentType(call, 0);
        return !value.isVolatile() && (value.getFunctionFlags() & BoundExpression.RANDOM) == 0
                && !SqlExecutionRequirements.requiresLiveWalProgress(value) && isInfallibleWindowInput(plan.getChild(), value)
                && (type == value.getDataType() || BatchConversions.convertsWithoutFailure(value.getDataType()));
    }

    private static boolean recordsSingleWholeKeys(WindowPlan plan) {
        if (plan.getFunctions().size() != 1) {
            return false;
        }
        final FunctionExpression call = plan.getFunctions().getQuick(0);
        final WindowSpec spec = plan.getSpecs().getQuick(0);
        final WindowFrame frame = shapeOf(spec);
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        final boolean sortedMembership = readsFirstSortedMembership(plan, call, spec);
        if (family != WindowLowering.Family.COUNT && family != WindowLowering.Family.NTH_VALUE
                && !(family == WindowLowering.Family.FIRST_VALUE && frame.isIgnoreNulls)
                && !sortedMembership && !(spec.getFramingMode() == WindowExpression.FRAMING_ROWS
                && (family == WindowLowering.Family.LAST_VALUE || readsFiniteValuesBeforeKey(call)
                || (family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG) && isDecimal(call)))
                || !frame.isWhole() || frame.isExcludingCurrent
                || spec.getOrderByColumnIds().size() > 0 && !spec.isOrderDelivered() && !sortedMembership) {
            return false;
        }
        boolean recordsMembership = false;
        for (int i = 0; i < spec.getPartitionBy().size(); i++) {
            final BoundExpression key = spec.getPartitionBy().getQuick(i);
            final boolean sharedKey = materializesVolatileWholeKey(call, spec, key);
            if (SqlExecutionRequirements.requiresLiveWalProgress(key)
                    || !sharedKey && (key.isVolatile() || (key.getFunctionFlags() & BoundExpression.RANDOM) != 0)) {
                return false;
            }
            recordsMembership |= sharedKey;
        }
        return recordsMembership;
    }

    private static boolean readsFirstSortedMembership(WindowPlan plan, FunctionExpression call, WindowSpec spec) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        return plan.getFunctions().size() == 1 && plan.getAlgorithm() == WindowPlan.Algorithm.CACHED
                && (readsFiniteValuesBeforeKey(call) || family == WindowLowering.Family.LAST_VALUE
                || (family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG) && isDecimal(call))
                && (spec.getFramingMode() == WindowExpression.FRAMING_ROWS || spec.getFramingMode() == WindowExpression.FRAMING_RANGE)
                && !spec.isOrderDelivered() && spec.getOrderByColumnIds().size() > 0;
    }

    /** Recording all row memberships cannot cross an earlier failing key, argument or reduction. */
    static boolean canMaterializeBeforeWindowInputs(WindowPlan plan) {
        final LogicalPlan input = plan.getChild();
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            // A changing key belongs to the row where the sorted window first reads it.
            if (!supportsMaterializedWholePartitions(call, spec) || readsFirstSortedMembership(plan, call, spec) && recordsSingleWholeKeys(plan)) {
                return false;
            }
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            for (int k = 0; k < spec.getPartitionBy().size(); k++) {
                if (!isInfallibleWindowInput(input, spec.getPartitionBy().getQuick(k)) && !canRecordKeysBeforeWholeCount(plan)) {
                    return false;
                }
            }
            for (int a = 0; a < call.getArgumentCount(); a++) {
                final BoundExpression value = call.argumentAt(a);
                final int type = argumentType(call, a);
                if (!isInfallibleWindowInput(input, value) || type != ColumnType.UNDEFINED && type != value.getDataType()
                        && !BatchConversions.convertsWithoutFailure(value.getDataType())) {
                    return false;
                }
            }
            if ((family == WindowLowering.Family.AVG || family == WindowLowering.Family.SUM) && isDecimal(call)) {
                final int type = argumentType(call, 0);
                // A retained partition has at most Integer.MAX_VALUE rows, adding at most ten decimal digits.
                // Smaller inputs use widened accumulators. A 256-bit sum or a rescaled quotient can exceed 76 digits.
                final int precision = ColumnType.getDecimalPrecision(type);
                if (precision + 10 > Decimals.MAX_PRECISION || family == WindowLowering.Family.AVG && call.getArgumentCount() == 2
                        && (ColumnType.getDecimalScale(call.getDataType()) < ColumnType.getDecimalScale(type)
                        || ColumnType.getDecimalPrecision(call.getDataType()) + 10 > Decimals.MAX_PRECISION)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean isInfallibleWindowInput(LogicalPlan input, BoundExpression value) {
        if (!BatchAggregatePlanner.canFail(input, value)) {
            return true;
        }
        if (!(value instanceof FunctionExpression call)) {
            return false;
        }
        if (call.getOverload().getImplementation() instanceof RndIntCCFunctionFactory
                || call.getOverload().getImplementation() instanceof RndLongCCFunctionFactory) {
            // These factories use the inclusive range and null rate as divisors in their result's width.
            if (!(call.argumentAt(0) instanceof ConstantExpression low) || !(call.argumentAt(1) instanceof ConstantExpression high)
                    || !(call.argumentAt(2) instanceof ConstantExpression rate)) {
                return false;
            }
            final long range = high.getLongValue() - low.getLongValue() + 1;
            return low.getLongValue() < high.getLongValue() && rate.getLongValue() >= 0 && range > 0
                    && (call.getDataType() == ColumnType.LONG || range <= Integer.MAX_VALUE);
        }
        if (call.getOverload().getScalarLowering() == ScalarLowering.Operation.CAST) {
            final BoundExpression source = call.argumentAt(0);
            final int from = source.getDataType();
            final int to = call.getDataType();
            if (to == ColumnType.DOUBLE && ColumnType.isDecimal(from)) {
                return isInfallibleWindowInput(input, source);
            }
            final int integralDigits = switch (ColumnType.tagOf(from)) {
                case ColumnType.BYTE -> 3;
                case ColumnType.SHORT -> 5;
                case ColumnType.INT -> 10;
                case ColumnType.LONG -> 19;
                default -> 0;
            };
            return integralDigits > 0 && (to == ColumnType.DOUBLE || ColumnType.isDecimal(to)
                    && ColumnType.getDecimalPrecision(to) - ColumnType.getDecimalScale(to) >= integralDigits)
                    && isInfallibleWindowInput(input, source);
        }
        if (BatchScalarCompiler.canFail(call) || !BatchConversions.convertsWithoutFailure(call.getDataType())) {
            return false;
        }
        for (int a = 0; a < call.getArgumentCount(); a++) {
            final BoundExpression argument = call.argumentAt(a);
            if (!BatchConversions.convertsWithoutFailure(argument.getDataType()) || !isInfallibleWindowInput(input, argument)) {
                return false;
            }
        }
        return true;
    }

    static boolean materializesVolatileWholeKey(FunctionExpression call, WindowSpec spec, BoundExpression key) {
        return (key.isVolatile() || (key.getFunctionFlags() & BoundExpression.RANDOM) != 0)
                && !SqlExecutionRequirements.requiresLiveWalProgress(key)
                && supportsMaterializedWholePartitions(call, spec)
                && hasOnlyRandomOrTransactionLeaves(key);
    }

    private static boolean hasOnlyRandomOrTransactionLeaves(BoundExpression value) {
        if (!(value instanceof FunctionExpression call)) {
            return false;
        }
        if (call.getOverload().getImplementation() instanceof RndFunctionFactory
                || call.getOverload().getScalarLowering() == ScalarLowering.Operation.TXID_CURRENT) {
            return true;
        }
        boolean hasVolatileArgument = false;
        for (int i = 0; i < call.getArgumentCount(); i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (argument.isVolatile() || (argument.getFunctionFlags() & BoundExpression.RANDOM) != 0) {
                if (!hasOnlyRandomOrTransactionLeaves(argument)) {
                    return false;
                }
                hasVolatileArgument = true;
            }
        }
        return hasVolatileArgument && call.getOverload().getScalarLowering() != null;
    }

    private static boolean supportsMaterializedWholePartitions(FunctionExpression call, WindowSpec spec) {
        final WindowFrame frame = shapeOf(spec);
        if (!frame.isWhole() || frame.isExcludingCurrent) {
            return false;
        }
        // The retained evaluator stores one partition id per source row, including the rows skipped by an aggregate.
        return switch (call.getOverload().getWindowLowering()) {
            case AVG, CORR, COUNT, COVAR_POP, COVAR_SAMP, KSUM, FIRST_VALUE, LAST_VALUE, NTH_VALUE, MAX, MIN, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP -> true;
            default -> false;
        };
    }

    /** Whether retained kernels can read each argument in the pass and row order of its frame. */
    static boolean canPrepareRetainedInputs(WindowPlan plan) {
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec callSpec = plan.getSpecs().getQuick(i);
            final ObjList<BoundExpression> keys = partitionInputs(call, callSpec);
            for (int k = 0; k < keys.size(); k++) {
                final BoundExpression key = keys.getQuick(k);
                if ((key.isVolatile() || BatchAggregatePlanner.canFail(plan.getChild(), key))
                        && !materializesVolatileWholeKey(call, callSpec, key) && !readsWholeKeyWithValue(plan)
                        && !canRecordKeysBeforeWholeCount(plan)) {
                    return false;
                }
            }
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            switch (family) {
                case AVG, CORR, COUNT, COVAR_POP, COVAR_SAMP, KSUM, MAX, MIN, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP -> {
                    final WindowSpec spec = plan.getSpecs().getQuick(i);
                    final WindowFrame frame = shapeOf(spec);
                    final boolean singlePassDecimal = (family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG)
                            && ColumnType.isDecimal(call.getDataType()) && !frame.isEmpty() && frame.hi <= 0;
                    if (!frame.isWhole() && !singlePassDecimal
                            && !(isSlidingDoubleMax(call, frame) && BatchOperatorLowering.windowWaits(plan))
                            && !FollowingRowsFrame.isFollowingRows(spec.getFramingMode(), spec.getRowsLo(), spec.getRowsHi(), spec.getExclusionKind())) {
                        return false;
                    }
                }
                case FIRST_VALUE, LAST_VALUE, NTH_VALUE -> {
                    final WindowSpec spec = plan.getSpecs().getQuick(i);
                    final WindowFrame frame = shapeOf(spec);
                    if (!WindowValueKernels.isRunningValue(frame) && !(frame.isWhole() && !frame.isExcludingCurrent)
                            && !FollowingRowsFrame.isFollowingRows(spec.getFramingMode(), spec.getRowsLo(), spec.getRowsHi(), spec.getExclusionKind())) {
                        return false;
                    }
                }
                case CUME_DIST, DENSE_RANK, LAG, LEAD, NTILE, PERCENT_RANK, RANK, ROW_NUMBER -> {
                }
                default -> {
                    return false;
                }
            }
        }
        return true;
    }

    /** Whether a streamed window can consume completed WAL values up to exactly the consumer's row demand. */
    static boolean canStageStreamingWait(WindowPlan plan) {
        boolean waits = false;
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            if (!canStageStreamingInputs(plan, call, plan.getSpecs().getQuick(i))) {
                return false;
            }
            waits |= SqlExecutionRequirements.requiresLiveWalProgress(call);
        }
        return waits;
    }

    /** Whether to resume the call that owns a waiting row, including calls after an intrinsically fallible DECIMAL sum. */
    static boolean needsResumableInputs(WindowPlan plan) {
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            if ((family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG) && isDecimal(call)) {
                return true;
            }
            if ((family == WindowLowering.Family.FIRST_VALUE || family == WindowLowering.Family.NTH_VALUE)
                    && SqlExecutionRequirements.requiresLiveWalProgress(call.argumentAt(0))) {
                return true;
            }
        }
        return false;
    }

    private static boolean canStageStreamingInputs(WindowPlan plan, FunctionExpression call, WindowSpec spec) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        final boolean currentAggregate = family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG
                || family == WindowLowering.Family.COUNT;
        if (family == null || (call.getFunctionFlags() & BoundExpression.MULTI_PASS) != 0
                || !spec.isOrderDelivered() && spec.getOrderByColumnIds().size() > 0) {
            return false;
        }
        final int operands;
        if (family == WindowLowering.Family.ROW_NUMBER || family == WindowLowering.Family.RANK || family == WindowLowering.Family.DENSE_RANK) {
            operands = 0;
        } else if (family == WindowLowering.Family.EMA || family == WindowLowering.Family.VWEMA) {
            operands = family == WindowLowering.Family.EMA ? 1 : 2;
        } else if (family == WindowLowering.Family.FIRST_VALUE || family == WindowLowering.Family.NTH_VALUE) {
            final WindowFrame frame = shapeOf(spec);
            // Finite rings read each reached input. Running and current ordinals select their own rows.
            final boolean finite = frame.lo != Long.MIN_VALUE && frame.lo < 0 && frame.hi <= 0 && !frame.isEmpty();
            final boolean current = frame.lo == 0 && frame.hi == 0;
            if (!finite && !current && !WindowValueKernels.isRunningValue(frame)) {
                return false;
            }
            operands = 1;
        } else if (family == WindowLowering.Family.LAST_VALUE) {
            final WindowFrame frame = shapeOf(spec);
            if (frame.isIgnoreNulls ? frame.hi > 0 || frame.isEmpty()
                    : !WindowValueKernels.isCurrentLastValue(frame) && !WindowValueKernels.isDelayedLastValue(frame)
                    && !(frame.isBoundedPrecedingRange() && !frame.isExcludingCurrent)) {
                return false;
            }
            operands = 1;
        } else if (family == WindowLowering.Family.LAG) {
            // With no default expression this offset reads its current value exactly once on every input row.
            if (call.getArgumentCount() > 2) {
                return false;
            }
            operands = 1;
        } else {
            operands = frameAggregateOperands(call);
            final WindowFrame frame = shapeOf(spec);
            final boolean rescaledAverage = family == WindowLowering.Family.AVG && isDecimal(call) && call.getArgumentCount() == 2;
            if (operands < 0 || call.getArgumentCount() != operands && !rescaledAverage || frame.hi > 0 || frame.lo == 0 && !currentAggregate || frame.isEmpty()) {
                return false;
            }
        }
        boolean waits = false;
        for (int a = 0; a < operands; a++) {
            final BoundExpression value = call.argumentAt(argumentPosition(call, a));
            if (value.getDataType() != argumentType(call, a) && !BatchConversions.convertsWithoutFailure(value.getDataType())) {
                return false;
            }
            if (SqlExecutionRequirements.requiresLiveWalProgress(value)) {
                if (waits || !PreEvaluation.isComputed(value)) {
                    return false;
                }
                waits = true;
            } else if (value.isVolatile() || BatchAggregatePlanner.canFail(plan.getChild(), value)) {
                return false;
            }
        }
        return hasStablePartitionKeys(plan, partitionInputs(call, spec));
    }

    /** A waiting sliding maximum consumes its keys and arguments in its window's traversal. */
    static boolean canResumeSlidingMax(WindowPlan plan) {
        boolean hasSlidingMax = false;
        boolean allStream = true;
        boolean waits = false;
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            if (family == null) {
                return false;
            }
            final WindowFrame frame = shapeOf(spec);
            final boolean sliding = isSlidingDoubleMax(call, frame);
            hasSlidingMax |= sliding;
            allStream &= canStreamInWindowOrder(call, spec);
            if (BatchOperatorLowering.windowReadsWal(call, spec)) {
                if (!sliding && ((family != WindowLowering.Family.SUM && family != WindowLowering.Family.AVG)
                        || call.getDataType() != ColumnType.DOUBLE || !(frame.isWhole() || frame.isBoundedPrecedingRows() || frame.isBoundedPrecedingRange()))) {
                    return false;
                }
                waits = true;
            }
        }
        if (!waits || !hasSlidingMax) {
            return false;
        }
        if (allStream) {
            return true;
        }
        // The retained argument pass reads stable partitions before it consumes each call in comparator order.
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            if (!hasStablePartitionKeys(plan, partitionInputs(plan.getFunctions().getQuick(i), plan.getSpecs().getQuick(i)))) {
                return false;
            }
        }
        return canPrepareRetainedInputs(plan);
    }

    private static boolean isSlidingDoubleMax(FunctionExpression call, WindowFrame frame) {
        return call.getOverload().getWindowLowering() == WindowLowering.Family.MAX && call.getDataType() == ColumnType.DOUBLE
                && (frame.isBoundedPrecedingRows() || frame.isBoundedPrecedingRange() && frame.lo < 0);
    }

    /** The only computed DOUBLE of a sorted extrema pass can fill its argument buffer in chunks up to its wait. */
    static int sortedSlidingDoubleSlot(WindowPlan plan) {
        if (plan.getFunctions().size() > 2 || !canResumeSlidingMax(plan)) {
            return -1;
        }
        int slot = -1;
        final WindowSpec first = plan.getSpecs().getQuick(0);
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            final WindowFrame frame = shapeOf(spec);
            if (!(frame.isWhole() || frame.isBoundedPrecedingRows() || frame.isBoundedPrecedingRange())
                    || family != WindowLowering.Family.MAX && family != WindowLowering.Family.SUM && family != WindowLowering.Family.AVG
                    || call.getArgumentCount() != 1 || call.getDataType() != ColumnType.DOUBLE || spec.isOrderDelivered() || spec.getOrderByColumnIds().size() == 0
                    || !first.getOrderByColumnIds().equals(spec.getOrderByColumnIds()) || !first.getOrderByDirections().equals(spec.getOrderByDirections())) {
                return -1;
            }
            final ObjList<BoundExpression> keys = spec.getPartitionBy();
            for (int k = 0; k < keys.size(); k++) {
                if (!(keys.getQuick(k) instanceof ColumnExpression column) || column.isCast()) {
                    return -1;
                }
            }
            if (!hasStablePartitionKeys(plan, keys)) {
                return -1;
            }
            final BoundExpression value = call.argumentAt(0);
            if (SqlExecutionRequirements.requiresLiveWalProgress(value)) {
                if (slot >= 0) {
                    return -1;
                }
                slot = WindowKernels.slot(i, 0);
            } else if (!(value instanceof ColumnExpression column) || column.isCast() || column.getDataType() != ColumnType.DOUBLE
                    || BatchAggregatePlanner.canFail(plan.getChild(), value)) {
                return -1;
            }
        }
        return slot;
    }

    /** Whether the kernel consumes this argument from its prepared input columns. */
    private static boolean readsStagedArgument(WindowPlan plan, FunctionExpression call, int position) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        if (family == WindowLowering.Family.FIRST_VALUE || family == WindowLowering.Family.NTH_VALUE) {
            return position == 0 && (canStageStreamingWait(plan) || canResumeWholeInputs(plan) || canResumeFollowingOrdinalInputs(plan)
                    || readsWholeFirstAsRowsArrive(plan));
        }
        for (int a = 0; a < WindowKernels.ARGUMENTS; a++) {
            if (argumentType(call, a) != ColumnType.UNDEFINED && argumentPosition(call, a) == position) {
                return BatchOperatorLowering.stagesWindowWaits(plan) || canResumeSlidingMax(plan) || canResumeWholeInputs(plan);
            }
        }
        return false;
    }

    private static int frameAggregateOperands(FunctionExpression call) {
        return switch (call.getOverload().getWindowLowering()) {
            case AVG, SUM -> call.getDataType() == ColumnType.DOUBLE || isDecimal(call) ? 1 : 0;
            case COUNT -> call.getArgumentCount();
            case KSUM, MAX, MIN, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP -> 1;
            case CORR, COVAR_POP, COVAR_SAMP -> 2;
            default -> -1;
        };
    }

    /** An unbounded-start FIRST or NTH reads the selected values of each bounded-following partition. */
    static boolean canResumeFollowingOrdinalInputs(WindowPlan plan) {
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final WindowFrame frame = shapeOf(spec);
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            if (family != WindowLowering.Family.FIRST_VALUE && family != WindowLowering.Family.NTH_VALUE
                    || frame.lo != Long.MIN_VALUE || frame.hi <= 0 || frame.hi == Long.MAX_VALUE
                    || frame.isIgnoreNulls && family != WindowLowering.Family.FIRST_VALUE
                    || frame.isExcludingCurrent || spec.getFramingMode() != WindowExpression.FRAMING_ROWS
                    || !spec.isOrderDelivered() && spec.getOrderByColumnIds().size() > 0) {
                return false;
            }
            if (!hasStablePartitionKeys(plan, spec.getPartitionBy())) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasStablePartitionKeys(WindowPlan plan, ObjList<BoundExpression> keys) {
        for (int k = 0; k < keys.size(); k++) {
            final BoundExpression key = keys.getQuick(k);
            if (key.isVolatile() || SqlExecutionRequirements.requiresLiveWalProgress(key) || BatchAggregatePlanner.canFail(plan.getChild(), key)) {
                return false;
            }
        }
        return true;
    }

    private static boolean readsWholeFirstAsRowsArrive(WindowPlan plan) {
        if (plan.getFunctions().size() != 1) {
            return false;
        }
        final FunctionExpression call = plan.getFunctions().getQuick(0);
        final WindowSpec spec = plan.getSpecs().getQuick(0);
        final WindowFrame frame = shapeOf(spec);
        if (call.getOverload().getWindowLowering() != WindowLowering.Family.FIRST_VALUE
                || !frame.isWhole() || frame.isIgnoreNulls || frame.isExcludingCurrent
                || spec.getOrderByColumnIds().size() > 0 && !spec.isOrderDelivered()
                || !canStreamInWindowOrder(call, spec)) {
            return false;
        }
        for (int i = 0; i < spec.getPartitionBy().size(); i++) {
            if (SqlExecutionRequirements.requiresLiveWalProgress(spec.getPartitionBy().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /** A whole partition reads aggregate inputs in forward order and LAST captures in backward order. */
    static boolean canResumeWholeInputs(WindowPlan plan) {
        final boolean recordsInputKey = wholeInputKeyCall(plan) >= 0;
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final WindowFrame frame = shapeOf(spec);
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            final boolean readsSortedKey = recordsInputKey || readsFirstSortedMembership(plan, call, spec) && recordsSingleWholeKeys(plan);
            if (family == null || family != WindowLowering.Family.LAST_VALUE && family != WindowLowering.Family.FIRST_VALUE
                    && family != WindowLowering.Family.NTH_VALUE && frameAggregateOperands(call) < 0
                    || !frame.isWhole() || frame.isExcludingCurrent
                    || !readsSortedKey && (spec.getFramingMode() != WindowExpression.FRAMING_ROWS
                    || !spec.isOrderDelivered() && spec.getOrderByColumnIds().size() > 0)) {
                return false;
            }
            if (!hasStablePartitionKeys(plan, spec.getPartitionBy()) && !readsWholeKeyWithValue(plan) && !recordsInputKey) {
                return false;
            }
        }
        return true;
    }

    /** Whether a retained pass can consume this call one row at a time in its declared traversal. */
    static boolean canStreamInWindowOrder(FunctionExpression call, WindowSpec spec) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        return family == WindowLowering.Family.LEAD || family == WindowLowering.Family.RANK || family == WindowLowering.Family.DENSE_RANK
                || (call.getFunctionFlags() & BoundExpression.MULTI_PASS) == 0 && isStreamable(call, spec);
    }

    /**
     * Whether the kernel of {@code call} in the window of {@code spec} streams rows: a routed window streams when its
     * input delivers the rows in the order of each of its windows and every call streams, by legacy's pass count and by
     * this table, see {@link BatchOperatorLowering#isStreamed}. A family streams unless it reads the whole partition, a
     * distribution of an order or ntile(), or rows after the current one, lead() at an offset, which legacy never
     * streams, and a value family's frame that ends after the current row. That includes the frames legacy streams with
     * wrong rows (design D4), whose PostgreSQL rows read the whole partition: a RANGE frame UNBOUNDED on both sides, and
     * one without ORDER BY that excludes the current row.
     */
    static boolean isStreamable(FunctionExpression call, WindowSpec spec) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        assert family != null;
        return switch (family) {
            case AVG, CORR, COUNT, COVAR_POP, COVAR_SAMP, KSUM, MAX, MIN, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP ->
                    WindowFrameKernels.isStreamable(shapeOf(spec));
            case CUME_DIST, PERCENT_RANK -> spec.getOrderByColumnIds().size() == 0;
            case DENSE_RANK, EMA, LAG, LEAD, RANK, ROW_NUMBER, VWEMA -> true;
            case PERCENTILE_CONT, PERCENTILE_DISC -> shapeOf(spec).isEmpty();
            case FIRST_VALUE -> WindowValueKernels.isStreamable(WindowValueKernels.FIRST, shapeOf(spec));
            case LAST_VALUE -> WindowValueKernels.isStreamable(WindowValueKernels.LAST, shapeOf(spec));
            case NTH_VALUE -> WindowValueKernels.isStreamable(WindowValueKernels.NTH, shapeOf(spec));
            case CADENCE, LTTB, M4, MINMAX, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, NTILE, SDT, UNIFORM -> false;
        };
    }

    /**
     * The kernel of {@code call} in the window of {@code spec} over rows of {@code base}, which {@code schema}
     * describes. {@code isStreamed}: the window streams its rows. A constant argument the kernel takes, an offset, a row
     * or a count of buckets, is a constant the binder validated, which the kernel reads once.
     */
    static WindowKernel compile(FunctionExpression call, WindowSpec spec, OutputSchema schema, RecordMetadata base, boolean isStreamed,
                                ExecutionScope scope) throws SqlException {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        assert family != null : call.getSignature();
        final WindowFrame frame = WindowFrame.of(spec, base.getTimestampType());
        final int type = call.getDataType();
        final boolean isPartitioned = spec.getPartitionBy().size() > 0;
        return switch (family) {
            case AVG -> isDecimal(call)
                    ? WindowDecimalKernels.accumulate(call.getArgumentCount() > 1 ? WindowDecimalKernels.AVG_RESCALE : WindowDecimalKernels.AVG,
                    argumentType(call, 0), type, frame, call.argumentAt(0).getPosition())
                    : WindowFrameKernels.aggregate(WindowFrameKernels.AVG, ColumnType.DOUBLE, frame, isPartitioned);
            case CADENCE -> cadence(call, spec, schema, base, scope);
            case CORR -> WindowFrameKernels.aggregate(WindowFrameKernels.CORR, ColumnType.DOUBLE, frame, isPartitioned);
            case COUNT -> WindowFrameKernels.aggregate(WindowFrameKernels.COUNT, argumentType(call, 0), frame, isPartitioned);
            case COVAR_POP -> WindowFrameKernels.aggregate(WindowFrameKernels.COVAR_POP, ColumnType.DOUBLE, frame, isPartitioned);
            case COVAR_SAMP -> WindowFrameKernels.aggregate(WindowFrameKernels.COVAR_SAMP, ColumnType.DOUBLE, frame, isPartitioned);
            case CUME_DIST -> new WindowRankingKernels.CumeDist(frame.isOrdered);
            case DENSE_RANK -> new WindowRankingKernels.Rank(true, peerKeys(spec, schema, base, isStreamed));
            case EMA, VWEMA -> ema(call, family == WindowLowering.Family.VWEMA, schema, base, scope);
            case FIRST_VALUE -> WindowValueKernels.of(WindowValueKernels.FIRST, type, frame, 0, isPartitioned, spec.isCheckpointed());
            case KSUM -> WindowFrameKernels.aggregate(WindowFrameKernels.KSUM, ColumnType.DOUBLE, frame, isPartitioned);
            case LAG -> {
                final long distance = offset(call, schema, base, scope);
                yield isStreamed && !spec.isCheckpointed() && distance == 1 && !spec.isIgnoreNulls()
                        && call.getArgumentCount() < 3 && ColumnType.sizeOf(type) == Long.BYTES
                        ? new WindowOffsetKernels.PreviousLong(type)
                        : new WindowOffsetKernels.Lag(type, distance, spec.isIgnoreNulls());
            }
            case LAST_VALUE -> WindowValueKernels.of(WindowValueKernels.LAST, type, frame, 0, isPartitioned, spec.isCheckpointed());
            case LEAD -> new WindowOffsetKernels.Lead(type, offset(call, schema, base, scope), spec.isIgnoreNulls());
            case LTTB, M4, MINMAX -> bucketSelect(call, family, spec, schema, base, scope);
            case MAX -> WindowFrameKernels.extremum(true, type, frame);
            case MIN -> WindowFrameKernels.extremum(false, type, frame);
            case MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC -> new WindowSpecialKernels.MultiPercentile(family == WindowLowering.Family.MULTI_PERCENTILE_CONT,
                    percentiles(call, schema, base, scope), call.argumentAt(1).getPosition());
            case NTH_VALUE -> WindowValueKernels.of(WindowValueKernels.NTH, type, frame, constant(call, 1, schema, base, scope), isPartitioned, spec.isCheckpointed());
            case NTILE -> new WindowRankingKernels.Ntile(constant(call, 0, schema, base, scope));
            case PERCENTILE_CONT, PERCENTILE_DISC -> new WindowSpecialKernels.Percentile(family == WindowLowering.Family.PERCENTILE_CONT,
                    argumentType(call, 0), constantDouble(call, 1, schema, base, scope), call.argumentAt(1).getPosition(), frame.isEmpty());
            case PERCENT_RANK -> new WindowRankingKernels.PercentRank(frame.isOrdered);
            case RANK -> new WindowRankingKernels.Rank(false, peerKeys(spec, schema, base, isStreamed));
            case ROW_NUMBER -> new WindowRankingKernels.RowNumber();
            case SDT -> {
                checkAscendingOrder(call, spec);
                yield new WindowSubsampleKernels.Sdt(constantDouble(call, 2, schema, base, scope), spec.isIgnoreNulls());
            }
            case STDDEV_POP -> WindowFrameKernels.aggregate(WindowFrameKernels.STDDEV_POP, ColumnType.DOUBLE, frame, isPartitioned);
            case STDDEV_SAMP -> WindowFrameKernels.aggregate(WindowFrameKernels.STDDEV_SAMP, ColumnType.DOUBLE, frame, isPartitioned);
            case SUM -> isDecimal(call)
                    ? WindowDecimalKernels.accumulate(WindowDecimalKernels.SUM, argumentType(call, 0), type, frame, call.argumentAt(0).getPosition())
                    : WindowFrameKernels.aggregate(WindowFrameKernels.SUM, ColumnType.DOUBLE, frame, isPartitioned);
            case UNIFORM -> new WindowSubsampleKernels.Uniform(constantFunction(call, 0, schema, base, scope), call.argumentAt(0).getPosition(),
                    maxRows(spec, scope), call.getPosition());
            case VAR_POP -> WindowFrameKernels.aggregate(WindowFrameKernels.VAR_POP, ColumnType.DOUBLE, frame, isPartitioned);
            case VAR_SAMP -> WindowFrameKernels.aggregate(WindowFrameKernels.VAR_SAMP, ColumnType.DOUBLE, frame, isPartitioned);
        };
    }

    /**
     * The physical type of the values of argument {@code index} of {@code call} that its kernel reads, or
     * {@link ColumnType#UNDEFINED} when it reads none: the value families, the offset families, min() and max() read
     * their first argument in the type of their result; the frame aggregates read DOUBLE values, the covariances a
     * pair of them, sum() and avg() of a DECIMAL its values, and count() the values of the type it declares, of its
     * argument's own width for a DECIMAL; the keep flags of a series read its timestamps and its values, LONG ones for
     * integral values but for sdt(), which reads DOUBLE ones.
     */
    static int argumentType(FunctionExpression call, int index) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        assert family != null;
        return switch (family) {
            case FIRST_VALUE, LAG, LAST_VALUE, LEAD, MAX, MIN, NTH_VALUE -> index == 0 ? call.getDataType() : ColumnType.UNDEFINED;
            case AVG, SUM -> index > 0 ? ColumnType.UNDEFINED : isDecimal(call) ? call.argumentAt(0).getDataType() : ColumnType.DOUBLE;
            case EMA, KSUM, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP ->
                    index == 0 ? ColumnType.DOUBLE : ColumnType.UNDEFINED;
            case LTTB, M4, MINMAX, SDT -> switch (index) {
                // a timestamp of its own precision, or a value legacy's function reads as a TIMESTAMP
                case 0 -> ColumnType.isTimestamp(call.argumentAt(0).getDataType()) ? call.argumentAt(0).getDataType() : ColumnType.TIMESTAMP;
                case 1 -> family != WindowLowering.Family.SDT && isIntegral(call.argumentAt(1).getDataType()) ? ColumnType.LONG : ColumnType.DOUBLE;
                default -> ColumnType.UNDEFINED;
            };
            case CORR, COVAR_POP, COVAR_SAMP, VWEMA -> ColumnType.DOUBLE;
            case PERCENTILE_CONT, PERCENTILE_DISC -> index == 0 ? call.getOverload().getArgType(0) : ColumnType.UNDEFINED;
            case COUNT -> index > 0 || call.getArgumentCount() == 0 ? ColumnType.UNDEFINED
                    : call.getOverload().getArgType(0) == ColumnType.DECIMAL ? call.argumentAt(0).getDataType() : call.getOverload().getArgType(0);
            case CADENCE, CUME_DIST, DENSE_RANK, NTILE, PERCENT_RANK, RANK, ROW_NUMBER, UNIFORM -> ColumnType.UNDEFINED;
        };
    }

    /**
     * The argument of {@code call} whose values its kernel reads as its argument {@code index}, see
     * {@link #argumentType}: the volume of a volume-weighted average follows its kind and its parameter.
     */
    static int argumentPosition(FunctionExpression call, int index) {
        return index == 1 && call.getOverload().getWindowLowering() == WindowLowering.Family.VWEMA ? 3 : index;
    }

    /**
     * Whether {@code call} takes a default, the value of a row whose offset row does not exist.
     */
    static boolean hasDefault(FunctionExpression call) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        assert family != null;
        return switch (family) {
            case LAG, LEAD -> true;
            case AVG, CADENCE, CORR, COUNT, COVAR_POP, COVAR_SAMP, CUME_DIST, DENSE_RANK, EMA, FIRST_VALUE, KSUM, LAST_VALUE, LTTB, M4, MAX, MIN,
                 MINMAX, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, NTH_VALUE, NTILE, PERCENTILE_CONT, PERCENTILE_DISC, PERCENT_RANK, RANK, ROW_NUMBER,
                 SDT, STDDEV_POP, STDDEV_SAMP, SUM, UNIFORM, VAR_POP, VAR_SAMP, VWEMA -> false;
        };
    }

    /**
     * The input columns of the ORDER BY of {@code spec}.
     */
    static IntList orderColumns(WindowSpec spec, OutputSchema schema) {
        final IntList columns = new IntList(spec.getOrderByColumnIds().size());
        for (int i = 0, n = spec.getOrderByColumnIds().size(); i < n; i++) {
            final int index = schema.getColumnIndexById(spec.getOrderByColumnIds().getQuick(i));
            assert index >= 0;
            columns.add(index);
        }
        return columns;
    }

    /**
     * The offset of lag() or lead() {@code call}, 1 when the call names none.
     */
    static long offset(FunctionExpression call, OutputSchema schema, RecordMetadata base, ExecutionScope scope) throws SqlException {
        return call.getArgumentCount() > 1 ? constant(call, 1, schema, base, scope) : 1;
    }

    /**
     * The kernel of m4(), minmax() or lttb() {@code call} of {@code family}: its target, a constant or a bind
     * variable, its algorithm, lttb()'s with the gap that splits the series, in the timestamp argument's units, and the
     * lane of its values.
     */
    private static WindowKernel bucketSelect(FunctionExpression call, WindowLowering.Family family, WindowSpec spec, OutputSchema schema,
                                             RecordMetadata base, ExecutionScope scope) throws SqlException {
        checkAscendingOrder(call, spec);
        final SubsampleAlgorithm algorithm = switch (family) {
            case M4 -> M4Algorithm.INSTANCE;
            case MINMAX -> MinMaxAlgorithm.INSTANCE;
            default -> {
                long gap = 0;
                if (call.getArgumentCount() > 3) {
                    final Function interval = constantFunction(call, 3, schema, base, scope);
                    try {
                        gap = LttbFunctionFactory.parseGapThreshold(interval.getStrA(null), call.argumentAt(3).getPosition(),
                                ColumnType.getTimestampType(call.argumentAt(0).getDataType()));
                    } finally {
                        Misc.free(interval);
                    }
                }
                yield new LttbAlgorithm(gap);
            }
        };
        return new WindowSubsampleKernels.BucketSelect(call.getName(), algorithm, isIntegral(call.argumentAt(1).getDataType()),
                constantFunction(call, 2, schema, base, scope), call.argumentAt(2).getPosition(), maxRows(spec, scope), call.getPosition());
    }

    /**
     * The kernel of cadence() {@code call}: its stride and its seed, if it names one, constants or bind variables.
     */
    private static WindowKernel cadence(FunctionExpression call, WindowSpec spec, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final Function stride = constantFunction(call, 0, schema, base, scope);
        try {
            final boolean hasSeed = call.getArgumentCount() > 1;
            return new WindowSubsampleKernels.Cadence(stride, call.argumentAt(0).getPosition(), hasSeed ? constantFunction(call, 1, schema, base, scope) : null,
                    hasSeed ? call.argumentAt(1).getPosition() : 0, maxRows(spec, scope), call.getPosition());
        } catch (Throwable th) {
            Misc.free(stride);
            throw th;
        }
    }

    /**
     * Fails a call of a family that walks its points in time order over a window ordered descending, as legacy's
     * function fails as it compiles its order.
     */
    private static void checkAscendingOrder(FunctionExpression call, WindowSpec spec) throws SqlException {
        for (int i = 0, n = spec.getOrderByDirections().size(); i < n; i++) {
            if (spec.getOrderByDirections().getQuick(i) == SortDirection.DESCENDING) {
                throw SqlException.$(call.getPosition(), call.getName()).put("() requires ascending ORDER BY");
            }
        }
    }

    /**
     * The value of the constant argument {@code index} of {@code call}, read as a LONG, as legacy reads it.
     */
    private static long constant(FunctionExpression call, int index, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final Function constant = constantFunction(call, index, schema, base, scope);
        try {
            return constant.getLong(null);
        } finally {
            Misc.free(constant);
        }
    }

    /**
     * The value of the constant argument {@code index} of {@code call}, read as a DOUBLE, as legacy reads it.
     */
    private static double constantDouble(FunctionExpression call, int index, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final Function constant = constantFunction(call, index, schema, base, scope);
        try {
            return constant.getDouble(null);
        } finally {
            Misc.free(constant);
        }
    }

    private static Function constantFunction(FunctionExpression call, int index, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        return BatchExpression.recordFunction(call.argumentAt(index), schema, base, scope.getFunctionInstantiator(), scope.getExecutionContext(), null);
    }

    /**
     * The kernel of the moving average {@code call}, volume-weighted when {@code isVolumeWeighted}: its kind, a constant
     * that the binder validated, names a fixed alpha, a period that sets one, or the time unit of the constant over
     * which a decaying alpha decays, as legacy's factories read it.
     */
    private static WindowKernel ema(FunctionExpression call, boolean isVolumeWeighted, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final double parameter = constantDouble(call, 2, schema, base, scope);
        final Function kind = constantFunction(call, 1, schema, base, scope);
        try {
            final CharSequence name = kind.getStrA(null);
            assert name != null;
            if (SqlKeywords.isAlphaKeyword(name)) {
                return new WindowSpecialKernels.Ema(isVolumeWeighted, parameter, 0);
            }
            if (SqlKeywords.isPeriodKeyword(name)) {
                return new WindowSpecialKernels.Ema(isVolumeWeighted, 2.0 / (parameter + 1.0), 0);
            }
            final int position = call.argumentAt(1).getPosition();
            if (base.getTimestampIndex() < 0) {
                throw SqlException.$(position, "a moving average that decays over time requires a designated timestamp");
            }
            final TimestampDriver driver = ColumnType.getTimestampDriver(base.getTimestampType());
            return new WindowSpecialKernels.Ema(isVolumeWeighted, 0, isVolumeWeighted
                    ? VwemaDoubleWindowFunctionFactory.parseTimeUnit(name, parameter, position, driver)
                    : EmaDoubleWindowFunctionFactory.parseTimeUnit(name, parameter, position, driver));
        } finally {
            Misc.free(kind);
        }
    }

    /**
     * The percentiles of the constant list, argument 1 of {@code call}, which the binder validated as one-dimensional,
     * as legacy reads them; null for a NULL list.
     */
    private static @Nullable DoubleList percentiles(FunctionExpression call, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final Function constant = constantFunction(call, 1, schema, base, scope);
        try {
            final ArrayView list = constant.getArray(null);
            if (list.isNull()) {
                return null;
            }
            final DoubleList percentiles = new DoubleList(list.getDimLen(0));
            for (int i = 0, n = list.getDimLen(0); i < n; i++) {
                percentiles.add(list.getDouble(i * list.getStride(0)));
            }
            return percentiles;
        } finally {
            Misc.free(constant);
        }
    }

    /**
     * The frame of {@code spec} for its shape: its RANGE bounds in timestamp units, as they compare whatever the
     * precision of the designated timestamp they convert to, so that bounds of different time units compare as the
     * binder compared them.
     */
    private static WindowFrame shapeOf(WindowSpec spec) {
        return WindowFrame.of(spec, ColumnType.TIMESTAMP);
    }

    /**
     * Whether {@code call} is the overload of its family over a DECIMAL.
     */
    private static boolean isDecimal(FunctionExpression call) {
        return call.getOverload().getArgType(0) == ColumnType.DECIMAL;
    }

    private static boolean canStorePeerKeys(WindowSpec spec, OutputSchema input) {
        for (int i = 0, n = spec.getOrderByColumnIds().size(); i < n; i++) {
            final int column = input.getColumnIndexById(spec.getOrderByColumnIds().getQuick(i));
            final int type = input.getColumnType(column);
            if (!ColumnType.isFixedSize(type) && !(ColumnType.isSymbol(type) && input.isSymbolTableStatic(column))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the values of {@code type} are integral, which the algorithms of the keep flags compare as LONG values.
     */
    private static boolean isIntegral(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    /**
     * The rows a keep flag of the window of {@code spec} reads at most: the configured maximum for SUBSAMPLE's, none for a
     * direct call.
     */
    private static long maxRows(WindowSpec spec, ExecutionScope scope) {
        return spec.isSubsampleKeepFlag() ? scope.getExecutionContext().getCairoEngine().getConfiguration().getSubsampleMaxRows() : Long.MAX_VALUE;
    }

    /**
     * The keys whose peers rank() tells, null without ORDER BY: legacy's unpartitioned streamed rank() compares their
     * bytes, its other paths compile a comparator, see {@link WindowPeerKeys}.
     */
    private static @Nullable WindowPeerKeys peerKeys(WindowSpec spec, OutputSchema schema, RecordMetadata base, boolean isStreamed) {
        if (spec.getOrderByColumnIds().size() == 0) {
            return null;
        }
        return new WindowPeerKeys(orderColumns(spec, schema), base, isStreamed && spec.getPartitionBy().size() == 0);
    }
}
