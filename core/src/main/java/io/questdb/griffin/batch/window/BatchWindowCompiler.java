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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.griffin.batch.agg.AggregateCall;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.batch.plan.BatchOperatorLowering;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.functions.window.EmaDoubleWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.LttbFunctionFactory;
import io.questdb.griffin.engine.functions.window.VwemaDoubleWindowFunctionFactory;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.DoubleList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What the bound window calls of a plan are for the kernels that compute them: the values, the constants and the partition
 * keys each family reads, and the frames its rows stream through.
 */
public final class BatchWindowCompiler {
    // constant-result classification codes for zero-allocation planning checks
    private static final int CONST_DOUBLE_0 = 4;
    private static final int CONST_DOUBLE_1 = 5;
    private static final int CONST_LONG_0 = 2;
    private static final int CONST_LONG_1 = 3;
    private static final int CONST_NONE = 0;
    private static final int CONST_NULL = 1;
    private static final ExpressionVisitor HAS_CURSOR_EXPRESSION = expr -> expr instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    // the arguments a kernel reads of a row at most
    static final int ARGUMENTS = 2;
    private static final ObjList<BoundExpression> NO_PARTITION_KEYS = new ObjList<>(0);
    // what the percentiles of a call are, see percentile.rs
    private static final long NULL_PERCENTILE_LIST = 2;
    private static final long ONE_PERCENTILE = 0;
    private static final long PERCENTILE_LIST = 1;

    private BatchWindowCompiler() {
    }

    /**
     * The partition expressions this ordinary window's bound SQL function visits.
     */
    static ObjList<BoundExpression> partitionInputs(FunctionExpression call, WindowSpec spec) {
        final ObjList<BoundExpression> keys = spec.getPartitionBy();
        if (keys.size() == 0
                || spec.getExclusionKind() != WindowExpression.EXCLUDE_NO_OTHERS
                || spec.isPeerRange()
                || spec.getFramingMode() == WindowExpression.FRAMING_GROUPS
                || spec.getHiBoundKind() == WindowSpec.BOUND_FOLLOWING
                || spec.getHiBoundKind() == WindowSpec.BOUND_UNBOUNDED_FOLLOWING
                || spec.getRowsHi() != 0) {
            return keys;
        }
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        if (family == WindowLowering.Family.LAST_VALUE && !spec.isIgnoreNulls() && spec.getOrderByColumnIds().size() > 0
                && spec.getLoBoundKind() != WindowSpec.BOUND_FOLLOWING && spec.getRowsLo() <= 0) {
            // The inclusive LAST getter takes its value directly from the current record, including at legacy RANGE.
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
     * Returns the constant result of {@code call} when every row evaluates to the same value without reading any
     * argument or partition rows: empty frames without subqueries, {@code nth_value(x, n)} with constant {@code n}
     * exceeding a bounded ROWS frame's capacity, and unordered ranking functions without observed side effects or
     * subqueries; or {@code null} when a window kernel must execute.
     */
    public static @Nullable ConstantExpression constantResult(FunctionExpression call, WindowSpec spec, int timestampType) {
        final int kind = constantKind(call, spec, timestampType);
        final int position = call.getPosition();
        return switch (kind) {
            case CONST_NULL -> new ConstantExpression().ofNullOfType(call.getDataType(), position);
            case CONST_LONG_0 -> new ConstantExpression().ofLong(0L, position);
            case CONST_LONG_1 -> new ConstantExpression().ofLong(1L, position);
            case CONST_DOUBLE_0 -> new ConstantExpression().ofDouble(0.0, position);
            case CONST_DOUBLE_1 -> new ConstantExpression().ofDouble(1.0, position);
            default -> null;
        };
    }

    /**
     * Whether {@code call} evaluates to a constant in every row without invoking a window kernel.
     */
    public static boolean isConstantCall(FunctionExpression call, WindowSpec spec, int timestampType) {
        return constantKind(call, spec, timestampType) != CONST_NONE;
    }

    /**
     * Whether {@code call}'s frame is statically empty.
     */
    public static boolean isEmptyFrame(FunctionExpression call, WindowSpec spec, int timestampType) {
        return WindowFrame.of(call, spec, timestampType).isEmpty();
    }

    private static int constantKind(FunctionExpression call, WindowSpec spec, int timestampType) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        if (family == null || hasSubquery(call, spec)) {
            return CONST_NONE;
        }
        final WindowFrame frame = WindowFrame.of(call, spec, timestampType);
        if (frame.isEmpty()) {
            return family == WindowLowering.Family.COUNT ? CONST_LONG_0 : CONST_NULL;
        }
        if (isObserved(call, spec)) {
            return CONST_NONE;
        }
        return switch (family) {
            case NTH_VALUE -> {
                if (call.getArgumentCount() >= 2 && call.argumentAt(1) instanceof ConstantExpression number && !number.isNull()) {
                    final long rowNumber = number.getLong();
                    if (rowNumber > 0 && frame.maxRowCount() < rowNumber) {
                        yield CONST_NULL;
                    }
                }
                yield CONST_NONE;
            }
            case CUME_DIST -> spec.getOrderByColumnIds().size() == 0 ? CONST_DOUBLE_1 : CONST_NONE;
            case DENSE_RANK, RANK -> spec.getOrderByColumnIds().size() == 0 ? CONST_LONG_1 : CONST_NONE;
            case PERCENT_RANK -> spec.getOrderByColumnIds().size() == 0 ? CONST_DOUBLE_0 : CONST_NONE;
            default -> CONST_NONE;
        };
    }

    private static boolean hasSubquery(BoundExpression expr) {
        return !expr.walk(HAS_CURSOR_EXPRESSION);
    }

    private static boolean hasSubquery(FunctionExpression call, WindowSpec spec) {
        if (hasSubquery(call)) {
            return true;
        }
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            if (hasSubquery(partitionBy.getQuick(i))) {
                return true;
            }
        }
        return spec.getAnchor() != null && hasSubquery(spec.getAnchor());
    }

    private static boolean isObserved(FunctionExpression call, WindowSpec spec) {
        if (SqlExecutionRequirements.isObservedIncludingSubqueries(call)) {
            return true;
        }
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            if (SqlExecutionRequirements.isObservedIncludingSubqueries(partitionBy.getQuick(i))) {
                return true;
            }
        }
        return spec.getAnchor() != null && SqlExecutionRequirements.isObservedIncludingSubqueries(spec.getAnchor());
    }

    /**
     * Whether rows leave the frame of a call again, one of more than a row.
     */
    public static boolean hasSlidingFrame(WindowPlan plan) {
        for (int i = 0, n = plan.getSpecs().size(); i < n; i++) {
            final WindowFrame frame = shapeOf(plan.getFunctions().getQuick(i), plan.getSpecs().getQuick(i));
            if (frame.isGenericRange() || frame.isGroups() || frame.exclusion != NativeWindow.EXCLUSION_NO_OTHERS) {
                return true;
            }
            if (frame.loKind != NativeWindow.BOUND_UNBOUNDED_PRECEDING
                    && (frame.loKind != frame.hiKind || frame.lo < frame.hi)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the kernel of {@code call} in the window of {@code spec} streams rows: a window streams when its input
     * delivers the rows in the order of each of its windows and every call streams, by legacy's pass count and by this
     * table, see {@link BatchOperatorLowering#isStreamed}. A call without a kernel does not stream. A family streams unless it reads the whole partition, a
     * distribution of an order or ntile(), or rows after the current one, lead() at an offset, which legacy never
     * streams, and a value family's frame that ends after the current row. That includes the frames legacy streams with
     * wrong rows (design D4), whose PostgreSQL rows read the whole partition: a RANGE frame UNBOUNDED on both sides, and
     * one without ORDER BY that excludes the current row.
     */
    public static boolean isStreamable(FunctionExpression call, WindowSpec spec) {
        return switch (call.getOverload().getWindowLowering()) {
            case null -> false;
            case AVG, CORR, COUNT, COVAR_POP, COVAR_SAMP, KSUM, MAX, MIN, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP,
                 VAR_SAMP -> WindowFrameKernels.isStreamable(shapeOf(call, spec));
            case CUME_DIST, PERCENT_RANK -> spec.getOrderByColumnIds().size() == 0;
            case DENSE_RANK, EMA, LAG, LEAD, RANK, ROW_NUMBER, VWEMA -> true;
            case FIRST_VALUE -> WindowValueKernels.isStreamable(WindowValueKernels.FIRST, shapeOf(call, spec));
            case LAST_VALUE -> WindowValueKernels.isStreamable(WindowValueKernels.LAST, shapeOf(call, spec));
            case NTH_VALUE -> WindowValueKernels.isStreamable(WindowValueKernels.NTH, shapeOf(call, spec));
            case CADENCE, LTTB, M4, MINMAX, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, NTILE, PERCENTILE_CONT,
                 PERCENTILE_DISC, SDT, UNIFORM -> false;
        };
    }

    /**
     * The physical type of the values of argument {@code index} of {@code call} that its kernel reads, or
     * {@link ColumnType#UNDEFINED} when it reads none: the value families, the offset families, min() and max() read
     * their first argument in the type of their result; the frame aggregates read DOUBLE values, the covariances a
     * pair of them, sum() and avg() of a DECIMAL its values, and count() the values of the type it declares, of its
     * argument's own width for a DECIMAL; the keep flags of a series read its timestamps and its values, LONG ones for
     * integral values but for sdt(), which reads DOUBLE ones; an aggregate of a GROUP BY reads what that GROUP BY does.
     */
    public static int argumentType(FunctionExpression call, int index) {
        if (call.isAggregate()) {
            final IntList types = BatchAggregateCompiler.argumentTypes(call, null);
            return index < types.size() ? AggregateArguments.valueType(types.getQuick(index), call.argumentAt(index)) : ColumnType.UNDEFINED;
        }
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        assert family != null;
        return switch (family) {
            case FIRST_VALUE, LAG, LAST_VALUE, LEAD, MAX, MIN, NTH_VALUE ->
                    index == 0 ? call.getDataType() : ColumnType.UNDEFINED;
            case AVG, SUM ->
                    index > 0 ? ColumnType.UNDEFINED : isDecimal(call) ? call.argumentAt(0).getDataType() : ColumnType.DOUBLE;
            case EMA, KSUM, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP ->
                    index == 0 ? ColumnType.DOUBLE : ColumnType.UNDEFINED;
            case LTTB, M4, MINMAX, SDT -> switch (index) {
                case 0 -> {
                    // text as TIMESTAMP_NS and a DATE as TIMESTAMP, as legacy's functions read them, and so a number
                    final int type = ColumnType.getTimestampType(call.argumentAt(0).getDataType());
                    yield type == ColumnType.UNDEFINED ? ColumnType.TIMESTAMP : type;
                }
                case 1 ->
                        family != WindowLowering.Family.SDT && BatchRuntime.isIntegral(call.argumentAt(1).getDataType()) ? ColumnType.LONG : ColumnType.DOUBLE;
                default -> ColumnType.UNDEFINED;
            };
            case CORR, COVAR_POP, COVAR_SAMP, VWEMA -> ColumnType.DOUBLE;
            case PERCENTILE_CONT, PERCENTILE_DISC ->
                    index == 0 ? call.getOverload().getArgType(0) : ColumnType.UNDEFINED;
            case COUNT -> index > 0 || call.getArgumentCount() == 0 ? ColumnType.UNDEFINED
                    : call.getOverload().getArgType(0) == ColumnType.DECIMAL ? call.argumentAt(0).getDataType() : call.getOverload().getArgType(0);
            case CADENCE, CUME_DIST, DENSE_RANK, NTILE, PERCENT_RANK, RANK, ROW_NUMBER, UNIFORM -> ColumnType.UNDEFINED;
        };
    }

    /**
     * The argument of {@code call} whose values its kernel reads as its argument {@code index}, see
     * {@link #argumentType}: the volume of a volume-weighted average follows its kind and its parameter.
     */
    public static int argumentPosition(FunctionExpression call, int index) {
        return index == 1 && call.getOverload().getWindowLowering() == WindowLowering.Family.VWEMA ? 3 : index;
    }

    /**
     * Whether {@code call} takes a default, the value of a row whose offset row does not exist.
     */
    static boolean hasDefault(FunctionExpression call) {
        return switch (call.getOverload().getWindowLowering()) {
            case null -> false;
            case LAG, LEAD -> true;
            case AVG, CADENCE, CORR, COUNT, COVAR_POP, COVAR_SAMP, CUME_DIST, DENSE_RANK, EMA, FIRST_VALUE, KSUM,
                 LAST_VALUE, LTTB, M4, MAX, MIN,
                 MINMAX, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, NTH_VALUE, NTILE, PERCENTILE_CONT,
                 PERCENTILE_DISC, PERCENT_RANK, RANK, ROW_NUMBER,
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
     * Where an error of a result of {@code call} points at in the query.
     */
    static int errorPosition(FunctionExpression call) {
        return call.getArgumentCount() > 0 && isDecimal(call) ? call.argumentAt(0).getPosition() : call.getPosition();
    }

    /**
     * The constants of {@code call} as {@link NativeWindowSpec} takes them: the offset of lag() and lead(), 1 when the call
     * names none, the row of nth_value() and the buckets of ntile(); the bits of the fixed alpha of a moving average, or 0,
     * and the time constant of a decaying one, or 0; the percentiles: their position in the query, whether they are a
     * list, and the bits of each; the bits of the deviation of sdt(); and for the other calls of SUBSAMPLE the points to
     * keep or the stride, the most rows of a partition, and the gap of lttb() or the offset of cadence(), of which each
     * execution sets what {@link #subsampleParameters} reads. For an aggregate of a GROUP BY its function in the kernels
     * and the constants that shape it.
     */
    static LongList nativeParameters(FunctionExpression call, WindowSpec spec, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final LongList parameters = new LongList();
        if (call.isAggregate()) {
            try (AggregateCall aggregate = BatchAggregateCompiler.bind(call, null, schema, base, scope.getFunctionInstantiator(), scope.getExecutionContext())) {
                parameters.add(aggregate.getFunction());
                final LongList constants = aggregate.openParams(scope.getExecutionContext());
                if (constants != null) {
                    parameters.add(constants);
                }
            }
            return parameters;
        }
        switch (call.getOverload().getWindowLowering()) {
            case CADENCE -> {
                parameters.add(0);
                parameters.add(maxRows(spec, scope));
                parameters.add(0);
            }
            case EMA, VWEMA -> ema(call, schema, base, scope, parameters);
            case LAG, LEAD -> parameters.add(offset(call, schema, base, scope));
            case LTTB -> {
                checkAscendingOrder(call, spec);
                parameters.add(0);
                parameters.add(maxRows(spec, scope));
                parameters.add(gap(call, schema, base, scope));
            }
            case M4, MINMAX -> {
                checkAscendingOrder(call, spec);
                parameters.add(0);
                parameters.add(maxRows(spec, scope));
            }
            case MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC -> {
                final DoubleList percentiles = percentiles(call, schema, base, scope);
                parameters.add(call.argumentAt(1).getPosition());
                parameters.add(percentiles == null ? NULL_PERCENTILE_LIST : PERCENTILE_LIST);
                for (int i = 0, n = percentiles == null ? 0 : percentiles.size(); i < n; i++) {
                    parameters.add(Double.doubleToRawLongBits(percentiles.getQuick(i)));
                }
            }
            case NTH_VALUE -> parameters.add(constant(call, 1, schema, base, scope));
            case NTILE -> parameters.add(constant(call, 0, schema, base, scope));
            case PERCENTILE_CONT, PERCENTILE_DISC -> {
                parameters.add(call.argumentAt(1).getPosition());
                parameters.add(ONE_PERCENTILE);
                parameters.add(Double.doubleToRawLongBits(constantDouble(call, 1, schema, base, scope)));
            }
            case SDT -> {
                checkAscendingOrder(call, spec);
                parameters.add(Double.doubleToRawLongBits(constantDouble(call, 2, schema, base, scope)));
            }
            case UNIFORM -> {
                parameters.add(0);
                parameters.add(maxRows(spec, scope));
            }
            case null, default -> {
            }
        }
        return parameters;
    }

    /**
     * Whether {@code call} is a moving average whose alpha depends on the time between two rows, by its
     * {@link #nativeParameters}.
     */
    static boolean isDecaying(FunctionExpression call, LongList nativeParameters) {
        return switch (call.getOverload().getWindowLowering()) {
            case EMA, VWEMA -> nativeParameters.getQuick(1) != 0;
            case null, default -> false;
        };
    }

    /**
     * What {@code call} takes from constants or bind variables that each execution reads, or null for a call that takes
     * nothing so. The caller owns it.
     */
    static @Nullable SubsampleParameters subsampleParameters(FunctionExpression call, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        return switch (call.getOverload().getWindowLowering()) {
            case CADENCE -> {
                final Function stride = constantFunction(call, 0, schema, base, scope);
                try {
                    final boolean hasSeed = call.getArgumentCount() > 1;
                    yield SubsampleParameters.ofStride(stride, call.argumentAt(0).getPosition(),
                            hasSeed ? constantFunction(call, 1, schema, base, scope) : null, hasSeed ? call.argumentAt(1).getPosition() : 0);
                } catch (Throwable th) {
                    Misc.free(stride);
                    throw th;
                }
            }
            case LTTB, M4, MINMAX ->
                    SubsampleParameters.ofTarget(constantFunction(call, 2, schema, base, scope), call.argumentAt(2).getPosition());
            case UNIFORM ->
                    SubsampleParameters.ofTarget(constantFunction(call, 0, schema, base, scope), call.argumentAt(0).getPosition());
            case null, default -> null;
        };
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
        return scope.getFunctionInstantiator().instantiateBatchExpression(call.argumentAt(index), schema, base, scope.getExecutionContext(), null);
    }

    /**
     * Adds the bits of the fixed alpha of the moving average {@code call} and the time constant of its decaying one, the
     * other of which is 0: its kind, a constant that the binder validated, names a fixed alpha, a period that sets one, or
     * the time unit of the constant over which a decaying alpha decays, as legacy's factories read it.
     */
    private static void ema(FunctionExpression call, OutputSchema schema, RecordMetadata base, ExecutionScope scope, LongList parameters)
            throws SqlException {
        final double parameter = constantDouble(call, 2, schema, base, scope);
        final Function kind = constantFunction(call, 1, schema, base, scope);
        double alpha = 0;
        long tau = 0;
        try {
            final CharSequence name = kind.getStrA(null);
            assert name != null;
            if (SqlKeywords.isAlphaKeyword(name)) {
                alpha = parameter;
            } else if (SqlKeywords.isPeriodKeyword(name)) {
                alpha = 2.0 / (parameter + 1.0);
            } else {
                final int kindPosition = call.argumentAt(1).getPosition();
                if (base.getTimestampIndex() < 0) {
                    throw SqlException.$(kindPosition, "a moving average that decays over time requires a designated timestamp");
                }
                final TimestampDriver driver = ColumnType.getTimestampDriver(base.getTimestampType());
                tau = call.getOverload().getWindowLowering() == WindowLowering.Family.VWEMA
                        ? VwemaDoubleWindowFunctionFactory.parseTimeUnit(name, parameter, kindPosition, call.argumentAt(2).getPosition(), driver)
                        : EmaDoubleWindowFunctionFactory.parseTimeUnit(name, parameter, kindPosition, driver);
            }
        } finally {
            Misc.free(kind);
        }
        parameters.add(Double.doubleToRawLongBits(alpha));
        parameters.add(tau);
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
     * The time between two segments of lttb() {@code call}, in the units its kernel reads the timestamps in, or 0.
     */
    private static long gap(FunctionExpression call, OutputSchema schema, RecordMetadata base, ExecutionScope scope) throws SqlException {
        if (call.getArgumentCount() < 4) {
            return 0;
        }
        final Function interval = constantFunction(call, 3, schema, base, scope);
        try {
            return LttbFunctionFactory.parseGapThreshold(interval.getStrA(null), call.argumentAt(3).getPosition(),
                    argumentType(call, 0));
        } finally {
            Misc.free(interval);
        }
    }

    /**
     * Whether the result of {@code call} depends on the rows whose keys of the ORDER BY are equal.
     */
    public static boolean readsPeers(FunctionExpression call) {
        return switch (call.getOverload().getWindowLowering()) {
            case CUME_DIST, DENSE_RANK, PERCENT_RANK, RANK -> true;
            case null, default -> false;
        };
    }

    /**
     * Whether the result of {@code call} over {@code frame} depends on peer group boundaries of the ORDER BY keys.
     */
    static boolean readsPeers(FunctionExpression call, WindowFrame frame) {
        return readsPeers(call) || frame.readsPeers();
    }

    /**
     * The frame that {@code call} reads for its shape: its RANGE bounds in timestamp units, as they compare whatever the
     * precision of the designated timestamp they convert to, so that bounds of different time units compare as the
     * binder compared them.
     */
    private static WindowFrame shapeOf(FunctionExpression call, WindowSpec spec) {
        return WindowFrame.of(call, spec, ColumnType.TIMESTAMP);
    }

    /**
     * Whether {@code call} is the overload of its family over a DECIMAL.
     */
    public static boolean isDecimal(FunctionExpression call) {
        return call.getOverload().getArgType(0) == ColumnType.DECIMAL;
    }

    /**
     * Whether a stream can keep the keys of the ORDER BY of {@code spec} over rows of {@code input}, to tell whether the
     * next row is a peer.
     */
    public static boolean canStorePeerKeys(WindowSpec spec, OutputSchema input) {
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
     * The rows a keep flag of the window of {@code spec} reads at most: the configured maximum for SUBSAMPLE's, none for a
     * direct call.
     */
    private static long maxRows(WindowSpec spec, ExecutionScope scope) {
        return spec.isSubsampleKeepFlag() ? scope.getExecutionContext().getCairoEngine().getConfiguration().getSubsampleMaxRows() : Long.MAX_VALUE;
    }
}
