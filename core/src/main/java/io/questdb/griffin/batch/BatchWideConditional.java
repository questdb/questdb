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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.conditional.CaseCommon;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;
import org.jetbrains.annotations.Nullable;

/**
 * CASE, SWITCH, COALESCE and NULLIF of a GEOHASH, a DECIMAL of any width, a BINARY, a UUID or LONG128, a LONG256, an
 * INTERVAL, an array or NULL, see {@link ValueFamily}. The result is the kernel of the type's value protocol over a
 * reader of that protocol for each arm. An arm that is a constant reads its value cast to the result's type as the
 * compile completes, see {@link #prepare}, as legacy casts it.
 */
final class BatchWideConditional implements BatchKernel.Preparable {
    private final ObjList<Arm> arms = new ObjList<>();
    private final boolean isDecimal;
    private final boolean nullIf;
    private final int type;
    private @Nullable FixedWidthKernel choice;
    // NULLIF of decimals compares a NULL left argument with the right one only where legacy does
    private boolean compareNullLeft;

    private BatchWideConditional(int type, boolean nullIf) {
        this.type = type;
        this.nullIf = nullIf;
        this.isDecimal = ColumnType.isDecimal(type);
    }

    static BatchKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final int type = call.getDataType();
        final BatchWideConditional conditional = new BatchWideConditional(type, operation == ScalarLowering.Operation.NULLIF);
        if (operation == ScalarLowering.Operation.CASE || operation == ScalarLowering.Operation.SWITCH) {
            conditional.choice = BatchConditional.choose(call, input, owner, e -> {
                final int index = conditional.add(e, input, owner);
                return row -> index;
            }, -1);
        } else {
            // the conditional's operation is COALESCE or NULLIF, see BatchScalarCompiler#conditional
            for (int i = 0; i < call.getArgumentCount(); i++) {
                conditional.add(call.argumentAt(i), input, owner);
            }
        }
        owner.register(conditional);
        return switch (ColumnType.tagOf(type)) {
            // a NULL of no type, which no arm needs evaluating to write
            case ColumnType.NULL -> (BatchKernel) (row, output) -> {
            };
            case ColumnType.UUID, ColumnType.LONG128 -> conditional.new Choice128(
                    (call.getFunctionFlags() & (BoundExpression.RANDOM | BoundExpression.NON_DETERMINISTIC)) != 0);
            case ColumnType.LONG256 -> conditional.new Choice256();
            case ColumnType.INTERVAL -> conditional.new ChoiceInterval();
            case ColumnType.ARRAY -> conditional.new ChoiceArray();
            case ColumnType.BINARY -> conditional.new ChoiceBinary();
            case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> conditional.new ChoiceDecimal();
            // NULLIF compares the decimals of its arguments, of any width
            default -> conditional.nullIf ? conditional.new ChoiceDecimal() : conditional.new ChoiceFixed();
        };
    }

    @Override
    public void prepare(BatchExpressionCompiler compiler) throws SqlException {
        final SqlExecutionContext context = compiler.getExecutionContext();
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        for (int i = 0, n = arms.size(); i < n; i++) {
            final BatchOperands.FunctionInput constant = arms.getQuick(i).constant;
            if (constant == null) {
                continue;
            }
            final int position = arms.getQuick(i).position;
            Function value = constant.function;
            if (value.isConstant()) {
                if (!nullIf) {
                    value = CaseCommon.getCastFunction(value, position, type, configuration, context);
                } else if (isDecimal && !ColumnType.isDecimal(value.getType())) {
                    value = DecimalUtil.getImplicitCastFunction(value, position, DecimalUtil.getImplicitCastType(value.getType()), context);
                }
            }
            if (nullIf && isDecimal && i == 1) {
                value = DecimalUtil.maybeRescaleDecimalConstant(value, context.getDecimal256(), context.getDecimal128(),
                        ColumnType.getDecimalPrecision(type), ColumnType.getDecimalScale(type));
                compareNullLeft = hasScaleOfResult(value.getType());
            }
            constant.function = value;
        }
    }

    private int add(BoundExpression e, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int index = arms.size();
        final int from = e.getDataType();
        final int position = e.getPosition();
        // NULLIF compares decimals in the types of its arguments
        final int target = nullIf && isDecimal && from != ColumnType.NULL ? DecimalUtil.getImplicitCastType(from) : type;
        if (from == ColumnType.NULL) {
            // a NULL reads NULL of the result's type, without the arm's evaluation
            if (nullIf && isDecimal && index == 1) {
                compareNullLeft = true;
            }
            arms.add(new Arm(nullOf(), null, position));
            return index;
        }
        if ((e.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
            final BatchOperands.FunctionInput constant = owner.bindInput(e);
            arms.add(new Arm(call(constant), constant, position));
            return index;
        }
        if (from != target && (ColumnType.isDecimal(target) || CaseCommon.hasCastFactory(from, target))) {
            e = owner.cast(e, target);
        }
        if (nullIf && isDecimal && index == 1) {
            compareNullLeft = hasScaleOfResult(e.getDataType());
        }
        // an arm of a type the result's has no cast from reads its function by the result's type, as legacy does
        arms.add(new Arm(e.getDataType() == target ? read(e, input, owner) : call(owner.bindInput(e)), null, position));
        return index;
    }

    /** The reader of an arm that reads its function by the type of the result. */
    private BatchKernel call(BatchOperands.FunctionInput function) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.UUID, ColumnType.LONG128 -> new BatchWideInput.Call128(function);
            case ColumnType.LONG256 -> new BatchWideInput.Call256(function);
            case ColumnType.INTERVAL -> new BatchWideInput.CallInterval(function);
            case ColumnType.ARRAY -> new BatchArrayOperand.CallArray(function, type);
            case ColumnType.BINARY -> TextOperands.function(ColumnType.BINARY, function);
            case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> new BatchDecimalInput.CallDecimal(function);
            default -> nullIf ? new BatchDecimalInput.CallDecimal(function)
                    : (FixedWidthKernel) row -> FixedBits.read(function.function, function.record(row), type);
        };
    }

    private boolean hasScaleOfResult(int argumentType) {
        return ColumnType.tagOf(type) == ColumnType.tagOf(argumentType) && ColumnType.getDecimalScale(type) == ColumnType.getDecimalScale(argumentType);
    }

    private int index(int row) {
        return (int) choice.get(row);
    }

    /** The reader of NULL of the result's type. */
    private BatchKernel nullOf() {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.UUID, ColumnType.LONG128 -> new BatchWideInput.Value128();
            case ColumnType.LONG256 -> new BatchWideInput.Value256();
            case ColumnType.INTERVAL -> new BatchWideInput.ValueInterval();
            case ColumnType.ARRAY -> new BatchArrayOperand.NullArray(type);
            case ColumnType.BINARY -> TextOperands.NULL;
            case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> (DecimalKernel) (row, sink) -> sink.ofNull();
            default -> nullIf ? (DecimalKernel) (row, sink) -> sink.ofNull() : new BatchOperands.Constant(FixedBits.nullOf(type));
        };
    }

    /** The reader of an arm of the result's type, by the arm's source. */
    private BatchKernel read(BoundExpression e, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.UUID, ColumnType.LONG128 -> owner.value128(e, input);
            case ColumnType.LONG256 -> owner.long256(e, input);
            case ColumnType.INTERVAL -> owner.interval(e, input);
            case ColumnType.ARRAY -> owner.array(e, input);
            case ColumnType.BINARY -> owner.text(e, input);
            case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> owner.decimal(e, input);
            default -> nullIf ? owner.decimal(e, input) : owner.value(e, input);
        };
    }

    private BatchKernel reader(int index) {
        return arms.getQuick(index).reader;
    }

    private static final class Arm {
        // the function of a constant arm, which the compile casts as it completes
        private final @Nullable BatchOperands.FunctionInput constant;
        private final int position;
        private final BatchKernel reader;

        private Arm(BatchKernel reader, @Nullable BatchOperands.FunctionInput constant, int position) {
            this.reader = reader;
            this.constant = constant;
            this.position = position;
        }
    }

    /**
     * A UUID or LONG128. A random or non-deterministic one reads each half on its own, so that a random arm evaluates
     * once for each half, as legacy evaluates it (#8592).
     */
    private final class Choice128 implements Value128Kernel {
        private final boolean isSplit;

        private Choice128(boolean isSplit) {
            this.isSplit = isSplit;
        }

        @Override
        public void append(int row, ColumnBuffer output) {
            if (isSplit) {
                Value128Kernel.super.append(row, output);
                return;
            }
            if (choice != null) {
                final int index = index(row);
                if (index < 0) {
                    output.append128(Numbers.LONG_NULL, Numbers.LONG_NULL);
                } else {
                    final Value128Kernel arm = (Value128Kernel) reader(index);
                    output.append128(arm.lo(row), arm.hi(row));
                }
                return;
            }
            for (int i = 0, n = arms.size(); i < n; i++) {
                final Value128Kernel arm = (Value128Kernel) reader(i);
                final long lo = arm.lo(row);
                final long hi = arm.hi(row);
                if (!Uuid.isNull(lo, hi)) {
                    output.append128(lo, hi);
                    return;
                }
            }
            output.append128(Numbers.LONG_NULL, Numbers.LONG_NULL);
        }

        @Override
        public long hi(int row) {
            return half(row, true);
        }

        @Override
        public long lo(int row) {
            return half(row, false);
        }

        private long half(int row, boolean high) {
            if (choice != null) {
                final int index = index(row);
                if (index < 0) {
                    return Numbers.LONG_NULL;
                }
                final Value128Kernel arm = (Value128Kernel) reader(index);
                return high ? arm.hi(row) : arm.lo(row);
            }
            for (int i = 0, n = arms.size(); i < n; i++) {
                final Value128Kernel arm = (Value128Kernel) reader(i);
                final long value = high ? arm.hi(row) : arm.lo(row);
                if (value != Numbers.LONG_NULL || n == 2 && i == 1 || (high ? arm.lo(row) : arm.hi(row)) != Numbers.LONG_NULL) {
                    return value;
                }
            }
            return Numbers.LONG_NULL;
        }
    }

    private final class Choice256 implements Long256Kernel {
        @Override
        public Long256 long256(int row, boolean secondary) {
            if (choice != null) {
                final int index = index(row);
                return index < 0 ? Long256Impl.NULL_LONG256 : ((Long256Kernel) reader(index)).long256(row, secondary);
            }
            if (nullIf) {
                final Long256 value = ((Long256Kernel) reader(0)).long256(row, secondary);
                return value.equals(((Long256Kernel) reader(1)).long256(row, true)) ? Long256Impl.NULL_LONG256 : value;
            }
            for (int i = 0, n = arms.size(); i < n; i++) {
                final Long256 value = ((Long256Kernel) reader(i)).long256(row, secondary);
                if (!Long256Impl.isNull(value)) {
                    return value;
                }
            }
            return Long256Impl.NULL_LONG256;
        }
    }

    private final class ChoiceArray implements ArrayKernel {
        private final ArrayView nil = Constants.getNullConstant(type).getArray(null);

        @Override
        public ArrayView array(int row) {
            final int index = index(row);
            return index < 0 ? nil : ((ArrayKernel) reader(index)).array(row);
        }

        @Override
        public int type() {
            return type;
        }
    }

    private final class ChoiceBinary extends BinaryResult {
        @Override
        public @Nullable BinarySequence binary(int row) {
            final int index = index(row);
            return index < 0 ? null : ((TextKernel) reader(index)).binary(row);
        }
    }

    /** A DECIMAL128 or DECIMAL256, and NULLIF of decimals of any width. */
    private final class ChoiceDecimal implements DecimalKernel {
        private final Decimal256 right = new Decimal256();

        @Override
        public void load(int row, Decimal256 sink) {
            if (choice != null) {
                final int index = index(row);
                if (index < 0) {
                    sink.ofRawNull();
                } else {
                    ((DecimalKernel) reader(index)).load(row, sink);
                }
                return;
            }
            if (nullIf) {
                ((DecimalKernel) reader(0)).load(row, sink);
                if (!compareNullLeft && sink.isNull()) {
                    return;
                }
                ((DecimalKernel) reader(1)).load(row, right);
                if (sink.compareTo(right) == 0) {
                    sink.ofRawNull();
                }
                return;
            }
            for (int i = 0, n = arms.size(); i < n; i++) {
                ((DecimalKernel) reader(i)).load(row, sink);
                if (!sink.isNull()) {
                    return;
                }
            }
            sink.ofRawNull();
        }
    }

    /** A GEOHASH, or a DECIMAL of up to 64 bits. */
    private final class ChoiceFixed implements FixedWidthKernel {
        private final long nil = FixedBits.nullOf(type);

        @Override
        public long get(int row) {
            if (choice != null) {
                final int index = index(row);
                return index < 0 ? nil : ((FixedWidthKernel) reader(index)).get(row);
            }
            for (int i = 0, n = arms.size(); i < n; i++) {
                final long value = ((FixedWidthKernel) reader(i)).get(row);
                if (value != nil) {
                    return value;
                }
            }
            return nil;
        }
    }

    private final class ChoiceInterval implements IntervalKernel {
        @Override
        public Interval interval(int row) {
            if (choice != null) {
                final int index = index(row);
                return index < 0 ? Interval.NULL : ((IntervalKernel) reader(index)).interval(row);
            }
            for (int i = 0, n = arms.size(); i < n; i++) {
                final Interval value = ((IntervalKernel) reader(i)).interval(row);
                if (value.getLo() != Numbers.LONG_NULL) {
                    return value;
                }
            }
            return Interval.NULL;
        }
    }
}
