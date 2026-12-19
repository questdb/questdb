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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.ColumnKernels;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * A generated kernel over its operands. It writes rows of its result {@code type} natively, and rows of another
 * type, which a widening cast or argument asks for, through their values.
 */
final class BatchArithmetic implements FixedWidthKernel {
    private final ColumnKernels op;
    private final int type;
    private BatchArithmetic batch;
    private FixedWidthKernel left;
    private FixedWidthKernel right;

    private BatchArithmetic(ColumnKernels op, int type, FixedWidthKernel left, @Nullable FixedWidthKernel right) {
        this.op = op;
        this.type = type;
        this.left = left;
        this.right = right;
    }

    /**
     * Binds the generated kernel of the operation over its operands in operation order; a negated overload selects
     * the complement of its operation.
     */
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        ColumnKernels kernel = ColumnKernels.of(call.getOverload().getScalarLowering(), operands.isNegated());
        assert kernel != null : call.getOverload().getScalarLowering();
        if (kernel.maxScaleExclusive() != 0 && operands.at(1) instanceof ConstantExpression scale) {
            kernel = rounding(kernel, scale);
            if (kernel == null) {
                return new BatchOperands.Constant(FixedBits.nullOf(ColumnType.DOUBLE));
            }
        }
        if (kernel.rightType == ColumnType.UNDEFINED) {
            final FixedWidthKernel left = owner.argument(operands.at(0), kernel.leftType, input);
            return of(kernel, call.getDataType(), left, null, owner);
        }
        final FixedWidthKernel left = owner.argument(operands.at(0), kernel.leftType, input);
        final FixedWidthKernel right = owner.argument(operands.at(1), kernel.rightType, input);
        return of(kernel, call.getDataType(), left, right, owner);
    }

    /**
     * The generated kernel {@code op} of result {@code type} over its operands, which it reads for all the rows of a
     * batch where the operation always reads them, see {@link BatchExpressionCompiler#bulkOperand}.
     */
    static BatchArithmetic of(ColumnKernels op, int type, FixedWidthKernel left, @Nullable FixedWidthKernel right, BatchExpressionCompiler owner) {
        // Comparing a column's remainder to a constant needs no intermediate vector. Keep the original
        // operands so the scalar path still evaluates the divisor first and honours its null/zero semantics.
        if (isRemainderComparison(op, left, right)) {
            return new BatchArithmetic(op, type, left, right);
        }
        return new BatchArithmetic(op, type, op.alwaysReadsLeft() ? owner.bulkOperand(left, op.leftType) : left,
                right != null && op.alwaysReadsRight() ? owner.bulkOperand(right, op.rightType) : right);
    }

    private static boolean isRemainderComparison(ColumnKernels op, FixedWidthKernel left, @Nullable FixedWidthKernel right) {
        return (op == ColumnKernels.EqLong || op == ColumnKernels.NeLong) && right != null && right.isConstant()
                && left instanceof BatchArithmetic rem && rem.op == ColumnKernels.RemLong
                && rem.left instanceof BatchOperands.Column && rem.right.isConstant();
    }

    /**
     * The kernel that rounds to a constant {@code scale}, as legacy's ROUND binds it: a NULL scale or one outside the
     * kernel's range rounds every value to NULL, which returns null; a zero scale rounds without scaling.
     */
    private static @Nullable ColumnKernels rounding(ColumnKernels kernel, ConstantExpression scale) {
        final long places = scale.getLongValue();
        if (scale.getDataType() == ColumnType.NULL || places <= -Numbers.pow10max || places >= kernel.maxScaleExclusive()) {
            return null;
        }
        return kernel == ColumnKernels.RoundDouble && places == 0 ? ColumnKernels.RoundDoubleZeroScale : kernel;
    }

    /**
     * For a non-negative prefix we can test four dividends against the divisor at once. Their bitwise OR
     * bounds each as an unsigned number. If it is below the divisor's magnitude, all four values are their
     * own remainders. On an inconclusive group, leave it and the rest of the column to the scalar loop.
     */
    private static int selectRemainderPrefix(long address, int count, long magnitude, long target, DirectIntList matches) {
        int row = 0;
        for (; row <= count - 4; row += 4) {
            final long p = address + ((long) row << 3);
            final long a = Unsafe.getLong(p);
            final long b = Unsafe.getLong(p + 8);
            final long c = Unsafe.getLong(p + 16);
            final long d = Unsafe.getLong(p + 24);
            if (Long.compareUnsigned(a | b | c | d, magnitude) >= 0) {
                break;
            }
            if (a == target) {
                matches.add(row);
            }
            if (b == target) {
                matches.add(row + 1);
            }
            if (c == target) {
                matches.add(row + 2);
            }
            if (d == target) {
                matches.add(row + 3);
            }
        }
        return row;
    }

    @Override
    public void filterSelected(DirectIntList rows, long from) {
        op.filter(left, right, rows, from);
    }

    @Override
    public FixedWidthKernel forBatch(int count) {
        final FixedWidthKernel a = op.alwaysReadsLeft() ? left.forBatch(count) : left;
        final FixedWidthKernel b = right != null && op.alwaysReadsRight() ? right.forBatch(count) : right;
        if (a == left && b == right) {
            return this;
        }
        if (batch == null) {
            batch = new BatchArithmetic(op, type, a, b);
        } else {
            batch.left = a;
            batch.right = b;
        }
        return batch;
    }

    @Override
    public long get(int row) {
        return op.get(left, right, row);
    }

    /** A generated operation reads nothing but its operands, so over constants it is a constant. */
    @Override
    public boolean isConstant() {
        return left.isConstant() && (right == null || right.isConstant());
    }

    @Override
    public void select(int count, DirectIntList matches) {
        if (isRemainderComparison(op, left, right)) {
            final BatchArithmetic rem = (BatchArithmetic) left;
            final long address = rem.left.flatAddress(ColumnType.LONG);
            if (address != 0) {
                final long divisor = rem.right.get(0);
                final long target = right.get(0);
                final boolean equal = op == ColumnKernels.EqLong;
                final long magnitude = Math.abs(divisor);
                int row = equal && magnitude > 0 ? selectRemainderPrefix(address, count, magnitude, target, matches) : 0;
                for (; row < count; row++) {
                    final long value = Unsafe.getLong(address + ((long) row << 3));
                    // A value strictly between -|d| and |d| is its own remainder. A zero or NULL divisor
                    // has no such interval, and a NULL value always goes through the scalar kernel.
                    final long remainder = value > -magnitude && value < magnitude ? value : ColumnKernels.RemLong.apply(value, divisor);
                    if ((remainder == target) == equal) {
                        matches.add(row);
                    }
                }
                return;
            }
        }
        op.select(left, right, count, matches);
    }

    @Override
    public void writeFixed(int type, int count, long output) {
        if (ColumnType.pow2SizeOf(type) == ColumnType.pow2SizeOf(this.type)) {
            op.run(left, right, count, output, null);
        } else {
            FixedWidthKernel.super.writeFixed(type, count, output);
        }
    }
}
