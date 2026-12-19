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

import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Long256Util;

/** The comparisons of two UUID, LONG128 or LONG256 operands. */
final class BatchWideComparison {
    private BatchWideComparison() {
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        final boolean negated = operands.isNegated();
        return switch (operation) {
            case EQ_LONG256, LT_LONG256 -> {
                final Long256Kernel left = owner.long256(operands.at(0), input);
                final Long256Kernel right = owner.long256(operands.at(1), input);
                if (operation == ScalarLowering.Operation.EQ_LONG256) {
                    yield row -> negated != left.long256(row, false).equals(right.long256(row, true)) ? 1 : 0;
                }
                yield row -> {
                    final Long256 a = left.long256(row, false);
                    final Long256 b = right.long256(row, true);
                    if (Long256Impl.isNull(a) || Long256Impl.isNull(b)) {
                        return 0;
                    }
                    return negated != (Long256Util.compare(a, b) < 0) ? 1 : 0;
                };
            }
            case EQ_UUID -> {
                final Value128Kernel left = owner.value128(operands.at(0), input);
                final Value128Kernel right = owner.value128(operands.at(1), input);
                yield row -> {
                    final long ahi = left.hi(row);
                    final long alo = left.lo(row);
                    final long bhi = right.hi(row);
                    final long blo = right.lo(row);
                    return negated != (ahi == bhi && alo == blo) ? 1 : 0;
                };
            }
            case EQ_LONG128 -> {
                final Value128Kernel left = owner.value128(operands.at(0), input);
                final Value128Kernel right = owner.value128(operands.at(1), input);
                yield row -> negated != (left.lo(row) == right.lo(row) && left.hi(row) == right.hi(row)) ? 1 : 0;
            }
            default -> throw new AssertionError(operation);
        };
    }
}
