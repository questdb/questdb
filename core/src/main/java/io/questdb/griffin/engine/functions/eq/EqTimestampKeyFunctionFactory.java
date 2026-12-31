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

package io.questdb.griffin.engine.functions.eq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * Compares two timestamps the way a join key compares them. The planner compares a TIMESTAMP and a
 * TIMESTAMP_NS column with it when join keys imply that the two columns are equal. Mixed-unit
 * comparisons compare exact instants without wrapping or failing on a TIMESTAMP outside the
 * TIMESTAMP_NS range (which {@code =} fails on), and NULL equals NULL.
 */
public class EqTimestampKeyFunctionFactory implements FunctionFactory {
    public static final String NAME = "__timestamp_key_eq";

    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.equality(args, argValues, ColumnType.UNDEFINED);
    }

    @Override
    public String getSignature() {
        return NAME + "(NN)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function left = args.getQuick(0);
        final Function right = args.getQuick(1);
        final int leftType = ColumnType.getTimestampType(left.getType());
        final int rightType = ColumnType.getTimestampType(right.getType());
        final boolean isLeftMicro = ColumnType.isTimestampMicro(leftType) && ColumnType.isTimestampNano(rightType);
        final boolean isRightMicro = ColumnType.isTimestampNano(leftType) && ColumnType.isTimestampMicro(rightType);
        return new Func(left, right, isLeftMicro, isRightMicro);
    }

    private static class Func extends BooleanFunction implements BinaryFunction {
        private final boolean isLeftMicro;
        private final boolean isRightMicro;
        private final Function left;
        private final Function right;

        public Func(Function left, Function right, boolean isLeftMicro, boolean isRightMicro) {
            this.left = left;
            this.right = right;
            this.isLeftMicro = isLeftMicro;
            this.isRightMicro = isRightMicro;
        }

        @Override
        public boolean getBool(Record rec) {
            final long l = left.getTimestamp(rec);
            final long r = right.getTimestamp(rec);
            if (isLeftMicro) {
                return RecordSinkFactory.microsEqualsNanos(l, r);
            }
            if (isRightMicro) {
                return RecordSinkFactory.microsEqualsNanos(r, l);
            }
            return l == r;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Function getRight() {
            return right;
        }
    }
}
