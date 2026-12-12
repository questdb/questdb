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

package io.questdb.griffin.engine.functions.math;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;

public class AddLong256FunctionFactory implements FunctionFactory {
    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.LONG256;
    }

    @Override
    public String getSignature() {
        return "+(HH)";
    }

    @Override
    public boolean isNullPropagating() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        return new AddLong256Func(args.getQuick(0), args.getQuick(1));
    }

    private static class AddLong256Func extends Long256Function implements ArithmeticBinaryFunction {
        final Function left;
        final Long256Impl long256A = new Long256Impl();
        final Long256Impl long256B = new Long256Impl();
        final Function right;

        public AddLong256Func(Function left, Function right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public void getLong256(Record rec, CharSink<?> sink) {
            Long256Impl v = (Long256Impl) getLong256A(rec);
            v.toSink(sink);
        }

        @Override
        public Long256 getLong256A(Record rec) {
            return Long256Impl.add(long256A, left.getLong256A(rec), right.getLong256A(rec));
        }

        @Override
        public Long256 getLong256B(Record rec) {
            return Long256Impl.add(long256B, left.getLong256B(rec), right.getLong256B(rec));
        }

        @Override
        public String getName() {
            return "+";
        }

        @Override
        public Function getRight() {
            return right;
        }

        @Override
        public boolean isOperator() {
            return true;
        }
    }
}
