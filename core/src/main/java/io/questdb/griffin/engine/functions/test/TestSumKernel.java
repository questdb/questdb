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

package io.questdb.griffin.engine.functions.test;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.AggregateKernel;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.std.Unsafe;

/** The test sums add every DOUBLE, including NaN. The STRING overload reads the same values and returns NULL. */
enum TestSumKernel implements AggregateKernel {
    DOUBLE(ColumnType.DOUBLE),
    STRING(ColumnType.STRING);

    private final int resultType;

    TestSumKernel(int resultType) {
        this.resultType = resultType;
    }

    @Override
    public void addRows(long state, long rows) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int argumentType() {
        return ColumnType.DOUBLE;
    }

    @Override
    public void empty(long state) {
        AggregateKernels.SumDouble.empty(state);
    }

    @Override
    public void finish(long states, long offset, int count, long output) {
        assert this == DOUBLE;
        AggregateKernels.SumDouble.finish(states, offset, count, output);
    }

    @Override
    public void finish(long states, long offset, int count, ColumnBuffer output) {
        if (this == DOUBLE) {
            AggregateKernel.super.finish(states, offset, count, output);
        } else {
            for (int i = 0; i < count; i++) {
                output.append(StrConstant.NULL, null);
            }
        }
    }

    @Override
    public void first(long states, long offset, long values, long rows, int count) {
        AggregateKernels.SumDouble.first(states, offset, values, rows, count);
    }

    @Override
    public void merge(long destinations, long sources, long offset, int count) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void next(long states, long offset, long values, int count) {
        for (int row = 0; row < count; row++) {
            final long state = Unsafe.getLong(states + (long) row * Long.BYTES) + offset;
            Unsafe.putDouble(state, Unsafe.getDouble(state) + Unsafe.getDouble(values + (long) row * Double.BYTES));
        }
    }

    @Override
    public void reduce(long state, long values, int lo, int hi) {
        double sum = Unsafe.getDouble(state);
        for (int row = lo; row < hi; row++) {
            sum += Unsafe.getDouble(values + (long) row * Double.BYTES);
        }
        Unsafe.putDouble(state, sum);
    }

    @Override
    public int resultType() {
        return resultType;
    }

    @Override
    public int stateSize() {
        return Double.BYTES;
    }
}
