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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.agg.AggregateCall;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The specification of a WINDOW JOIN step for its kernels, see {@link NativeWindowJoins}: each execution makes it again, as
 * a constant of an aggregate, such as a percentile, may be a bind variable.
 */
final class WindowJoinSpec implements QuietCloseable {
    private final ObjList<AggregateCall> calls;
    // whether the specification stays from one execution to the next
    private final boolean isFixed;
    private final WindowJoinLayout layout;
    // by call, its constants in this execution, or null
    private final ObjList<LongList> params = new ObjList<>();
    private long spec;

    WindowJoinSpec(WindowJoinLayout layout, ExecutionScope scope) throws SqlException {
        this.layout = layout;
        this.calls = BatchAggregateCompiler.bind(layout.getCalls(), null, layout.getScope(), layout.getJoined(), scope);
        this.isFixed = GroupSpec.hasFixedParams(calls);
    }

    @Override
    public void close() {
        free();
        Misc.freeObjList(calls);
    }

    long get() {
        assert spec != 0;
        return spec;
    }

    /**
     * Whether all executions have the same specification.
     */
    boolean isFixed() {
        return isFixed;
    }

    /**
     * Makes the specification for the execution of {@code context}, over a slave of {@code rightSpec}, see
     * {@link NativeTimeJoins#createRightSpec}.
     */
    void open(long rightSpec, SqlExecutionContext context) throws SqlException {
        open(rightSpec, null, 0, context);
    }

    /**
     * Makes the specification for the execution of {@code context}, over {@code slices} of a table, see
     * {@link TimeRight#putSlices}.
     */
    void open(TimeRight slices, int frameTime, SqlExecutionContext context) throws SqlException {
        open(0, slices, frameTime, context);
    }

    void release() {
        if (!isFixed) {
            free();
        }
    }

    private void free() {
        if (spec != 0) {
            NativeWindowJoins.destroySpec(spec);
            spec = 0;
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            calls.getQuick(i).release();
        }
    }

    private void open(long rightSpec, @Nullable TimeRight slices, int frameTime, SqlExecutionContext context) throws SqlException {
        if (spec != 0) {
            return;
        }
        params.clear();
        for (int i = 0, n = calls.size(); i < n; i++) {
            params.add(calls.getQuick(i).openParams(context));
        }
        final long size = size() + (slices != null ? slices.slicesSize() : 0);
        final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            put(address, rightSpec, slices, frameTime);
            spec = NativeWindowJoins.createSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Writes the description of the step to {@code address}, over the slave of {@code rightSpec}, or over {@code slices}
     * unless null.
     */
    private void put(long address, long rightSpec, @Nullable TimeRight slices, int frameTime) {
        final int callCount = calls.size();
        final long callsAddress = address + NativeWindowJoins.WINDOW_SIZE;
        long next = callsAddress + (long) callCount * NativeWindowJoins.CALL_SIZE;
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_SLICES_OFFSET, slices != null ? next : 0);
        if (slices != null) {
            slices.putSlices(next, frameTime);
            next += slices.slicesSize();
        }
        for (int i = 0; i < callCount; i++) {
            final LongList values = params.getQuick(i);
            final int count = values != null ? values.size() : 0;
            final long call = callsAddress + (long) i * NativeWindowJoins.CALL_SIZE;
            Unsafe.putLong(call + NativeWindowJoins.CALL_PARAMS_OFFSET, next);
            Unsafe.putInt(call + NativeWindowJoins.CALL_PARAM_COUNT_OFFSET, count);
            for (int j = 0; j < count; j++, next += Long.BYTES) {
                Unsafe.putLong(next, values.getQuick(j));
            }
        }
        for (int i = 0; i < callCount; i++) {
            final AggregateCall bound = calls.getQuick(i);
            final IntList arguments = layout.getArguments(i);
            final long call = callsAddress + (long) i * NativeWindowJoins.CALL_SIZE;
            Unsafe.putInt(call + NativeWindowJoins.CALL_FUNCTION_OFFSET, bound.getFunction());
            Unsafe.putInt(call + NativeWindowJoins.CALL_RESULT_OFFSET, bound.getResultType());
            Unsafe.putLong(call + NativeWindowJoins.CALL_ARGS_OFFSET, next);
            Unsafe.putInt(call + NativeWindowJoins.CALL_ARG_COUNT_OFFSET, arguments.size());
            Unsafe.putInt(call + NativeWindowJoins.CALL_POSITION_OFFSET, bound.getPosition());
            Unsafe.putInt(call + NativeWindowJoins.CALL_CONDITION_OFFSET, layout.getCondition(i));
            next = BatchRuntime.putInts(next, arguments);
        }
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_RIGHT_OFFSET, rightSpec);
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_CALLS_OFFSET, callsAddress);
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_CALL_COUNT_OFFSET, callCount);
        final PairLayout pairs = layout.getPairs();
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_PAIR_LEFT_OFFSET, next);
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_PAIR_LEFT_COUNT_OFFSET, pairs != null ? pairs.getColumns().getMasterColumns().size() : 0);
        next = pairs != null ? BatchRuntime.putInts(next, pairs.getColumns().getMasterColumns()) : next;
        final int firstArgument = pairs != null ? pairs.getFirstArgument() : 0;
        final int argumentCount = pairs != null ? pairs.getValues().getColumnCount() - firstArgument : -1;
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_PAIR_ARGS_OFFSET, next);
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_PAIR_ARG_COUNT_OFFSET, argumentCount);
        for (int i = 0; i < argumentCount; i++, next += Integer.BYTES) {
            Unsafe.putInt(next, pairs.getValues().getColumnType(firstArgument + i));
        }
        final IntList prevailing = layout.getPrevailingColumns();
        Unsafe.putInt(address + NativeWindowJoins.WINDOW_PREVAILING_TIME_OFFSET, layout.getPrevailingTime());
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_PREVAILING_VALUES_OFFSET, next);
        Unsafe.putLong(address + NativeWindowJoins.WINDOW_PREVAILING_VALUE_COUNT_OFFSET, prevailing.size());
        BatchRuntime.putInts(next, prevailing);
        layout.getBefore().put(address + NativeWindowJoins.WINDOW_BEFORE_OFFSET);
        layout.getAfter().put(address + NativeWindowJoins.WINDOW_AFTER_OFFSET);
        NativeColumns.putValueColumn(address + NativeWindowJoins.WINDOW_TIME_OFFSET, layout.getMaster(), layout.getMaster().getTimestampIndex());
        Unsafe.putInt(address + NativeWindowJoins.WINDOW_HAS_PREVAILING_OFFSET, layout.isIncludePrevailing() ? 1 : 0);
        Unsafe.putInt(address + NativeWindowJoins.WINDOW_HAS_FILTER_OFFSET, firstArgument);
    }

    private long size() {
        long size = NativeWindowJoins.WINDOW_SIZE + (long) calls.size() * NativeWindowJoins.CALL_SIZE
                + (long) layout.getPrevailingColumns().size() * Integer.BYTES;
        for (int i = 0, n = calls.size(); i < n; i++) {
            final LongList values = params.getQuick(i);
            size += (values != null ? (long) values.size() * Long.BYTES : 0) + (long) layout.getArguments(i).size() * Integer.BYTES;
        }
        final PairLayout pairs = layout.getPairs();
        return pairs != null ? size + (long) (pairs.getColumns().getMasterColumns().size() + pairs.getValues().getColumnCount()) * Integer.BYTES : size;
    }
}
