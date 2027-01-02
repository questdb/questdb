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

package io.questdb.griffin.batch.expr;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

/**
 * What the programs of the Rust expression engine share in one execution: the states that the drivers of a stage have of
 * one program share the dictionaries of its SYMBOL results and its slots, and the programs of all stages share the
 * {@link SlotValue values} of slots that are equal, as do the bounds of scans and of the grids of a SAMPLE BY, see
 * {@link #getTimestamp}, so that the execution reads a sub-query once, whatever the number of positions that read it. The
 * builds of the execution fill the maps, one after another.
 */
public final class ExpressionShares {
    private final ObjObjHashMap<NativeExpression, SharedDictionaries> dictionaries = new ObjObjHashMap<>();
    private final boolean hasSharedValues;
    private final AsyncQueryProgressState progress = new AsyncQueryProgressState();
    private final ObjObjHashMap<NativeBindings, NativeSlotValues> slots = new ObjObjHashMap<>();
    private final ObjObjHashMap<NativeSlot, SlotValue> valuesBySlot = new ObjObjHashMap<>();
    private final ObjList<SlotValue> values = new ObjList<>();

    /**
     * With {@code hasSharedValues}, whoever runs the execution calls {@link #release} at its end. The stages of a live
     * view have no common end, so that each of their programs has values of its own.
     */
    public ExpressionShares(boolean hasSharedValues) {
        this.hasSharedValues = hasSharedValues;
    }

    /**
     * The dictionaries of {@code expression}, those the build of an earlier driver took, or new ones.
     */
    SharedDictionaries getDictionaries(NativeExpression expression) {
        SharedDictionaries shared = dictionaries.get(expression);
        if (shared == null) {
            shared = new SharedDictionaries();
            dictionaries.put(expression, shared);
        }
        return shared;
    }

    /**
     * The slots of the program of {@code bindings}: those the build of an earlier driver created, or new ones, whose
     * functions {@code instantiator} builds.
     */
    NativeSlotValues getSlots(NativeBindings bindings, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        NativeSlotValues shared = slots.get(bindings);
        if (shared == null) {
            shared = new NativeSlotValues(bindings.getSlots(), this, instantiator, input, context);
            slots.put(bindings, shared);
        }
        return shared;
    }

    /**
     * The timestamp that {@code cursor}, a sub-query of one column, returns, as Java reads it, or null where the build
     * has no shared values or the sub-query returns no timestamp.
     */
    public @Nullable Function getTimestamp(CursorExpression cursor, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context)
            throws SqlException {
        if (!hasSharedValues) {
            return null;
        }
        final boolean isTimestamp = ColumnType.isTimestamp(cursor.getDataType());
        final int type = isTimestamp ? cursor.getDataType() : cursor.getPlan().getOutput().getColumnType(0);
        if (!ColumnType.isTimestamp(type)) {
            return null;
        }
        final NativeSlot slot = isTimestamp ? NativeSlot.value(cursor) : NativeSlot.scalar(cursor, type, NativeSlot.Rounding.NONE);
        return new SlotTimestampFunction(getValue(slot, instantiator, input, context), type);
    }

    /**
     * A use of the value of {@code slot}, see {@link SlotValue#retain}: of that of an equal slot of an earlier program, or
     * of a new one.
     */
    SlotValue getValue(NativeSlot slot, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        SlotValue value = valuesBySlot.get(slot);
        if (value == null || !value.isUsed()) {
            value = new SlotValue(slot, progress, instantiator, input, context);
            // a bound that the pruning of the scan below publishes is known only once that scan opens
            if (hasSharedValues && !instantiator.readsSharedBound(slot.getOperands(), input)) {
                valuesBySlot.put(slot, value);
                values.add(value);
            }
        }
        return value.retain();
    }

    /**
     * Ends the execution, once all its stages released what they use.
     */
    public @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0, n = values.size(); i < n; i++) {
            failure = values.getQuick(i).end(failure);
        }
        return failure;
    }
}
