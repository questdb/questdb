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


package io.questdb.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Builds the runtime bounds of interval extraction with a {@link FunctionInstantiator} and inverts monotonic
 * operands through the functions it builds.
 */
public final class InstantiatedIntervalBounds implements IntervalBoundSource {
    private static final int MAX_RETAINED_TRACKED = 64;
    private final FunctionInstantiator instantiator;
    private final ObjList<CursorExpression> sharedCursors = new ObjList<>();
    private final ObjList<ScalarTimestampBoundHolder> sharedHolders = new ObjList<>();
    private final ObjList<ScalarSubQueryTimestampFunction> sharedOwners = new ObjList<>();
    private final ObjList<ScalarTimestampBoundHolder> sharedPreviousHolders = new ObjList<>();
    private final ObjList<OutputSchema> sharedScopes = new ObjList<>();

    public InstantiatedIntervalBounds(FunctionInstantiator instantiator) {
        this.instantiator = instantiator;
    }

    @Override
    public void clearSharedBounds(int mark) {
        for (int i = sharedOwners.size() - 1; i >= mark; i--) {
            final ScalarSubQueryTimestampFunction owner = sharedOwners.getQuick(i);
            owner.setPublishHolder(null);
            instantiator.unshareScalarBound(
                    sharedCursors.getQuick(i),
                    sharedScopes.getQuick(i),
                    sharedHolders.getQuick(i),
                    sharedPreviousHolders.getQuick(i)
            );
        }
        truncateShared(mark);
    }

    @Override
    public int getSharedBoundMark() {
        return sharedOwners.size();
    }

    @Override
    public Function instantiate(BoundExpression expression, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        return instantiator.instantiate(expression, input, executionContext);
    }

    @Override
    public Function instantiateTimestampCursor(CursorExpression cursor, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        final Function function = instantiator.instantiateSubquery(cursor, input, executionContext);
        try {
            return ColumnType.isTimestamp(cursor.getDataType())
                    ? new ScalarSubQueryTimestampFunction(function, cursor.getPosition(), cursor.getDataType())
                    : new ScalarSubQueryTimestampFunction(function, cursor.getPosition());
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    @Override
    public int invertMonotonic(BoundExpression operand, Function head, Interval io) {
        int soundness = MonotonicTimestampFunction.EXACT;
        while (head instanceof MonotonicTimestampFunction function) {
            final int grade = function.invertTimestampInterval(io);
            if (grade == MonotonicTimestampFunction.NONE) {
                return grade;
            }
            soundness = Math.min(soundness, grade);
            if (io.getLo() > io.getHi()) {
                break;
            }
            head = function.getTimestampArg();
        }
        return soundness;
    }

    @Override
    public int monotonicColumnId(BoundExpression operand, Function head) {
        operand = LogicalPlans.skipIdentities(operand);
        while (head instanceof MonotonicTimestampFunction monotonic) {
            if (!(operand instanceof FunctionExpression call)) {
                return -1;
            }
            final int index = call.getTimestampArgumentIndex();
            if (index < 0) {
                return -1;
            }
            head = monotonic.getTimestampArg();
            operand = LogicalPlans.skipIdentities(call.argumentAt(index));
        }
        return head instanceof ColumnFunction && ColumnType.isTimestamp(head.getType()) && operand instanceof ColumnExpression column
                ? column.getColumnId() : -1;
    }

    @Override
    public Function newMonotonicInverter(Function head, Function lo, short loAdjustment, long loValue, Function hi, short hiAdjustment,
                                         long hiValue, boolean isBetween, boolean isNullBoundMatching, TimestampDriver timestampDriver) {
        return new TimestampMonotonicInverter(head, lo, loAdjustment, loValue, hi, hiAdjustment, hiValue, isBetween, isNullBoundMatching,
                timestampDriver);
    }

    @Override
    public Function parkDeclinedBound(BoundExpression bound, OutputSchema input, Function function) {
        if (bound instanceof CursorExpression cursor && function instanceof ScalarSubQueryTimestampFunction owner) {
            instantiator.parkSubquery(cursor, input, owner.releaseCursorFunction());
            owner.close();
            return null;
        }
        return function;
    }

    @Override
    public void publishScalarBound(BoundExpression bound, OutputSchema input, Function function) {
        if (bound instanceof CursorExpression cursor && function instanceof ScalarSubQueryTimestampFunction owner) {
            final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(owner.getType());
            owner.setPublishHolder(holder);
            final ScalarTimestampBoundHolder previous = instantiator.shareScalarBound(cursor, input, holder);
            sharedCursors.add(cursor);
            sharedScopes.add(input);
            sharedOwners.add(owner);
            sharedHolders.add(holder);
            sharedPreviousHolders.add(previous);
        }
    }

    @Override
    public void reconcileSharedBounds(int mark, boolean isLiveModel) {
        for (int i = sharedOwners.size() - 1; i >= mark; i--) {
            final ScalarSubQueryTimestampFunction owner = sharedOwners.getQuick(i);
            if (!isLiveModel || !owner.hasCursorFunction()) {
                owner.setPublishHolder(null);
                instantiator.unshareScalarBound(
                        sharedCursors.getQuick(i),
                        sharedScopes.getQuick(i),
                        sharedHolders.getQuick(i),
                        sharedPreviousHolders.getQuick(i)
                );
            }
        }
        truncateShared(mark);
    }

    @Override
    public void rollbackSharedBounds(int mark, boolean isParking) {
        for (int i = sharedOwners.size() - 1; i >= mark; i--) {
            final ScalarSubQueryTimestampFunction owner = sharedOwners.getQuick(i);
            final CursorExpression cursor = sharedCursors.getQuick(i);
            final OutputSchema scope = sharedScopes.getQuick(i);
            owner.setPublishHolder(null);
            instantiator.unshareScalarBound(
                    cursor,
                    scope,
                    sharedHolders.getQuick(i),
                    sharedPreviousHolders.getQuick(i)
            );
            if (isParking && owner.hasCursorFunction()) {
                final Function compiled = owner.releaseCursorFunction();
                if (compiled != null) {
                    instantiator.parkSubquery(cursor, scope, compiled);
                }
            }
        }
        truncateShared(mark);
    }

    private void truncateShared(int mark) {
        final int size = sharedOwners.size();
        if (mark < size) {
            sharedCursors.set(mark, size, null);
            sharedCursors.setPos(mark);
            sharedScopes.set(mark, size, null);
            sharedScopes.setPos(mark);
            sharedOwners.set(mark, size, null);
            sharedOwners.setPos(mark);
            sharedHolders.set(mark, size, null);
            sharedHolders.setPos(mark);
            sharedPreviousHolders.set(mark, size, null);
            sharedPreviousHolders.setPos(mark);
        }
        if (mark == 0 && sharedOwners.capacity() > MAX_RETAINED_TRACKED) {
            sharedCursors.restoreInitialCapacity();
            sharedScopes.restoreInitialCapacity();
            sharedOwners.restoreInitialCapacity();
            sharedHolders.restoreInitialCapacity();
            sharedPreviousHolders.restoreInitialCapacity();
        }
    }
}
