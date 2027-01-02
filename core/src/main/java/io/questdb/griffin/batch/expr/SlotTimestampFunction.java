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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

/**
 * The timestamp that a sub-query returns, for what Java evaluates as an execution opens, such as a bound of the intervals
 * of a scan or of the grid of a SAMPLE BY. It is the {@link SlotValue} that the programs of the execution read, too, so
 * that all of them read the sub-query once.
 */
final class SlotTimestampFunction extends TimestampFunction implements ScalarTimestampBoundHolder.Owner {
    private final SharedWork.User user = new SharedWork.User();
    private final SlotValue value;
    private @Nullable ScalarTimestampBoundHolder holder;
    private long timestamp = Numbers.LONG_NULL;

    /**
     * Takes a use of {@code value}, which holds one timestamp of {@code type}, see {@link SlotValue#retain}.
     */
    SlotTimestampFunction(SlotValue value, int type) {
        super(type);
        this.value = value;
    }

    @Override
    public void close() {
        value.close();
    }

    @Override
    public void cursorClosed() {
        CairoException.rethrowCleanupFailure(value.release(user, Misc.freeBestEffort(null, user)));
    }

    @Override
    public long getTimestamp(Record rec) {
        return timestamp;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        if (holder != null) {
            holder.reset();
        }
        user.of(executionContext);
        value.open(user, symbolTableSource, executionContext);
        timestamp = value.getLong();
        if (holder != null) {
            holder.publish(timestamp);
        }
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public boolean isStableWithinExecution() {
        return true;
    }

    @Override
    public void setPublishHolder(ScalarTimestampBoundHolder holder) {
        this.holder = holder;
    }

    @Override
    public void toPlan(PlanSink sink) {
        value.toPlan(sink);
    }
}
