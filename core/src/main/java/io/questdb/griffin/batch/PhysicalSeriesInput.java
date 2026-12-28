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

import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.std.Misc;

/**
 * The description of the rows of a {@link BatchSeriesProvider}, which the drivers of a segment write, see
 * {@link SeriesInput}. Each execution evaluates the arguments of a call of its own, see {@link PhysicalFunctionSource}.
 */
public final class PhysicalSeriesInput extends PhysicalSegmentInput {
    private final FunctionSourcePlan plan;
    // of the column, or UNDEFINED when the plan reads only the number of the rows
    private final int type;

    /**
     * The rows of {@code plan}, which {@code metadata} describes: the series, or no column.
     */
    public PhysicalSeriesInput(FunctionSourcePlan plan, RecordMetadata metadata) {
        assert metadata.getColumnCount() <= 1;
        this.plan = plan;
        this.type = metadata.getColumnCount() > 0 ? metadata.getColumnType(0) : ColumnType.UNDEFINED;
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final RecordCursorFactory factory = scope.getFunctionInstantiator().takeSourceFactory(plan, scope.getExecutionContext());
        try {
            return new SeriesInput((BatchSeriesProvider) factory, type);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
    }

    @Override
    public boolean countsRows() {
        return true;
    }

    @Override
    public ExplainNode explain() {
        return explainOver(null, null);
    }
}
