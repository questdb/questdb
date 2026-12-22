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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The rows an aggregate reads: the columns of its input, then its computed keys, which a projection ahead of the
 * aggregate computes for a batch at once, see {@link #addProjection}. The columns of the input keep their places and
 * symbol tables, so the arguments of the aggregate read the rows as they read the input. The partial states of the
 * drivers, the partitions of the groups and their merge all read the key the projection stored.
 * <p>
 * A key stays with the aggregate, which computes it as it reads a row, when the rows that read it or their order decide
 * its value: it draws random values, waits for WAL progress, or changes within the execution, see
 * {@link BatchAggregateCompiler#isComputedAhead} and {@link BoundExpression#isVolatile}. So does a SYMBOL key, which the
 * groups hold as its text.
 */
final class AggregateRows {
    /**
     * The rows the expressions of the aggregate read.
     */
    final RecordMetadata input;
    /**
     * The rows the aggregate reads.
     */
    final RecordMetadata metadata;
    // the column of the rows that holds each key the projection computes, -1 for another key
    private final IntList keyColumns;
    private final @Nullable ProjectPlan projection;

    private AggregateRows(RecordMetadata input, RecordMetadata metadata, IntList keyColumns, @Nullable ProjectPlan projection) {
        this.input = input;
        this.metadata = metadata;
        this.keyColumns = keyColumns;
        this.projection = projection;
    }

    /**
     * The rows of an aggregate of {@code plan} over rows of {@code input}.
     */
    static AggregateRows of(AggregatePlan plan, RecordMetadata input) {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final IntList keyColumns = new IntList(keys.size());
        ProjectPlan projection = null;
        int nextId = 0;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            if (!isProjected(key)) {
                keyColumns.add(-1);
                continue;
            }
            if (projection == null) {
                projection = new ProjectPlan().of(plan.getChild(), plan.getPosition());
                nextId = selectAll(plan.getChild().getOutput(), projection);
            }
            final OutputSchema output = projection.getOutput();
            keyColumns.add(output.getColumnCount());
            output.add(nextId++, BatchAggregatePlanner.hiddenName(output, "$key"), key.getDataType(), false);
            projection.getExpressions().add(key);
        }
        return new AggregateRows(input, projection == null ? input
                : BatchOperatorLowering.projectionLayout(projection, input, new IntList(projection.getExpressions().size())), keyColumns, projection);
    }

    /**
     * The rows of an aggregate of {@code plan} that computes its keys, if any, as it reads the rows of {@code input}.
     */
    static AggregateRows ofInput(GroupingPlan plan, RecordMetadata input) {
        final IntList keyColumns = new IntList(plan.getGroupingExpressions().size());
        keyColumns.setAll(plan.getGroupingExpressions().size(), -1);
        return new AggregateRows(input, input, keyColumns, null);
    }

    /**
     * Whether a batch computes {@code key} at once, ahead of the operator that groups or partitions its rows by it.
     */
    static boolean isProjected(BoundExpression key) {
        return !(key instanceof ColumnExpression) && !ColumnType.isSymbol(key.getDataType()) && !ColumnType.isNull(key.getDataType())
                && BatchAggregateCompiler.isComputedAhead(key) && !key.isVolatile();
    }

    /**
     * Makes {@code projection} pass on the columns of {@code input}, and returns an id past those of the columns.
     */
    private static int selectAll(OutputSchema input, ProjectPlan projection) {
        int nextId = 0;
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            final int id = input.getColumnId(i);
            projection.getExpressions().add(new ColumnExpression().of(id, input.getColumnType(i), projection.getPosition()));
            nextId = Math.max(nextId, id + 1);
        }
        projection.getOutput().copyFrom(input);
        return nextId;
    }

    /**
     * Adds the projection that computes the keys, when there are any, over the rows of the input to {@code operators}.
     */
    void addProjection(ObjList<OperatorDescriptor<?>> operators, ExecutionScope scope) throws SqlException {
        if (projection != null) {
            final ProjectionDescriptor descriptor = ProjectionDescriptor.of(projection, input, false, scope);
            try {
                operators.add(descriptor);
            } catch (Throwable th) {
                Misc.free(descriptor, th);
                throw th;
            }
        }
    }

    /**
     * The column that holds key {@code key} of the aggregate, or -1 for a key no projection computes.
     */
    int getKeyColumn(int key) {
        return keyColumns.getQuick(key);
    }
}
