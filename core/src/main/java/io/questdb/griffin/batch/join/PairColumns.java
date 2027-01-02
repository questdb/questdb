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

import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The pairs of a master and a slave row for which a join evaluates its ON residual and calls: rows of the columns that these
 * read, those of the master first.
 */
public final class PairColumns {
    private final RecordMetadata master;
    private final IntList masterColumns = new IntList();
    // the number of the columns of the master, those that the pairs do not have included
    private final int masterWidth;
    private final GenericRecordMetadata metadata = new GenericRecordMetadata();
    private final @Nullable BoundExpression residual;
    private final OutputSchema schema = new OutputSchema();
    private final RecordMetadata slave;
    private final IntList slaveColumns = new IntList();

    /**
     * The pairs of rows of {@code master} and {@code slave}, whose columns {@code masterOutput} and {@code slaveOutput} name.
     */
    public PairColumns(BoundExpression residual, OutputSchema masterOutput, RecordMetadata master, OutputSchema slaveOutput, RecordMetadata slave)
            throws SqlException {
        this(residual, master, slave);
        NativeExpressionLowering.checkBatchRoutes(residual);
        final IntList ids = new IntList();
        addColumnIds(residual, ids);
        addColumns(ids, masterOutput, 0, masterOutput.getColumnCount(), master, null, masterColumns);
        addColumns(ids, slaveOutput, 0, slaveOutput.getColumnCount(), slave, null, slaveColumns);
        // the executions of the plan read the schema concurrently
        schema.freeze();
    }

    /**
     * The pairs of rows of {@code master}, whose columns are the first {@code masterColumnCount} of {@code scope}, and of
     * {@code slave}, whose columns are the others, at {@code places}, or in their order when that is null.
     */
    public PairColumns(@Nullable BoundExpression residual, ObjList<FunctionExpression> calls, OutputSchema scope, int masterColumnCount, RecordMetadata master,
                       RecordMetadata slave, @Nullable IntList places) throws SqlException {
        this(residual, master, slave);
        final IntList ids = new IntList();
        if (residual != null) {
            NativeExpressionLowering.checkBatchRoutes(residual);
            addColumnIds(residual, ids);
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            addColumnIds(calls.getQuick(i), ids);
        }
        addColumns(ids, scope, 0, masterColumnCount, master, null, masterColumns);
        addColumns(ids, scope, masterColumnCount, scope.getColumnCount(), slave, places, slaveColumns);
        schema.freeze();
    }

    private PairColumns(@Nullable BoundExpression residual, RecordMetadata master, RecordMetadata slave) {
        this.residual = residual;
        this.master = master;
        this.masterWidth = master.getColumnCount();
        this.slave = slave;
    }

    private static void addColumnIds(BoundExpression expression, IntList ids) {
        expression.walk(node -> {
            if (node instanceof ColumnExpression column && ids.indexOf(column.getColumnId(), 0, ids.size()) < 0) {
                ids.add(column.getColumnId());
            }
            return TreeWalk.CONTINUE;
        });
    }

    /**
     * Adds those of the columns {@code ids} to the pairs that {@code output} has from {@code lo} to {@code hi}, which are the
     * columns of {@code side} at {@code places}, or in their order when that is null.
     */
    private void addColumns(IntList ids, OutputSchema output, int lo, int hi, RecordMetadata side, @Nullable IntList places, IntList columns) {
        for (int i = 0, n = ids.size(); i < n; i++) {
            final int index = output.getColumnIndexById(ids.getQuick(i));
            if (index >= lo && index < hi) {
                final int column = places != null ? places.getQuick(index - lo) : index - lo;
                columns.add(column);
                schema.addColumnFrom(output, index);
                metadata.add(new TableColumnMetadata(PlanRules.uniqueName(metadata, side.getColumnName(column)), side.getColumnType(column),
                        IndexType.NONE, 0, side.isSymbolTableStatic(column), side.getMetadata(column)));
            }
        }
    }

    /**
     * The place of column {@code index} of a pair in the columns of the master followed by those of the slave.
     */
    int getColumn(int index) {
        final int masterCount = masterColumns.size();
        return index < masterCount ? masterColumns.getQuick(index) : masterWidth + slaveColumns.getQuick(index - masterCount);
    }

    int getColumnCount() {
        return metadata.getColumnCount();
    }

    RecordMetadata getMaster() {
        return master;
    }

    /**
     * The columns of the master that the pairs have.
     */
    IntList getMasterColumns() {
        return masterColumns;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    @Nullable BoundExpression getResidual() {
        return residual;
    }

    OutputSchema getSchema() {
        return schema;
    }

    RecordMetadata getSlave() {
        return slave;
    }

    /**
     * The columns of the slave that the pairs have, behind those of the master.
     */
    public IntList getSlaveColumns() {
        return slaveColumns;
    }
}
