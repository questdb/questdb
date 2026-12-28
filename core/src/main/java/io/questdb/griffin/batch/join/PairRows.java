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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import org.jetbrains.annotations.Nullable;

/**
 * The pairs of a master row and a slave row that a join kernel has one driver evaluate, with symbol tables of its own.
 */
final class PairRows implements SymbolTableSource {
    private final JoinedColumns master;
    private final BatchView rows;
    private final JoinedColumns slave;

    PairRows(PairColumns columns) {
        this.master = new JoinedColumns(columns.getMaster(), columns.getMasterColumns());
        this.slave = new JoinedColumns(columns.getSlave(), columns.getSlaveColumns());
        this.rows = new BatchView(columns.getColumnCount());
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final int masterCount = master.getColumnCount();
        return columnIndex < masterCount ? master.getSymbolTable(columnIndex) : slave.getSymbolTable(columnIndex - masterCount);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int masterCount = master.getColumnCount();
        return columnIndex < masterCount ? master.newSymbolTable(columnIndex) : slave.newSymbolTable(columnIndex - masterCount);
    }

    /**
     * The pairs with rows of {@code input} that a kernel wrote to {@code batch}, see {@link JoinedColumns#publish}.
     */
    BatchView of(long batch, @Nullable BufferOwner owner, BatchView input) {
        final int masterCount = master.getColumnCount();
        master.publish(batch, owner, 0, input, rows, 0);
        slave.publish(batch, owner, masterCount, input, rows, masterCount);
        rows.setRowCount(NativeRowBatch.rowCount(batch));
        return rows;
    }

    /**
     * Takes the symbol tables of the two sides, which are open, and the values of their RECORD columns, null for a side that
     * has none or whose rows are the input of the driver.
     */
    void open(SymbolTableSource master, @Nullable KeptRecords masterRecords, SymbolTableSource slave, @Nullable KeptRecords slaveRecords) {
        this.master.open(master, masterRecords);
        this.slave.open(slave, slaveRecords);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        return slave.release(master.release(failure));
    }
}
