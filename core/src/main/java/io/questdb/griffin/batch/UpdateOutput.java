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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The output of an UPDATE: the values its assignments compute over each row of the pipeline, in the order of the SET,
 * which the table writer reads with the row ids of the rows. The symbol table of a SYMBOL value is its assignment's.
 */
public final class UpdateOutput extends ResultBatch.Output {
    private final ObjList<Function> assignments;
    // the assignments whose init() completed, so a resume after QueryPendingException restarts here
    private int readyAssignments;
    // the assignments whose init() started, each of which release() notifies with cursorClosed()
    private int startedAssignments;

    /**
     * Takes {@code assignments}, the functions of the values over the rows of {@code pipeline}.
     */
    public UpdateOutput(BatchPipeline pipeline, ObjList<Function> assignments) {
        super(pipeline, false, false);
        this.assignments = assignments;
    }

    @Override
    public void close() {
        super.close();
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, assignments));
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return (SymbolTable) assignments.getQuick(columnIndex);
    }

    @Override
    public Record newFacade(BatchRecord record) {
        final VirtualRecord values = new VirtualRecord(assignments);
        values.of(record);
        return values;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return ((SymbolFunction) assignments.getQuick(columnIndex)).newSymbolTable();
    }

    @Override
    public void open(SqlExecutionContext executionContext) throws SqlException {
        while (readyAssignments < assignments.size()) {
            final int index = readyAssignments;
            if (startedAssignments <= index) {
                startedAssignments = index + 1;
            }
            assignments.getQuick(index).init(pipeline, executionContext);
            readyAssignments = index + 1;
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = super.release(failure);
        if (startedAssignments > 0) {
            failure = Function.cursorClosed(failure, assignments, startedAssignments);
            startedAssignments = 0;
        }
        readyAssignments = 0;
        return failure;
    }
}
