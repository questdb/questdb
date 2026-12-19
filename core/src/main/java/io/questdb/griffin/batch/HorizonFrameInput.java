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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.codegen.JoinKeyLayout;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a table that one driver of a parallel horizon join matches to the horizons of its master rows, by a
 * {@link FrameLookup} in the table's frames, which the drivers share.
 */
final class HorizonFrameInput extends BatchHorizonJoin.Input {
    private final FrameLookup lookup;
    private BatchRecord master;

    /**
     * Takes {@code table}, also when it fails to build.
     */
    HorizonFrameInput(CairoConfiguration configuration, FrameTable table, int masterType, @Nullable JoinKeyLayout layout,
                      @Nullable RecordSink masterSink, @Nullable RecordSink slaveSink) {
        super(table.getMetadata().getColumnCount());
        lookup = new FrameLookup(configuration, table, masterType, null, null, layout, null, masterSink, slaveSink);
    }

    @Override
    public void close() {
        master = null;
        lookup.close();
    }

    @Override
    public SymbolTable getSymbolTable(int column) {
        return lookup.getSymbolTable(column);
    }

    @Override
    public SymbolTable newSymbolTable(int column) {
        return lookup.newSymbolTable(column);
    }

    @Override
    void beginOpen(SymbolTableSource master, BatchOpen open) throws SqlException {
        lookup.open(master, open.getExecutionContext());
    }

    @Override
    void enterStep() {
        lookup.enterStep();
    }

    @Override
    void exitStep() {
        lookup.exitStep();
    }

    @Override
    void drop(int rowCount, int horizonCount) {
        lookup.dropMatches(horizonCount);
    }

    @Override
    int match(long horizon, int row, int index, int budget) {
        if (!lookup.stepMatch(lookup.scaleMaster(horizon), Long.MIN_VALUE, budget, master)) {
            return -1;
        }
        lookup.setMatch(index, lookup.matchRowId());
        return lookup.remainingBudget();
    }

    @Override
    void prepare(long cut, long first, long last, BatchRecord master, int rowCount, int offsetCount) {
        this.master = master;
        lookup.beginRun(first, last);
        lookup.sizeMatches(rowCount * offsetCount);
    }

    @Override
    int publish(BatchView output, int column, int lo) {
        return lookup.publish(output, column, lo);
    }

    @Override
    void readEvidence(ExchangeEvidence sink) {
        lookup.readEvidence(sink);
    }

    @Override
    Throwable release(@Nullable Throwable failure) {
        master = null;
        return lookup.release(failure);
    }

    @Override
    void stop() {
    }
}
