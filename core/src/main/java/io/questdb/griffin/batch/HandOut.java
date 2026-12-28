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

import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import org.jetbrains.annotations.Nullable;

/**
 * The last stage of a driver whose rows several consumers read as they come, see {@link HandedOutRows}: it runs the stages
 * of each reader over each batch, down to the sink where the reader collects its rows, and puts none out itself. The
 * readers see the morsels of the driver as their own.
 */
final class HandOut implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.BLOCKING;
    private final int columnCount;
    private final int driver;
    private final HandedOutRows rows;
    private SymbolTableSource input;
    private int ordinal;
    // the reader that the stage goes on with
    private int reader;

    /**
     * The stage of driver {@code driver} over {@code rows} of {@code columnCount} columns.
     */
    HandOut(HandedOutRows rows, int driver, int columnCount) {
        this.rows = rows;
        this.driver = driver;
        this.columnCount = columnCount;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) {
        this.input = input;
        reader = 0;
    }

    @Override
    public boolean canEndInput() {
        return rows.canEndInput();
    }

    @Override
    public void close() {
    }

    @Override
    public Progress endMorsel(BatchView output) {
        output.setRowCount(0);
        for (int n = rows.getReaderCount(); reader < n; reader++) {
            if (!rows.getReader(reader).endMorsel(driver)) {
                return Progress.HAVE_MORE_OUTPUT;
            }
        }
        reader = 0;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        output.setRowCount(0);
        for (int n = rows.getReaderCount(); reader < n; reader++) {
            if (!rows.getReader(reader).take(driver, input)) {
                return Progress.HAVE_MORE_OUTPUT;
            }
        }
        reader = 0;
        rows.endUnread(ordinal);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    /**
     * The readers' builds open after the rows, so the stage takes each for a large one.
     */
    @Override
    public boolean hasCostlyRows() {
        return hasSecondInput();
    }

    @Override
    public boolean hasSecondInput() {
        return rows.hasSecondInputs();
    }

    @Override
    public boolean hasSmallSecondInput() {
        return !hasSecondInput();
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        for (int i = 0, n = rows.getReaderCount(); i < n; i++) {
            failure = rows.getReader(i).leaveMorsel(driver, failure);
        }
        return failure;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void openMorsel(int ordinal) {
        this.ordinal = ordinal;
        reader = 0;
        for (int i = 0, n = rows.getReaderCount(); i < n; i++) {
            rows.getReader(i).openMorsel(driver, ordinal);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        return failure;
    }

    @Override
    public long rowBound(long inputBound) {
        return inputBound;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }
}
