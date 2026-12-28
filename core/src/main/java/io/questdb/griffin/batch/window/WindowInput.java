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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.ResultInput;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a window as the input of the segment above it, see {@link StoredWindow}: a morsel is a part of them, in the
 * order of the window's input, which the driver that claims it reads. The drivers of the segment that keeps the rows
 * compute the results before those of the segment above start, see {@link #prepare}. The input owns their segment.
 */
final class WindowInput extends ResultInput {
    private final WindowStep step;
    private final StoredWindow window;

    /**
     * Takes {@code segment}, whose drivers keep their rows in {@code window}, the window of {@code step}, and that.
     */
    WindowInput(DriverSegment segment, WindowStep step, StoredWindow window) {
        super(segment);
        this.step = step;
        this.window = window;
    }

    @Override
    public long calculateSize() {
        return segment.calculateSize();
    }

    @Override
    public void finishRead() {
        window.freeRows();
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Reader();
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return segment.preDynamicFilterReportedSize();
    }

    // the execution adds that of the segment, as of each one that opened
    @Override
    public void readEvidence(ExchangeEvidence sink) {
        window.readEvidence(sink);
    }

    @Override
    public long reportedSize() {
        return segment.reportedSize();
    }

    @Override
    public long rowBound() {
        return segment.rowBound();
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return NativeWindow.PART_ROW_COUNT;
    }

    @Override
    public @Nullable Throwable closeResult(@Nullable Throwable failure) {
        return Misc.freeBestEffort(failure, window);
    }

    @Override
    public int finishPrepare() {
        return Math.toIntExact(window.getPartCount());
    }

    @Override
    public void openResult(BatchOpen opened) throws SqlException {
        window.open(opened.getExecutionContext(), segment.rowBound());
    }

    @Override
    public @Nullable Throwable releaseResult(@Nullable Throwable failure) {
        return window.release(failure);
    }

    @Override
    public PipelineSink sink() {
        return window;
    }

    /**
     * The source of one driver, which hands on the rows of the part it claimed last.
     */
    private final class Reader extends ResultInput.Reader {
        private final WindowSymbols symbols = new WindowSymbols(step);
        private final StoredWindow.Reader rows = window.newReader(symbols);

        private Reader() {
            super(step.getMetadata().getColumnCount());
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return symbols.newSymbolTable(columnIndex);
        }

        @Override
        public void beginPart(int part) {
            rows.begin(part);
        }

        @Override
        public void openReader(BatchOpen open) {
            symbols.open(segment);
        }

        @Override
        public boolean readNext(BatchView output) {
            return rows.next(output);
        }

        @Override
        public @Nullable Throwable releaseReader(@Nullable Throwable failure) {
            rows.release();
            return symbols.release(failure);
        }
    }
}
