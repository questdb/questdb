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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.table.ArithmeticSeries;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a {@link BatchSeriesProvider} as the input of a segment: a morsel is a range of their numbers, whose values
 * the driver that claims it writes.
 */
final class SeriesInput implements SegmentInput {
    private final BatchOpen.Step openSeriesStep = this::openSeries;
    private final BatchSeriesProvider provider;
    private final ArithmeticSeries series = new ArithmeticSeries();
    private final int type;
    private long nextRow;
    private int scanDirection = RecordCursorFactory.SCAN_DIRECTION_OTHER;

    /**
     * {@code type}: of the column, or {@link ColumnType#UNDEFINED} for batches without it. Takes {@code provider}.
     */
    SeriesInput(BatchSeriesProvider provider, int type) {
        this.provider = provider;
        this.type = type;
    }

    /**
     * Evaluates the arguments in a step of the open that can suspend at their waits.
     */
    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        nextRow = 0;
        open.await(openSeriesStep);
    }

    @Override
    public long calculateSize() {
        return series.getSize();
    }

    @Override
    public void close() {
        Misc.freeIfCloseable(provider);
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return sizeMorsels(morselRows, driverCount, 1);
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount, int workFactor) {
        return SegmentInput.morselRows(series.getSize(), morselRows, driverCount, false, workFactor);
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Reader();
    }

    @Override
    public int getScanDirection() {
        return scanDirection;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        scanDirection = RecordCursorFactory.SCAN_DIRECTION_OTHER;
        return provider.closeSeries(failure);
    }

    @Override
    public long reportedSize() {
        return series.getSize();
    }

    @Override
    public void stop() {
    }

    private void openSeries(BatchOpen open) throws SqlException {
        scanDirection = RecordCursorFactory.SCAN_DIRECTION_OTHER;
        provider.openSeries(open.getExecutionContext(), series);
        CairoException.rethrowCleanupFailure(provider.closeSeries(null));
        final long step = series.getStep();
        scanDirection = step > 0
                ? RecordCursorFactory.SCAN_DIRECTION_FORWARD
                : step < 0 ? RecordCursorFactory.SCAN_DIRECTION_BACKWARD : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    /**
     * The source of one driver, which writes the rows of the morsel it claimed last.
     */
    private final class Reader implements DriverSource {
        // the buffers of the batches, which the batches the driver publishes hold
        private final BufferPool pool = new BufferPool();
        private final BatchView output = new BatchView(type != ColumnType.UNDEFINED ? 1 : 0, BatchRuntime.BATCH_ROW_COUNT, pool);
        private final SeriesBatches batches = new SeriesBatches(series, type, output);

        @Override
        public void beginOpen(BatchOpen open) {
            final SqlExecutionContext executionContext = open.getExecutionContext();
            pool.open(executionContext);
            output.open(executionContext.getMemoryTracker());
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            return true;
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            final long lo = nextRow;
            nextRow += Math.min(maxRows, series.getSize() - lo);
            batches.of(lo, nextRow);
            return lo < nextRow;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(null, output)));
        }

        @Override
        public @Nullable BatchView next() {
            return batches.next();
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return pool.release(output.release(failure));
        }
    }
}
