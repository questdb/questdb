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
import io.questdb.griffin.engine.functions.table.ArithmeticSeries;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a {@link BatchSeriesProvider} on one thread.
 */
final class SeriesSource implements BatchSource {
    private final BatchView batch;
    private final SeriesBatches batches;
    private final BatchSeriesProvider provider;
    private final ArithmeticSeries series = new ArithmeticSeries();
    private int scanDirection = RecordCursorFactory.SCAN_DIRECTION_OTHER;

    /**
     * {@code type}: of the column, or {@link ColumnType#UNDEFINED} for batches without it. Takes {@code provider}.
     */
    SeriesSource(BatchSeriesProvider provider, int type) {
        this.provider = provider;
        this.batch = new BatchView(type != ColumnType.UNDEFINED ? 1 : 0);
        this.batches = new SeriesBatches(series, type, batch);
    }

    /**
     * Evaluates the arguments in a step of the open that can suspend at their waits.
     */
    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        batch.open(open.getExecutionContext().getMemoryTracker());
        open.await(this::openSeries);
    }

    @Override
    public void close() {
        Misc.free(batch);
        Misc.freeIfCloseable(provider);
    }

    @Override
    public int getScanDirection() {
        return scanDirection;
    }

    @Override
    public boolean isInlineSource() {
        return true;
    }

    @Override
    public @Nullable BatchView next() {
        return batches.next();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        scanDirection = RecordCursorFactory.SCAN_DIRECTION_OTHER;
        return batch.release(provider.closeSeries(failure));
    }

    @Override
    public long reportedSize() {
        return series.getSize();
    }

    private void openSeries(BatchOpen open) throws SqlException {
        scanDirection = RecordCursorFactory.SCAN_DIRECTION_OTHER;
        provider.openSeries(open.getExecutionContext(), series);
        CairoException.rethrowCleanupFailure(provider.closeSeries(null));
        final long step = series.getStep();
        scanDirection = step > 0
                ? RecordCursorFactory.SCAN_DIRECTION_FORWARD
                : step < 0 ? RecordCursorFactory.SCAN_DIRECTION_BACKWARD : RecordCursorFactory.SCAN_DIRECTION_OTHER;
        batches.of(0, series.getSize());
    }
}
