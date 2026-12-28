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
import io.questdb.griffin.batch.kernel.NativeSeries;
import io.questdb.griffin.engine.functions.table.ArithmeticSeries;
import org.jetbrains.annotations.Nullable;

/**
 * Writes ranges of the rows of a series into the batches of one reader.
 */
final class SeriesBatches {
    private final BatchView batch;
    private final ArithmeticSeries series;
    private final int type;
    private long hi;
    private long lo;

    /**
     * {@code type}: of the column of {@code batch}, or {@link ColumnType#UNDEFINED} for a batch without it.
     */
    SeriesBatches(ArithmeticSeries series, int type, BatchView batch) {
        assert batch.getColumnCount() == (type != ColumnType.UNDEFINED ? 1 : 0);
        this.series = series;
        this.type = type;
        this.batch = batch;
    }

    /**
     * The next rows of the range, or null at its end.
     */
    @Nullable BatchView next() {
        final int rowCount = (int) Math.min(hi - lo, BatchRuntime.BATCH_ROW_COUNT);
        if (rowCount == 0) {
            return null;
        }
        if (type != ColumnType.UNDEFINED) {
            final ColumnBuffer buffer = batch.getBuffer(0, type);
            buffer.clear();
            NativeSeries.fill(series.valueAt(lo), series.getStep(), rowCount, buffer.appendFixedRows(rowCount));
            buffer.publish(batch.getColumn(0), null);
        }
        batch.setRowCount(rowCount);
        lo += rowCount;
        return batch;
    }

    /**
     * The rows from {@code lo} below {@code hi}.
     */
    void of(long lo, long hi) {
        this.lo = lo;
        this.hi = hi;
    }
}
