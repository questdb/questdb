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
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.table.ArithmeticSeries;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

/**
 * A table function whose only column holds 64-bit integers at equal distances. Drivers write the rows of a long series in
 * parallel, each parts of it, see {@link SeriesInput}, and one thread writes a short one, see {@link SeriesSource}.
 */
public interface BatchSeriesProvider extends BatchSourceProvider {

    /**
     * Closes the arguments that {@link #openSeries} opened, and returns {@code failure} with the failure to close them
     * folded in.
     */
    @Nullable Throwable closeSeries(@Nullable Throwable failure);

    /**
     * The metadata of the factory of the function, which has one column.
     */
    RecordMetadata getMetadata();

    /**
     * Whether drivers write the rows: the distance is known to be constant, and the arguments that are constants do not
     * tell that a batch holds the series.
     */
    boolean isDivisible();

    @Override
    default BatchSource newBatchSource(IntList columnIndexes) {
        assert columnIndexes.size() == 0 || columnIndexes.size() == 1 && columnIndexes.getQuick(0) == 0;
        return new SeriesSource(this, columnIndexes.size() > 0 ? getMetadata().getColumnType(0) : ColumnType.UNDEFINED);
    }

    /**
     * Sets {@code series} to the rows of the call. A step of the open that can suspend at the waits of the arguments
     * calls it, and then again.
     */
    void openSeries(SqlExecutionContext executionContext, ArithmeticSeries series) throws SqlException;
}
