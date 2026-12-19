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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;

/**
 * A LONG series whose ends are timestamps, converted to the type of the series.
 */
public class GenerateSeriesTimestampRecordCursorFactory extends GenerateSeriesLongRecordCursorFactory {
    private final TimestampDriver timestampDriver;

    public GenerateSeriesTimestampRecordCursorFactory(int timestampType, Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        super(GenerateSeriesTimestampStringRecordCursorFactory.getMetadata(timestampType), startFunc, endFunc, stepFunc, argPositions);
        this.timestampDriver = ColumnType.getTimestampDriver(timestampType);
    }

    @Override
    void openSeries(SqlExecutionContext executionContext, ArithmeticSeries series) throws SqlException {
        try (var ignored = arguments.open(executionContext)) {
            series.of(
                    timestampDriver.from(startFunc.getTimestamp(null), ColumnType.getTimestampType(startFunc.getType())),
                    timestampDriver.from(endFunc.getTimestamp(null), ColumnType.getTimestampType(endFunc.getType())),
                    stepFunc.getLong(null),
                    stepPosition
            );
        }
    }
}
