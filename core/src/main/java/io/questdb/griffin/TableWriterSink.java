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

package io.questdb.griffin;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;

import java.util.function.ToLongFunction;

public final class TableWriterSink {
    private TableWriterSink() {
    }

    public static long copyRange(
            SqlExecutionContext context,
            TableWriterAPI writer,
            RecordCursor cursor,
            RecordToRowCopier copier,
            int timestampIndex,
            long lo,
            long hi
    ) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(writer.getMetadata().getTimestampType());
        return copy(context, writer, cursor, copier, record -> {
            final long timestamp = record.getTimestamp(timestampIndex);
            if (timestamp < lo || timestamp >= hi) {
                throw CairoException.nonCritical()
                        .put("timestamp out of replace range [expected=").ts(driver, lo)
                        .put(", ").ts(driver, hi)
                        .put(", actual=").ts(driver, timestamp)
                        .put(']');
            }
            return timestamp;
        }, Long.MAX_VALUE, 0, CopyDataProgressReporter.NOOP, -1);
    }

    static long copy(
            SqlExecutionContext context,
            TableWriterAPI writer,
            RecordCursor cursor,
            RecordToRowCopier copier,
            @Nullable ToLongFunction<Record> timestamp,
            long commitInterval,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency
    ) {
        final ResultBatch batch = ResultBatch.of(cursor);
        final Record record = cursor.getRecord();
        final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
        long count = 0;
        long commitTarget = commitInterval;
        if (reporter != CopyDataProgressReporter.NOOP) {
            reporter.onProgress(CopyDataProgressReporter.Stage.Start, cursor.size());
        }
        while (batch == null ? cursor.hasNext() : batch.ensureRows()) {
            breaker.statefulThrowExceptionIfTrippedOrYield();
            final int rows = batch == null ? 1 : batch.remaining();
            for (int i = 0; i < rows; i++) {
                if (batch != null) {
                    batch.nextRow();
                }
                final TableWriter.Row row = timestamp == null ? writer.newRow() : writer.newRow(timestamp.applyAsLong(record));
                copier.copy(context, record, row);
                row.append();
                if (++count == commitTarget) {
                    writer.ic(o3MaxLag);
                    commitTarget += commitInterval;
                    if (batch != null) {
                        breaker.statefulThrowExceptionIfTrippedOrYield();
                    }
                }
                if (reportFrequency > 0 && count % reportFrequency == 0) {
                    reporter.onProgress(CopyDataProgressReporter.Stage.Inserting, count);
                }
            }
        }
        reporter.onProgress(CopyDataProgressReporter.Stage.Finish, count);
        return count;
    }

    static long copyOrdered(
            SqlExecutionContext context,
            TableWriterAPI writer,
            int timestampType,
            RecordCursor cursor,
            RecordToRowCopier copier,
            int timestampIndex,
            long commitInterval,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency
    ) {
        assert commitInterval > 0;
        final TimestampDriver driver = ColumnType.getTimestampDriver(writer.getMetadata().getTimestampType());
        final ToLongFunction<Record> timestamp;
        if (ColumnType.isSymbolOrString(timestampType)) {
            timestamp = record -> driver.implicitCast(record.getStrA(timestampIndex));
            reportFrequency = 50_000;
        } else if (ColumnType.isVarchar(timestampType)) {
            timestamp = record -> driver.implicitCastVarchar(record.getVarcharA(timestampIndex));
            reportFrequency = 50_000;
        } else if (ColumnType.isNull(timestampType)) {
            timestamp = record -> {
                throw CairoException.nonCritical().put("designated timestamp column cannot be NULL");
            };
        } else {
            final CommonUtils.TimestampUnitConverter converter = driver.getTimestampUnitConverter(timestampType);
            timestamp = converter == null ? record -> record.getTimestamp(timestampIndex)
                    : record -> converter.convert(record.getTimestamp(timestampIndex));
        }
        return copy(context, writer, cursor, copier, timestamp, commitInterval, o3MaxLag, reporter, reportFrequency);
    }
}
