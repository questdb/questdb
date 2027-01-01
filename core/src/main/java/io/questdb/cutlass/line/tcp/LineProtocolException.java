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

package io.questdb.cutlass.line.tcp;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.std.Decimal256;
import io.questdb.std.FiberLocal;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

public class LineProtocolException extends CairoException {
    private static final FiberLocal<LineProtocolException> tlException = new FiberLocal<>(LineProtocolException::new);

    public static LineProtocolException boundsError(long entityValue, int colType, CharSequence tableNameUtf16, CharSequence columnName) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put("; line protocol value: ").put(entityValue)
                .put(" is out bounds of column type: ").put(ColumnType.nameOf(colType));
    }

    public static LineProtocolException boundsError(Decimal256 entityValue, int colType, CharSequence tableNameUtf16, CharSequence columnName) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put("; line protocol value: ").put(entityValue)
                .put(" is out bounds of column type: ").put(ColumnType.nameOf(colType));
    }

    public static LineProtocolException boundsError(Decimal256 entityValue, int colType, CharSequence tableNameUtf16, int columnIndex) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnIndex)
                .put("; line protocol value: ").put(entityValue)
                .put(" is out bounds of column type: ").put(ColumnType.nameOf(colType));
    }

    public static LineProtocolException boundsError(long entityValue, int colType, CharSequence tableNameUtf16, int columnIndex) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnIndex)
                .put("; line protocol value: ").put(entityValue)
                .put(" is out bounds of column type: ").put(ColumnType.nameOf(colType));
    }

    public static LineProtocolException castError(String tableNameUtf16, String ilpType, int colType, DirectUtf8Sequence columnName) {
        LineProtocolException instance = instance();
        instance
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put("; cast error from protocol type: ").put(ilpType)
                .put(" to column type: ").put(ColumnType.nameOf(colType));
        if (colType <= 0) {
            instance.put('(').put(colType).put(')');
        }
        return instance;
    }

    public static LineProtocolException designatedTimestampMustBePositive(String tableNameUtf16, long timestamp) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", timestamp: ").put(timestamp)
                .put("; designated timestamp before 1970-01-01 is not allowed");
    }

    public static LineProtocolException designatedTimestampOutOfBounds(String tableNameUtf16, long timestamp, CharSequence reason) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", timestamp: ").put(timestamp)
                .put("; ").put(reason);
    }

    public static LineProtocolException invalidColNameError(CharSequence columnName, String tableNameUtf16) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put("; invalid column name: ").put(columnName);
    }

    public static LineProtocolException malformedUtf8(String tableNameUtf16, CharSequence cause) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put("; ").put(cause);
    }

    public static LineProtocolException matViewColumnNotFound(String columnName, String tableNameUtf16) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put(" does not exist; add columns to a materialized view with ALTER MATERIALIZED VIEW ... ADD COLUMN");
    }

    public static LineProtocolException matViewRowWithoutTimestamp(String tableNameUtf16) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put("; backfill row without a designated timestamp takes the server's time, which falls in or past")
                .put(" the managed zone of the materialized view");
    }

    public static LineProtocolException newColumnsNotAllowed(String columnName, String tableNameUtf16) {
        return instance()
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put(" does not exist, creating new columns is disabled");
    }

    public static LineProtocolException precisionLossError(String tableNameUtf16, DirectUtf8Sequence columnName, Utf8Sequence ilpValue, int colType) {
        LineProtocolException instance = instance();
        instance
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put("; value error: converting ").put(ilpValue)
                .put(" to ").put(ColumnType.nameOf(colType))
                .put(" will result in loss of precision");
        return instance;
    }

    public static LineProtocolException precisionLossError(String tableNameUtf16, DirectUtf8Sequence columnName, Sinkable ilpValue, int colType) {
        LineProtocolException instance = instance();
        instance
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put("; value error: converting ").put(ilpValue)
                .put(" to ").put(ColumnType.nameOf(colType))
                .put(" will result in loss of precision");
        return instance;
    }

    public static LineProtocolException precisionLossError(String tableNameUtf16, DirectUtf8Sequence columnName, CharSequence ilpValue, int colType) {
        LineProtocolException instance = instance();
        instance
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put("; value error: converting ").put(ilpValue)
                .put(" to ").put(ColumnType.nameOf(colType))
                .put(" will result in loss of precision");
        return instance;
    }

    public static LineProtocolException timestampValueOverflow(long timestamp) {
        return instance()
                .put("long overflow, timestamp: ").put(timestamp);
    }

    public static LineProtocolException unsupportedTimestampUnit(byte unit) {
        return instance()
                .put("unsupported timestamp unit: ").put(unit)
                .put("; the value must be suffixed with 'n' (nanos), 't' (micros) or 'm' (millis)");
    }

    public static LineProtocolException valueError(String tableNameUtf16, int colType, Utf8Sequence ilpValue, DirectUtf8Sequence columnName) {
        LineProtocolException instance = instance();
        instance
                .put("table: ").put(tableNameUtf16)
                .put(", column: ").put(columnName)
                .put("; value error: ").put(ilpValue)
                .put(" cannot be converted to column type: ").put(ColumnType.nameOf(colType));
        if (colType <= 0) {
            instance.put('(').put(colType).put(')');
        }
        return instance;
    }

    public LineProtocolException put(@Nullable Utf8Sequence us) {
        super.put(us);
        return this;
    }

    public LineProtocolException put(@Nullable CharSequence cs) {
        message.put(cs);
        return this;
    }

    public LineProtocolException put(long value) {
        message.put(value);
        return this;
    }

    public LineProtocolException put(Decimal256 value) {
        message.put(value);
        return this;
    }

    public LineProtocolException put(char c) {
        message.put(c);
        return this;
    }

    @Override
    public LineProtocolException putSafe(@Nullable Utf8Sequence us) {
        super.putSafe(us);
        return this;
    }

    @Override
    public LineProtocolException putSafe(long lo, long hi) {
        super.putSafe(lo, hi);
        return this;
    }

    private static LineProtocolException instance() {
        LineProtocolException ex = tlException.get();
        // This is to have correct stack trace in local debugging with -ea option
        assert (ex = new LineProtocolException()) != null;
        ex.clear(NON_CRITICAL);
        return ex;
    }
}
