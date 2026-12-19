/*******************************************************************************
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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;

/**
 * Helpers shared by the cursor-comparison factories (for example {@code col > (select ...)}),
 * where the right-hand operand is a scalar sub-query cursor expected to yield at most one row.
 */
public final class ScalarSubQueryUtils {

    private ScalarSubQueryUtils() {
    }

    /**
     * Enforces that a scalar sub-query cursor holds no further rows once its single value has
     * been consumed. Must be called only after the first row has already been read and its value
     * extracted into a stable (non-flyweight) field, because this advances the cursor by one row.
     *
     * @param cursor   the sub-query cursor, positioned on its first (already-read) row
     * @param position the parse position of the sub-query, used for the error marker
     * @throws SqlException if the cursor yields a second row
     */
    public static void assertNoMoreRows(RecordCursor cursor, int position) throws SqlException {
        if (cursor.hasNext()) {
            throw SqlException.$(position, "scalar sub-query returned more than one row");
        }
    }

    /**
     * Validates that a scalar sub-query factory provides exactly one column.
     *
     * @param factory  the sub-query cursor factory
     * @param position the parse position of the sub-query, used for the error marker
     * @return the factory metadata, for further column-type validation
     * @throws SqlException if the sub-query selects more than one column
     */
    public static RecordMetadata assertSingleColumn(RecordCursorFactory factory, int position) throws SqlException {
        final RecordMetadata metadata = factory.getMetadata();
        if (metadata.getColumnCount() != 1) {
            throw SqlException.$(position, "select must provide exactly one column");
        }
        return metadata;
    }

    /**
     * Reads the single-column scalar of a sub-query record widened to {@code double}. Typed integer
     * NULLs map to {@link Double#NaN} so the comparison follows QuestDB's sentinel-null convention
     * instead of comparing against a raw sentinel value: strict comparisons match no rows, while the
     * negated inclusive forms ({@code >=}, {@code <=}) match rows whose left operand is also null
     * (null equals null).
     *
     * @param record        the sub-query record positioned on the scalar row
     * @param columnTypeTag the {@link ColumnType} tag of the cursor column
     * @return the scalar as a double, or {@link Double#NaN} for null values
     */
    public static double readDoubleValue(Record record, int columnTypeTag) {
        return switch (columnTypeTag) {
            case ColumnType.DOUBLE -> record.getDouble(0);
            case ColumnType.FLOAT -> record.getFloat(0);
            case ColumnType.LONG -> {
                final long l = record.getLong(0);
                yield l == Numbers.LONG_NULL ? Double.NaN : l;
            }
            case ColumnType.INT -> {
                final int i = record.getInt(0);
                yield i == Numbers.INT_NULL ? Double.NaN : i;
            }
            case ColumnType.SHORT -> record.getShort(0);
            case ColumnType.BYTE -> record.getByte(0);
            default -> Double.NaN;
        };
    }

    /**
     * Reads the single-column scalar of a sub-query record as an {@code int}. Only narrow integer
     * cursor columns are expected here; anything else (including the NULL type) yields
     * {@link Numbers#INT_NULL}, which follows QuestDB's sentinel-null convention: strict comparisons
     * match no rows, while the negated inclusive forms ({@code >=}, {@code <=}) match rows whose
     * left operand is also null (null equals null).
     *
     * @param record        the sub-query record positioned on the scalar row
     * @param columnTypeTag the {@link ColumnType} tag of the cursor column
     * @return the scalar as an int, or {@link Numbers#INT_NULL} for null values
     */
    public static int readIntValue(Record record, int columnTypeTag) {
        return switch (columnTypeTag) {
            case ColumnType.BYTE -> record.getByte(0);
            case ColumnType.SHORT -> record.getShort(0);
            case ColumnType.INT -> record.getInt(0);
            default -> Numbers.INT_NULL;
        };
    }

    /**
     * Reads the single-column scalar of a sub-query record widened to {@code long}. An INT_NULL
     * cursor scalar maps to {@link Numbers#LONG_NULL} (via {@link Numbers#intToLong}) so it follows
     * QuestDB's sentinel-null convention rather than behaving like {@code Integer.MIN_VALUE}: strict
     * comparisons match no rows, while the negated inclusive forms ({@code >=}, {@code <=}) match
     * rows whose left operand is also null (null equals null).
     *
     * @param record        the sub-query record positioned on the scalar row
     * @param columnTypeTag the {@link ColumnType} tag of the cursor column
     * @return the scalar as a long, or {@link Numbers#LONG_NULL} for null values
     */
    public static long readLongValue(Record record, int columnTypeTag) {
        return switch (columnTypeTag) {
            case ColumnType.BYTE -> record.getByte(0);
            case ColumnType.SHORT -> record.getShort(0);
            case ColumnType.INT -> Numbers.intToLong(record.getInt(0));
            case ColumnType.LONG -> record.getLong(0);
            default -> Numbers.LONG_NULL;
        };
    }

    /**
     * Opens the scalar sub-query cursor and reads its single timestamp value. The cursor is opened
     * with a try-with-resources block, so it is guaranteed closed on every path: normal return,
     * zero-row return, the multi-row throw, and any exception raised while reading.
     * <p>
     * Contract by row count:
     * <ul>
     *   <li>zero rows: returns {@link Numbers#LONG_NULL} as the null sentinel;</li>
     *   <li>one row: returns {@code getTimestamp(0)} of that row, which is itself
     *       {@link Numbers#LONG_NULL} when the scalar is null;</li>
     *   <li>more than one row: throws {@link SqlException} at {@code position} with the message
     *       {@code "scalar sub-query returned more than one row"} (via
     *       {@link #assertNoMoreRows(RecordCursor, int)}).</li>
     * </ul>
     * The value is read directly from column 0 as a timestamp; no type or precision conversion is
     * performed.
     *
     * @param factory          the scalar sub-query cursor factory (column 0 must be a timestamp)
     * @param executionContext the execution context used to open the cursor
     * @param position         the parse position of the sub-query, used for the error marker
     * @return the single timestamp value, or {@link Numbers#LONG_NULL} for a zero-row or null result
     * @throws SqlException if the sub-query yields more than one row
     */
    public static long readTimestamp(
            RecordCursorFactory factory,
            SqlExecutionContext executionContext,
            int position
    ) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(executionContext)) {
            if (!cursor.hasNext()) {
                return Numbers.LONG_NULL;
            }
            final long timestamp = cursor.getRecord().getTimestamp(0);
            assertNoMoreRows(cursor, position);
            return timestamp;
        }
    }

    /**
     * Reads the single value of the open scalar sub-query cursor as a timestamp of {@code timestampType}, converting
     * the column the way a constant of the column's type converts to that timestamp type, and closes the cursor on
     * every path. The row-count contract matches {@link #readTimestamp(RecordCursorFactory, SqlExecutionContext, int)}.
     *
     * @param cursor        the open cursor of the scalar sub-query, which has exactly one column
     * @param columnType    the type of that column
     * @param position      the parse position of the sub-query, used for the error marker
     * @param timestampType the timestamp type of the returned value
     * @return the converted value, or {@link Numbers#LONG_NULL} for a zero-row or null result
     * @throws SqlException if the sub-query yields more than one row
     */
    public static long readTimestamp(
            RecordCursor cursor,
            int columnType,
            int position,
            int timestampType
    ) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        try (cursor) {
            if (!cursor.hasNext()) {
                return Numbers.LONG_NULL;
            }
            final long timestamp = readTimestampValue(cursor.getRecord(), columnType, driver);
            assertNoMoreRows(cursor, position);
            return timestamp;
        }
    }

    public static CharSequence readTextValue(Record record, int tag, StringSink sink) {
        sink.clear();
        switch (tag) {
            case ColumnType.VARCHAR -> {
                final Utf8Sequence value = record.getVarcharA(0);
                return value != null && Utf8s.utf8ToUtf16(value, sink) ? sink : null;
            }
            case ColumnType.CHAR -> {
                final char value = record.getChar(0);
                if (value == 0) {
                    return null;
                }
                sink.put(value);
            }
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> {
                final long value = readLongValue(record, tag);
                if (value == Numbers.LONG_NULL) {
                    return null;
                }
                sink.put(value);
            }
            default -> {
                final CharSequence value = tag == ColumnType.STRING ? record.getStrA(0) : tag == ColumnType.SYMBOL ? record.getSymA(0) : null;
                if (value == null) {
                    return null;
                }
                sink.put(value);
            }
        }
        return sink;
    }

    /**
     * Builds the error for a comparison operand whose type no scalar sub-query comparison supports.
     */
    public static SqlException unsupportedOperand(int position, int type) {
        return SqlException.$(position, "cannot compare ").put(ColumnType.nameOf(type)).put(" with a scalar sub-query");
    }

    private static long readTimestampValue(Record record, int columnType, TimestampDriver driver) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.TIMESTAMP -> driver.from(record.getTimestamp(0), columnType);
            case ColumnType.DATE -> driver.fromDate(record.getDate(0));
            case ColumnType.STRING -> driver.implicitCast(record.getStrA(0));
            case ColumnType.SYMBOL -> driver.implicitCast(record.getSymA(0), ColumnType.SYMBOL);
            case ColumnType.VARCHAR -> driver.implicitCastVarchar(record.getVarcharA(0));
            case ColumnType.FLOAT -> {
                final float value = record.getFloat(0);
                yield Float.isNaN(value) ? Numbers.LONG_NULL : (long) value;
            }
            case ColumnType.CHAR -> {
                final char value = record.getChar(0);
                yield value == 0 ? Numbers.LONG_NULL : SqlUtil.implicitCastCharAsType(value, driver.getTimestampType());
            }
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG ->
                    readLongValue(record, ColumnType.tagOf(columnType));
            case ColumnType.NULL -> Numbers.LONG_NULL;
            default ->
                    throw CairoException.critical(0).put("unsupported scalar sub-query bound type: ").put(ColumnType.nameOf(columnType));
        };
    }
}
