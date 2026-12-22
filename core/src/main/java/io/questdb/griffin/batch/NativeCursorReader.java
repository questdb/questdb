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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ScalarSubQueryBoundRefFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.engine.functions.bool.BetweenTimestampCursorFunctionFactory.CursorBound;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the values of a slot from the one column of a sub-query. A sub-query that waits suspends the read, which goes on with the open cursor.
 */
abstract class NativeCursorReader implements NativeSlot.Reader {
    protected final int position;
    protected SubqueryRows rows;
    protected int type;
    private RecordCursor cursor;
    private boolean isOpen;

    private NativeCursorReader(int position) {
        this.position = position;
    }

    /**
     * The INTERVAL of the values of {@code timestampType} around the instant of a scalar sub-query, from the first one
     * not before it to the last one not after it; NULL without a row.
     */
    static NativeCursorReader bounds(int position, int timestampType) {
        return new Bounds(position, timestampType);
    }

    /**
     * The value of a scalar sub-query to compare with, in the type {@code slotType} of the comparison. For {@code >},
     * a text rounds down to a timestamp, and otherwise up; one that rounds is equal to no timestamp, and for {@code =}
     * the slot is a list which then holds no value.
     */
    static NativeCursorReader scalar(int position, int slotType, char operation) {
        return new Scalar(position, slotType, operation);
    }

    /** The texts the sub-query of an IN returns. */
    static NativeCursorReader texts(int position) {
        return new Texts(position);
    }

    @Override
    public final int read(ObjList<Function> operands, SqlExecutionContext context, ColumnBuffer values) throws SqlException {
        try {
            if (!isOpen) {
                final Function function = operands.getQuick(0);
                if (function instanceof ScalarSubQueryBoundRefFunction) {
                    // the intervals of the scan read the sub-query, and publish its value
                    return published(function, values);
                }
                final RecordCursorFactory factory = function.getRecordCursorFactory();
                type = ScalarSubQueryUtils.assertSingleColumn(factory, position).getColumnType(0);
                start(context);
                cursor = factory.getCursor(context);
                rows = SubqueryRows.of(cursor);
                isOpen = true;
            }
            final int count = load(values);
            closeCursor();
            return count;
        } catch (QueryPendingException suspended) {
            throw suspended;
        } catch (Throwable th) {
            release(th);
            throw th;
        }
    }

    @Override
    public final @Nullable Throwable release(@Nullable Throwable failure) {
        isOpen = false;
        rows = null;
        final RecordCursor open = cursor;
        cursor = null;
        return Misc.freeBestEffort(failure, open);
    }

    /** Appends the values of the rows, those after the ones it appended before a wait, and returns their number. */
    protected abstract int load(ColumnBuffer values) throws SqlException;

    protected abstract int published(Function function, ColumnBuffer values) throws SqlException;

    protected abstract void start(SqlExecutionContext context);

    private void closeCursor() {
        isOpen = false;
        rows = null;
        final RecordCursor open = cursor;
        cursor = null;
        Misc.free(open);
    }

    /** The first value not before the instant of the row, and the last one not after it. */
    private static final class Bounds extends Row {
        private final CursorBound bound = new CursorBound();
        private final TimestampDriver driver;

        private Bounds(int position, int timestampType) {
            super(position);
            driver = ColumnType.getTimestampDriver(timestampType);
        }

        @Override
        protected int append(@Nullable Record record, ColumnBuffer values) throws SqlException {
            bound.readValue(record, type, driver, position);
            values.append128(bound.getCeil(), bound.getFloor());
            return 1;
        }
    }

    /** Reads the one row of a scalar sub-query. */
    private static abstract class Row extends NativeCursorReader {
        private int count;
        private boolean isLoaded;

        private Row(int position) {
            super(position);
        }

        /** Appends what {@code record} holds, or what a sub-query without a row stands for, and returns the number of values. */
        protected abstract int append(@Nullable Record record, ColumnBuffer values) throws SqlException;

        @Override
        protected final int load(ColumnBuffer values) throws SqlException {
            if (!isLoaded) {
                count = append(rows.ensureRows() ? rows.nextRow() : null, values);
                isLoaded = true;
            }
            if (rows.ensureRows()) {
                throw SqlException.$(position, "scalar sub-query returned more than one row");
            }
            return count;
        }

        @Override
        protected final int published(Function function, ColumnBuffer values) throws SqlException {
            type = function.getType();
            return append(new Record() {
                @Override
                public long getTimestamp(int col) {
                    return function.getTimestamp(null);
                }
            }, values);
        }

        @Override
        protected final void start(SqlExecutionContext context) {
            isLoaded = false;
        }
    }

    private static final class Scalar extends Row {
        private final char operation;
        private final int slotType;

        private Scalar(int position, int slotType, char operation) {
            super(position);
            this.slotType = slotType;
            this.operation = operation;
        }

        @Override
        protected int append(@Nullable Record record, ColumnBuffer values) throws SqlException {
            final int tag = ColumnType.tagOf(type);
            switch (ColumnType.tagOf(slotType)) {
                case ColumnType.STRING ->
                        values.appendStr(record == null ? null : ScalarSubQueryUtils.readTextValue(record, tag, new StringSink()));
                case ColumnType.DOUBLE -> values.appendDouble(record == null ? Double.NaN : ScalarSubQueryUtils.readDoubleValue(record, tag));
                case ColumnType.LONG -> values.appendLong(record == null ? Numbers.LONG_NULL : ScalarSubQueryUtils.readLongValue(record, tag));
                default -> {
                    final TimestampDriver driver = ColumnType.getTimestampDriver(slotType);
                    if (record == null || tag == ColumnType.NULL) {
                        values.appendLong(Numbers.LONG_NULL);
                    } else if (tag == ColumnType.TIMESTAMP) {
                        values.appendLong(driver.from(record.getTimestamp(0), type));
                    } else {
                        return appendInstant(record, driver, tag == ColumnType.VARCHAR, values);
                    }
                }
            }
            return 1;
        }

        private int appendInstant(Record record, TimestampDriver driver, boolean isUtf8, ColumnBuffer values) throws SqlException {
            final ComparedInstant instant = new ComparedInstant();
            final Utf8Sequence utf8 = isUtf8 ? record.getVarcharA(0) : null;
            final CharSequence text = isUtf8 ? null : record.getStrA(0);
            try {
                if (isUtf8) {
                    instant.ofText(driver, utf8);
                } else {
                    instant.ofText(driver, text);
                }
                if (operation == '>') {
                    values.appendLong(instant.getFloor(driver));
                    return 1;
                }
                final long value = instant.getCeil(driver);
                if (operation == '=' && value != instant.getFloor(driver)) {
                    return 0;
                }
                values.appendLong(value);
                return 1;
            } catch (NumericException e) {
                final SqlException error = SqlException.$(position, "the cursor selected invalid timestamp value: ");
                throw isUtf8 ? error.put(utf8) : error.put(text);
            }
        }
    }

    private static final class Texts extends NativeCursorReader {
        private SqlExecutionCircuitBreaker breaker;
        private int count;
        private final StringSink sink = new StringSink();
        // null for a sub-query that selects NULL
        private @Nullable Record.CharSequenceFunction text;

        private Texts(int position) {
            super(position);
        }

        @Override
        protected int load(ColumnBuffer values) {
            if (text == null) {
                values.appendStr(null);
                return 1;
            }
            while (rows.ensureRows()) {
                breaker.statefulThrowExceptionIfTripped();
                values.appendStr(text.get(rows.nextRow(), 0, sink));
                count++;
            }
            return count;
        }

        @Override
        protected int published(Function function, ColumnBuffer values) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void start(SqlExecutionContext context) {
            count = 0;
            breaker = context.getCircuitBreaker();
            text = type == ColumnType.NULL ? null : SubqueryRows.textGetter(type);
        }
    }
}
