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

package io.questdb.griffin.model;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.FunctionResolver;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import org.jetbrains.annotations.Nullable;

/**
 * An instant a comparison compares with a TIMESTAMP or DATE operand, at the precision that spells it, which may be finer
 * than the operand's. {@link #ofText} reads text by the one rule every such comparison reads text by: the binder reads a
 * text literal by it, a DATE parameter reads a text literal by it, and the conversion of runtime-constant text reads its
 * text by it once per cursor, see {@link io.questdb.griffin.engine.functions.TemporalTextFunctionFactory}, so a text and
 * the same text bound at runtime read alike.
 * <p>
 * Text spells an instant as a timestamp literal does ({@link TimestampDriver#parseFloorLiteral}): a year, a month, a
 * date, or a date and a time to any fraction of a second, in UTC or at a zone offset, or an ISO week. A bare number
 * of four digits spells the year, and NULL text reads as NULL. The text reads at the precision a TIMESTAMP literal is
 * typed at, whatever the operand's: in nanoseconds when it spells a fraction finer than microseconds that the
 * nanosecond range holds, otherwise in microseconds, see {@link FunctionResolver#getAdaptiveTimestampType}. Text
 * compared with a TIMESTAMP spells an instant only so. Text compared with a DATE that spells no timestamp literal
 * spells, in milliseconds, the instant DATE text has always spelled, see
 * {@link TimestampDriver#parseImplicitCast(CharSequence)}: an epoch number of milliseconds, or a PostgreSQL date with a
 * zone name. A comparison reads the instant at its operand's precision as {@link io.questdb.griffin.TemporalReading}
 * says, from the last operand value not after it, {@link #getFloor}, and the first not before it, {@link #getCeil}; a
 * TIMESTAMP_NS operand cannot hold an instant outside its range, see {@link TimestampDriver#ceilFrom}.
 */
public final class ComparedInstant {
    private int type;
    private long value;

    /**
     * The first value at the driver's precision not before the instant; NULL for NULL.
     */
    public long getCeil(TimestampDriver driver) {
        return driver.ceilFrom(value, type);
    }

    /**
     * The last value at the driver's precision not after the instant; NULL for NULL.
     */
    public long getFloor(TimestampDriver driver) {
        return driver.floorFrom(value, type);
    }

    /**
     * The precision that spells the instant: a timestamp type, or DATE.
     */
    public int getType() {
        return type;
    }

    /**
     * The instant at {@link #getType}, or NULL.
     */
    public long getValue() {
        return value;
    }

    /**
     * The instant a TIMESTAMP or DATE value of {@code type} holds.
     */
    public ComparedInstant of(long value, int type) {
        this.type = type;
        this.value = value;
        return this;
    }

    /**
     * The instant text that a comparison compares with values of the driver's type spells, see the class comment.
     *
     * @throws NumericException when the text spells no instant
     */
    public ComparedInstant ofText(TimestampDriver driver, @Nullable CharSequence text) throws NumericException {
        if (text == null) {
            return ofNull(driver);
        }
        final int literalType = FunctionResolver.getAdaptiveTimestampType(text, ColumnType.TIMESTAMP_MICRO);
        try {
            return of(ColumnType.getTimestampDriver(literalType).parseFloorLiteral(text), literalType);
        } catch (NumericException e) {
            if (driver.getTimestampType() != ColumnType.DATE) {
                throw e;
            }
        }
        return of(driver.parseImplicitCast(text), ColumnType.DATE);
    }

    /**
     * NULL, at the driver's type.
     */
    public ComparedInstant ofNull(TimestampDriver driver) {
        return of(Numbers.LONG_NULL, driver.getTimestampType());
    }
}
