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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

/**
 * An instant a comparison compares with a TIMESTAMP or DATE operand, at the precision that spells it, which may be finer
 * than the operand's. {@link #ofText} is the one rule by which a comparison reads text: the binder reads a text constant
 * by it once, the conversion of the text a comparison reads, see
 * {@link io.questdb.griffin.engine.functions.TemporalTextFunctionFactory}, reads runtime-constant text by it once per
 * cursor and the text of a column on every row, and a CASE over a TIMESTAMP or DATE key reads its WHEN text by it, so a
 * literal, a bind variable, a constant a rewrite substitutes and a column read alike. A caller reads text for an operand
 * at the driver of the operand's type, see {@link #getDriver}.
 * <p>
 * Text spells an instant as a timestamp literal does ({@link TimestampDriver#parseFloorLiteral}): a year, a month, a
 * date, or a date and a time to any fraction of a second, in UTC or at a zone offset, or an ISO week. A bare number
 * of four digits spells the year, and NULL text reads as NULL. The text reads at the precision a TIMESTAMP literal is
 * typed at, whatever the operand's: in nanoseconds when it spells a fraction finer than microseconds that the
 * nanosecond range holds, otherwise in microseconds, see {@link #getAdaptiveTimestampType}. Text that spells no
 * timestamp literal spells the instant the implicit conversion to the operand's type has always read it as, see
 * {@link TimestampDriver#parseImplicitCast(CharSequence)}: an epoch number in the operand's unit, milliseconds for a
 * DATE, microseconds for a TIMESTAMP and nanoseconds for a TIMESTAMP_NS, or a PostgreSQL date with a zone name. So a
 * comparison reads every text its operand's implicit conversion reads, and reads a year, an ISO week and a fraction
 * finer than the operand as the literal does. A comparison reads the instant at its operand's precision as
 * {@link io.questdb.griffin.TemporalReading} says, from the last operand value not after it, {@link #getFloor}, and the
 * first not before it, {@link #getCeil}; a TIMESTAMP_NS operand cannot hold an instant outside its range, see
 * {@link TimestampDriver#ceilFrom}. Reading text allocates nothing: text that spells no instant throws the flyweight
 * {@link NumericException}.
 */
public final class ComparedInstant {
    private static final int FIRST_NANO_YEAR = 1677;
    private static final int LAST_NANO_YEAR = 2262;
    private boolean isLiteral;
    private int type;
    private long value;

    /**
     * The precision a timestamp literal is typed at: TIMESTAMP_NS when the text spells a fraction finer than
     * microseconds that the nanosecond range holds, otherwise {@code type}.
     */
    public static int getAdaptiveTimestampType(@Nullable CharSequence text, int type) {
        final int year = extractYear(text);
        if (text == null || !isNanoText(text, year)) {
            return type;
        }
        if (isEdgeNanoYear(year)) {
            try {
                NanosTimestampDriver.INSTANCE.parseFloorLiteral(text);
            } catch (NumericException e) {
                return type;
            }
        }
        return ColumnType.TIMESTAMP_NANO;
    }

    /**
     * The driver of the precision of a TIMESTAMP or DATE operand: milliseconds for a DATE.
     */
    public static TimestampDriver getDriver(int operandType) {
        return operandType == ColumnType.DATE ? MillisTimestampDriver.INSTANCE : ColumnType.getTimestampDriver(operandType);
    }

    /**
     * Whether the nanosecond range does not hold every instant of the year.
     */
    public static boolean isBeyondNanoRange(int year) {
        return year <= FIRST_NANO_YEAR || year >= LAST_NANO_YEAR;
    }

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
     * Whether text spelled the instant as a timestamp literal does, which spells the same instant at every precision.
     * Text that spells it only in a form of the operand's implicit conversion, such as an epoch number in the operand's
     * unit, does not, see {@link #ofText}, and neither does a value or NULL.
     */
    public boolean isLiteral() {
        return isLiteral;
    }

    /**
     * Whether text spelled, as a timestamp literal, exactly {@code value} of {@code type}, a timestamp type or DATE: the
     * one rule by which a constant of the value that a comparison reads from the text keeps the text, which a plan then
     * shows as the user wrote it. Text that the value rounds, and text that spells no timestamp literal, see
     * {@link #isLiteral}, do not.
     */
    public boolean isLiteralOf(long value, int type) {
        if (!isLiteral) {
            return false;
        }
        final TimestampDriver driver = getDriver(type);
        return getCeil(driver) == value && getFloor(driver) == value;
    }

    /**
     * The instant a TIMESTAMP or DATE value of {@code type} holds.
     */
    public ComparedInstant of(long value, int type) {
        this.type = type;
        this.value = value;
        this.isLiteral = false;
        return this;
    }

    /**
     * NULL, at the driver's type.
     */
    public ComparedInstant ofNull(TimestampDriver driver) {
        return of(Numbers.LONG_NULL, driver.getTimestampType());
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
        final int year = extractYear(text);
        try {
            if (isNanoText(text, year)) {
                try {
                    return ofLiteral(NanosTimestampDriver.INSTANCE.parseFloorLiteral(text), ColumnType.TIMESTAMP_NANO);
                } catch (NumericException e) {
                    if (!isEdgeNanoYear(year)) {
                        throw e;
                    }
                }
            }
            return ofLiteral(MicrosTimestampDriver.INSTANCE.parseFloorLiteral(text), ColumnType.TIMESTAMP_MICRO);
        } catch (NumericException ignore) {
        }
        return of(driver.parseImplicitCast(text), driver.getTimestampType());
    }

    /**
     * {@link #ofText(TimestampDriver, CharSequence)} for VARCHAR text.
     *
     * @throws NumericException when the text spells no instant
     */
    public ComparedInstant ofText(TimestampDriver driver, @Nullable Utf8Sequence text) throws NumericException {
        if (text == null) {
            return ofNull(driver);
        }
        // the digits, dots, spaces and T the precision reads are ASCII, which no byte of a multi-byte character spells
        final CharSequence ascii = text.asAsciiCharSequence();
        final int year = extractYear(ascii);
        try {
            if (isNanoText(ascii, year)) {
                try {
                    return ofLiteral(NanosTimestampDriver.INSTANCE.parseFloorLiteral(text), ColumnType.TIMESTAMP_NANO);
                } catch (NumericException e) {
                    if (!isEdgeNanoYear(year)) {
                        throw e;
                    }
                }
            }
            return ofLiteral(MicrosTimestampDriver.INSTANCE.parseFloorLiteral(text), ColumnType.TIMESTAMP_MICRO);
        } catch (NumericException ignore) {
        }
        return of(driver.parseImplicitCast(text), driver.getTimestampType());
    }

    private ComparedInstant ofLiteral(long value, int type) {
        of(value, type);
        isLiteral = true;
        return this;
    }

    /**
     * The year the first four consecutive digits within the first ten characters spell, or -1.
     */
    private static int extractYear(@Nullable CharSequence text) {
        if (text == null || text.length() < 4) {
            return -1;
        }
        int digitCount = 0;
        for (int i = 0, n = Math.min(text.length(), 10); i < n; i++) {
            final char c = text.charAt(i);
            if (c < '0' || c > '9') {
                digitCount = 0;
            } else if (++digitCount == 4) {
                return (text.charAt(i - 3) - '0') * 1000 + (text.charAt(i - 2) - '0') * 100 + (text.charAt(i - 1) - '0') * 10 + c - '0';
            }
        }
        return -1;
    }

    /**
     * Whether the nanosecond range holds only part of the year.
     */
    private static boolean isEdgeNanoYear(int year) {
        return year == FIRST_NANO_YEAR || year == LAST_NANO_YEAR;
    }

    /**
     * Whether text in {@code year} spells a fraction of a second finer than microseconds in a year the nanosecond range
     * holds, at least in part: more than six digits after the last dot, which no space or {@code T} follows.
     */
    private static boolean isNanoText(CharSequence text, int year) {
        if (year < FIRST_NANO_YEAR || year > LAST_NANO_YEAR) {
            return false;
        }
        int lastDot = -1;
        for (int i = text.length() - 1; i > -1; i--) {
            final char c = text.charAt(i);
            if (c == '.') {
                lastDot = i;
                break;
            }
            if (c == ' ' || c == 'T') {
                return false;
            }
        }
        if (lastDot < 0) {
            return false;
        }
        int digitCount = 0;
        for (int i = lastDot + 1, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            if (c < '0' || c > '9') {
                break;
            }
            digitCount++;
        }
        return digitCount > 6;
    }
}
