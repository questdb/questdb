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

package io.questdb.griffin.engine.functions.rnd;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.CarrierLocal;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import org.jetbrains.annotations.NotNull;

public class SharedRandom {
    // async random is used by SQL Async implementation in order to
    // not disturb the existing tests
    public static final CarrierLocal<Rnd> ASYNC_RANDOM = new CarrierLocal<>();
    public static final CarrierLocal<Rnd> RANDOM = new CarrierLocal<>();

    public static Rnd getAsyncRandom(CairoConfiguration configuration) {
        return getRnd(configuration, ASYNC_RANDOM);
    }

    public static Rnd getRandom(CairoConfiguration configuration) {
        return getRnd(configuration, RANDOM);
    }

    @NotNull
    private static Rnd getRnd(CairoConfiguration configuration, CarrierLocal<Rnd> tlRnd) {
        Rnd rnd = tlRnd.get();
        if (rnd == null) {
            tlRnd.set(rnd = new Rnd(
                            configuration.getNanosecondClock().getTicks(),
                            configuration.getMicrosecondClock().getTicks()
                    )
            );
        }
        return rnd;
    }

    static long asDate(ConstantExpression expr) {
        final int type = expr.getDataType();
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.TIMESTAMP -> ColumnType.getTimestampDriver(type).toDate(expr.getLongValue());
            default -> expr.getLongValue();
        };
    }

    static double asDouble(ConstantExpression expr) {
        return switch (ColumnType.tagOf(expr.getDataType())) {
            case ColumnType.NULL -> Double.NaN;
            case ColumnType.BYTE -> expr.getByteValue();
            case ColumnType.SHORT -> expr.getShortValue();
            case ColumnType.CHAR -> castCharToDouble(expr.getCharValue());
            case ColumnType.INT -> Numbers.intToDouble(expr.getIntValue());
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> {
                final long v = expr.getLongValue();
                yield v != Numbers.LONG_NULL ? v : Double.NaN;
            }
            case ColumnType.FLOAT -> expr.getFloatValue();
            default -> expr.getDoubleValue();
        };
    }

    static int asInt(ConstantExpression expr) {
        return switch (ColumnType.tagOf(expr.getDataType())) {
            case ColumnType.NULL -> Numbers.INT_NULL;
            case ColumnType.BYTE -> expr.getByteValue();
            case ColumnType.SHORT -> expr.getShortValue();
            case ColumnType.CHAR -> castCharToInt(expr.getCharValue(), ColumnType.INT);
            default -> expr.getIntValue();
        };
    }

    static long asLong(ConstantExpression expr) {
        return switch (ColumnType.tagOf(expr.getDataType())) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.BYTE -> expr.getByteValue();
            case ColumnType.SHORT -> expr.getShortValue();
            case ColumnType.CHAR -> castCharToInt(expr.getCharValue(), ColumnType.LONG);
            case ColumnType.INT -> Numbers.intToLong(expr.getIntValue());
            default -> expr.getLongValue();
        };
    }

    static CharSequence asStr(ConstantExpression expr) {
        final int tag = ColumnType.tagOf(expr.getDataType());
        if (tag == ColumnType.CHAR) {
            return expr.getCharValue() != 0 ? expr.getChars() : null;
        }
        return expr.getStr();
    }

    static long asTimestamp(ConstantExpression expr, TimestampDriver driver) {
        final int type = expr.getDataType();
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.DATE -> driver.fromDate(expr.getLongValue());
            case ColumnType.TIMESTAMP -> driver.from(expr.getLongValue(), type);
            default -> driver.from(expr.getLongValue(), MicrosTimestampDriver.INSTANCE.getTimestampType());
        };
    }

    static double castCharToDouble(char c) {
        return castCharToInt(c, ColumnType.DOUBLE);
    }

    private static int castCharToInt(char c, int toType) {
        final int v = c - '0';
        if (v > -1 && v < 10) {
            return v;
        }
        throw ImplicitCastException.inconvertibleValue(c, ColumnType.CHAR, toType);
    }

    static void validateConvertibleToLong(ConstantExpression expr, int position) throws SqlException {
        final int type = expr.getDataType();
        switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL, ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT,
                 ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.IPv4 -> {
            }
            case ColumnType.CHAR -> {
                final char c = expr.getCharValue();
                final int v = c - '0';
                if (v < 0 || v >= 10) {
                    throw ImplicitCastException.inconvertibleValue(c, ColumnType.CHAR, ColumnType.LONG);
                }
            }
            case ColumnType.STRING, ColumnType.SYMBOL -> SqlUtil.implicitCastStrAsLong(expr.getStr());
            case ColumnType.VARCHAR -> SqlUtil.implicitCastVarcharAsLong(expr.getVarcharValue());
            default -> throw SqlException.position(position).put("argument type ")
                    .put(ColumnType.nameOf(type)).put(" is not supported");
        }
    }
}
