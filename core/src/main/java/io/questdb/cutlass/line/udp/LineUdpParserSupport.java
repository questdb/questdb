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

package io.questdb.cutlass.line.udp;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableWriter;
import io.questdb.cutlass.line.LineUtils;
import io.questdb.griffin.SqlKeywords;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Long256Acceptor;
import io.questdb.std.Long256FromCharSequenceDecoder;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;

public class LineUdpParserSupport {
    private final static Log LOG = LogFactory.getLog(LineUdpParserSupport.class);
    private static final Long256Acceptor NOOP_LONG256_ACCEPTOR = (_, _, _, _) -> {
    };

    /**
     * The type of the column a field value creates: the type {@link #getValueType} gave the value, except that a
     * value it typed as a float by its first and last characters, which no float column can store, such as +05:30,
     * 10.0.0.1 or 1e400, creates a SYMBOL column that keeps the text instead of a float column holding NULL. The
     * parser calls this only for a value that creates a column, so values sent to existing columns cost nothing more.
     */
    public static int getNewColumnType(CharSequence value, int valueType, short defaultFloatColumnType) {
        if (valueType == defaultFloatColumnType && !SqlKeywords.isNanKeyword(value)) {
            try {
                if (defaultFloatColumnType == ColumnType.FLOAT) {
                    Numbers.parseFloat(value);
                } else {
                    Numbers.parseDouble(value);
                }
            } catch (NumericException e) {
                return ColumnType.SYMBOL;
            }
        }
        return valueType;
    }

    public static int getValueType(CharSequence value) {
        return getValueType(value, ColumnType.DOUBLE, ColumnType.LONG, true);
    }

    public static int getValueType(CharSequence value, boolean useLegacyStringDefault) {
        return getValueType(value, ColumnType.DOUBLE, ColumnType.LONG, useLegacyStringDefault);
    }

    public static int getValueType(CharSequence value, short defaultFloatColumnType, short defaultIntegerColumnType, boolean useLegacyStringDefault) {
        // method called for inbound ilp messages on each value.
        // returning UNDEFINED makes the whole line be skipped.
        // 0 len values, return null type.
        // the goal of this method is to guess the potential type,
        // and then it will be parsed accordingly by 'putValue'.
        int valueLen = value.length();
        if (valueLen > 0) {
            char first = value.charAt(0);
            char last = value.charAt(valueLen - 1); // see AbstractLineSender.field methods
            switch (last) {
                case 'i':
                    if (valueLen > 3 && value.charAt(0) == '0' && value.charAt(1) == 'x') {
                        return ColumnType.LONG256;
                    }
                    return valueLen == 1 ? ColumnType.SYMBOL : defaultIntegerColumnType;
                case 't':
                    if (valueLen > 1 && ((first >= '0' && first <= '9') || first == '-')) {
                        return ColumnType.TIMESTAMP_MICRO;
                    }
                    // fall through
                case 'T':
                    // t
                    // T
                case 'e':
                case 'E':
                    // tru(e)
                    // fals(e)
                case 'f':
                case 'F':
                    // f
                    // F
                    if (valueLen == 1) {
                        return last != 'e' ? ColumnType.BOOLEAN : ColumnType.SYMBOL;
                    }
                    return SqlKeywords.isTrueKeyword(value) || SqlKeywords.isFalseKeyword(value) ?
                            ColumnType.BOOLEAN : ColumnType.SYMBOL;
                case '"':
                    if (valueLen < 2 || value.charAt(0) != '\"') {
                        LOG.error().$("incorrectly quoted string: ").$(value).$();
                        return ColumnType.UNDEFINED;
                    }
                    return useLegacyStringDefault ? ColumnType.STRING : ColumnType.VARCHAR;
                default:
                    if (last >= '0' && last <= '9' && ((first >= '0' && first <= '9') || first == '-' || first == '+' || first == '.')) {
                        return defaultFloatColumnType;
                    }
                    if (SqlKeywords.isNanKeyword(value) || isInfinity(value)) {
                        return defaultFloatColumnType;
                    }
                    if (value.charAt(0) == '"') {
                        return ColumnType.UNDEFINED;
                    }
                    return ColumnType.SYMBOL;
            }
        }
        return ColumnType.NULL;
    }

    /**
     * Tells whether a field value is one of the spellings ILP over TCP parses as an infinite float:
     * Numbers.parseDouble() takes Infinity, case-sensitive, with an optional sign.
     */
    public static boolean isInfinity(CharSequence value) {
        return Chars.equals(value, "Infinity") || Chars.equals(value, "-Infinity") || Chars.equals(value, "+Infinity");
    }

    /**
     * Tells whether a quoted string field holds a LONG256 in the form ILP over TCP stores from a
     * string: 0x and an even count of hex digits, at most 64, between the quotes, as
     * {@link Numbers#extractLong256(CharSequence, Long256Acceptor)} takes it.
     *
     * @param value the field value, quotes included
     */
    public static boolean isLong256String(CharSequence value) {
        final int len = value.length();
        if (len > 4 && (len & 1) == 0 && len < 69 && value.charAt(1) == '0' && value.charAt(2) == 'x') {
            try {
                Long256FromCharSequenceDecoder.decode(value, 3, len - 1, NOOP_LONG256_ACCEPTOR);
                return true;
            } catch (ImplicitCastException e) {
                return false;
            }
        }
        return false;
    }

    /**
     * Writes column value to table row. CharSequence value is interpreted depending on
     * column type and written to column, identified by columnIndex. A value that does not
     * parse as the column type is logged and leaves the column NULL for the row; an integer
     * outside the range of a BYTE column throws a CairoException instead, which drops the row.
     *
     * @param row         table row
     * @param columnType  column type value will be cast to
     * @param valueType   the type {@link #getValueType(CharSequence)} gave the value; a STRING or
     *                    VARCHAR value carries its quotes
     * @param columnIndex index of column to write value to
     * @param value       value characters
     */
    public static void putValue(
            TableWriter.Row row,
            int columnType,
            int valueType,
            int columnIndex,
            CharSequence value
    ) {
        if (!value.isEmpty()) {
            try {
                // the column's ILP kind (LineUtils.columnKind()): its accessor family's tag,
                // GEOHASH for every geohash width or DECIMAL for every decimal width; kinds without
                // an arm are ignored
                switch (LineUtils.columnKind(columnType)) {
                    case ColumnType.LONG:
                        row.putLong(columnIndex, Numbers.parseLong(value, 0, value.length() - 1));
                        break;
                    case ColumnType.BOOLEAN:
                        row.putBool(columnIndex, isTrue(value));
                        break;
                    case ColumnType.STRING:
                        row.putStr(columnIndex, value, 1, value.length() - 2);
                        break;
                    case ColumnType.VARCHAR:
                        Utf8StringSink utf8Sink = Misc.getThreadLocalUtf8Sink();
                        utf8Sink.put(value, 1, value.length() - 1);
                        row.putVarchar(columnIndex, utf8Sink);
                        break;
                    case ColumnType.SYMBOL:
                        row.putSym(columnIndex, unquoted(value, valueType));
                        break;
                    case ColumnType.UUID:
                        row.putUuid(columnIndex, unquoted(value, valueType));
                        break;
                    case ColumnType.DECIMAL:
                        row.putDecimalStr(columnIndex, unquoted(value, valueType));
                        break;
                    case ColumnType.DOUBLE:
                        row.putDouble(columnIndex, Numbers.parseDouble(value));
                        break;
                    case ColumnType.FLOAT:
                        row.putFloat(columnIndex, Numbers.parseFloat(value));
                        break;
                    case ColumnType.INT:
                        row.putInt(columnIndex, Numbers.parseInt(value, 0, value.length() - 1));
                        break;
                    case ColumnType.IPv4:
                        row.putIPv4(columnIndex, Numbers.parseIPv4UDP(value));
                        break;
                    case ColumnType.SHORT:
                        row.putShort(columnIndex, Numbers.parseShort(value, 0, value.length() - 1));
                        break;
                    case ColumnType.BYTE:
                        long v = Numbers.parseLong(value, 0, value.length() - 1);
                        if (v < Byte.MIN_VALUE || v > Byte.MAX_VALUE) {
                            throw CairoException.nonCritical()
                                    .put("line protocol integer is out of byte bounds [columnIndex=")
                                    .put(columnIndex)
                                    .put(", v=")
                                    .put(v)
                                    .put(']');
                        }
                        row.putByte(columnIndex, (byte) v);
                        break;
                    case ColumnType.DATE:
                        row.putDate(columnIndex, Numbers.parseLong(value, 0, value.length() - 1));
                        break;
                    case ColumnType.LONG256:
                        if (value.charAt(0) == '"') {
                            // a string field, which the parser admits only when isLong256String()
                            row.putLong256(columnIndex, value, 3, value.length() - 1);
                            break;
                        }
                        int limit = value.length() - 1;
                        if (value.charAt(limit) != 'i') {
                            limit++;
                        }
                        row.putLong256(columnIndex, value, 2, limit);
                        break;
                    case ColumnType.TIMESTAMP:
                        row.putTimestamp(columnIndex, Numbers.parseLong(value, 0, value.length() - 1));
                        break;
                    case ColumnType.CHAR:
                        row.putChar(columnIndex, value.length() == 2 ? (char) 0 : value.charAt(1)); // skip quotes
                        break;
                    case ColumnType.GEOHASH:
                        // the row picks the geohash column's storage width
                        row.putGeoHash(
                                columnIndex,  // skip quotes
                                GeoHashes.fromStringTruncatingNl(
                                        value,
                                        1,
                                        value.length() - 1,
                                        ColumnType.getGeoHashBits(columnType)
                                )
                        );
                        break;
                    case ColumnType.NULL:
                    default:
                        // unsupported types and null are ignored
                        break;
                }
            } catch (NumericException | ImplicitCastException e) {
                LOG.info()
                        .$("cast error [value=")
                        .$(value).$(", toType=")
                        .$(ColumnType.nameOf(columnType))
                        .$(']')
                        .$();
            }
        } else {
            putNullValue(row, columnIndex, columnType);
        }
    }

    private static boolean isTrue(CharSequence value) {
        return (value.charAt(0) | 32) == 't';
    }

    /**
     * The value without its quotes when it came in as a quoted string, else the value as it is:
     * a tag value keeps every character, quotes included, and a number keeps its spelling, as over
     * TCP; so does a bare text field value, which TCP refuses.
     */
    private static CharSequence unquoted(CharSequence value, int valueType) {
        if (valueType != ColumnType.STRING && valueType != ColumnType.VARCHAR) {
            return value;
        }
        final StringSink sink = Misc.getThreadLocalSink();
        sink.put(value, 1, value.length() - 1);
        return sink;
    }

    private static void putNullValue(TableWriter.Row row, int columnIndex, int columnType) {
        switch (LineUtils.columnKind(columnType)) {
            case ColumnType.BOOLEAN:
                row.putBool(columnIndex, false);
                break;
            case ColumnType.STRING:
                row.putStr(columnIndex, null);
                break;
            case ColumnType.VARCHAR:
                row.putVarchar(columnIndex, null);
                break;
            case ColumnType.SYMBOL:
                row.putSym(columnIndex, null);
                break;
            case ColumnType.DOUBLE:
                row.putDouble(columnIndex, Double.NaN);
                break;
            case ColumnType.FLOAT:
                row.putFloat(columnIndex, Float.NaN);
                break;
            case ColumnType.LONG:
                row.putLong(columnIndex, Numbers.LONG_NULL);
                break;
            case ColumnType.INT:
                row.putInt(columnIndex, Numbers.INT_NULL);
                break;
            case ColumnType.IPv4:
                row.putIPv4(columnIndex, Numbers.IPv4_NULL);
                break;
            case ColumnType.SHORT:
                row.putShort(columnIndex, (short) 0);
                break;
            case ColumnType.BYTE:
                row.putByte(columnIndex, (byte) 0);
                break;
            case ColumnType.CHAR:
                row.putChar(columnIndex, (char) 0);
                break;
            case ColumnType.DATE:
                row.putDate(columnIndex, Numbers.LONG_NULL);
                break;
            case ColumnType.TIMESTAMP:
                row.putTimestamp(columnIndex, Numbers.LONG_NULL);
                break;
            case ColumnType.LONG256:
                row.putLong256(columnIndex, "");
                break;
            case ColumnType.GEOHASH:
                // every width's NULL is all ones; the row narrows it to the column's storage width
                row.putGeoHash(columnIndex, GeoHashes.NULL);
                break;
            default:
                // unsupported types are ignored
                break;
        }
    }

    public static class BadCastException extends Exception {
        public static final BadCastException INSTANCE = new BadCastException();
    }
}
