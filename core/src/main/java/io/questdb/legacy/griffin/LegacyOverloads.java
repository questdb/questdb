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


package io.questdb.legacy.griffin;

import io.questdb.std.Numbers;

import static io.questdb.cairo.ColumnType.*;

/**
 * Master's overload distances, which the legacy {@link FunctionParser} resolves overloads by. The shared
 * {@link io.questdb.cairo.ColumnType#overloadDistance} widens integers to LONG256 and no longer narrows LONG256 to
 * LONG, conversions the new planner's resolver inserts and the legacy parser does not.
 */
final class LegacyOverloads {
    private static final short OVERLOAD_PRIORITY_N = (short) Math.pow(2.0, Numbers.msb(NULL) + 1.0);
    private static final int[] OVERLOAD_PRIORITY_MATRIX = new int[OVERLOAD_PRIORITY_N * OVERLOAD_PRIORITY_N];

    private LegacyOverloads() {
    }

    static int overloadDistance(short from, short to) {
        final int fromTag = tagOf(from);
        final int toTag = tagOf(to);
        assert toTag > UNDEFINED : "Undefined not supported in overloads";
        return OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * fromTag + toTag];
    }

    // Lists the types fromTag converts to, nearest first. Master listed its rows by position, which a type tag
    // added after it would shift onto the wrong types; naming each row's tag keeps every row on its type.
    private static void priority(short fromTag, short... toTags) {
        for (int i = 0; i < toTags.length; i++) {
            final int index = OVERLOAD_PRIORITY_N * fromTag + toTags[i];
            if (OVERLOAD_PRIORITY_MATRIX[index] == OVERLOAD_NONE) {
                OVERLOAD_PRIORITY_MATRIX[index] = i;
            }
        }
    }

    static {
        // A type converts to no other type unless its row below lists it. Tags master left unused, and any tag
        // added after master, keep that empty row.
        for (short fromTag = UNDEFINED; fromTag < NULL; fromTag++) {
            for (short toTag = BOOLEAN; toTag <= NULL; toTag++) {
                OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * fromTag + toTag] = OVERLOAD_NONE;
            }
        }
        priority(UNDEFINED, DOUBLE, FLOAT, STRING, VARCHAR, LONG, TIMESTAMP, DATE, INT, CHAR, SHORT, BYTE, BOOLEAN);
        priority(BOOLEAN, BOOLEAN);
        priority(BYTE, BYTE, SHORT, INT, LONG, FLOAT, DOUBLE, DECIMAL);
        priority(SHORT, SHORT, INT, LONG, FLOAT, DOUBLE, CHAR, DECIMAL);
        priority(CHAR, CHAR, STRING, VARCHAR, SHORT, INT, LONG, FLOAT, DOUBLE);
        priority(INT, INT, LONG, FLOAT, DOUBLE, TIMESTAMP, DATE, DECIMAL);
        priority(LONG, LONG, DOUBLE, TIMESTAMP, DATE, DECIMAL);
        priority(DATE, DATE, TIMESTAMP, LONG, DOUBLE);
        priority(TIMESTAMP, TIMESTAMP, LONG, DATE, DOUBLE);
        priority(FLOAT, FLOAT, DOUBLE);
        priority(DOUBLE, DOUBLE);
        priority(STRING, STRING, VARCHAR, CHAR, DOUBLE, LONG, INT, FLOAT, SHORT, BYTE, TIMESTAMP, DATE, SYMBOL, IPv4);
        priority(SYMBOL, SYMBOL, STRING, VARCHAR, CHAR, INT, TIMESTAMP);
        priority(LONG256, LONG256, LONG);
        priority(GEOBYTE, GEOBYTE, GEOSHORT, GEOINT, GEOLONG, GEOHASH);
        priority(GEOSHORT, GEOSHORT, GEOINT, GEOLONG, GEOHASH);
        priority(GEOINT, GEOINT, GEOLONG, GEOHASH);
        priority(GEOLONG, GEOLONG, GEOHASH);
        priority(BINARY, BINARY);
        priority(UUID, UUID, STRING);
        priority(CURSOR, CURSOR);
        priority(LONG128, LONG128);
        priority(IPv4, IPv4, STRING, VARCHAR);
        priority(VARCHAR, VARCHAR, STRING, CHAR, DOUBLE, LONG, INT, FLOAT, SHORT, BYTE, TIMESTAMP, DATE, SYMBOL, IPv4);
        priority(ARRAY, ARRAY);
        priority(DECIMAL8, DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256, DECIMAL);
        priority(DECIMAL16, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256, DECIMAL);
        priority(DECIMAL32, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256, DECIMAL);
        priority(DECIMAL64, DECIMAL64, DECIMAL128, DECIMAL256, DECIMAL);
        priority(DECIMAL128, DECIMAL128, DECIMAL256, DECIMAL);
        priority(DECIMAL256, DECIMAL256, DECIMAL);
        priority(INTERVAL, INTERVAL, STRING);
        priority(VARCHAR_SLICE, VARCHAR, STRING, CHAR, DOUBLE, LONG, INT, FLOAT, SHORT, BYTE, TIMESTAMP, DATE, SYMBOL, IPv4);
        // NULL keeps the zero row: a NULL argument matches any type at no distance, as in master, whose
        // priority row for NULL its fill loop never reached.
        // When null used as func arg, default to string as function factory arg to avoid weird behaviour
        OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * NULL + STRING] = OVERLOAD_FULL;
        // Do the same for symbol -> avoids weird null behaviour
        OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * NULL + SYMBOL] = OVERLOAD_FULL;
        // A NULL literal is a scalar, never a cursor (scalar sub-query). Without this a bare
        // `null` matches a CURSOR argument at distance 0, so `col <= null` (i.e. not(col > null))
        // binds to a `>(?C)` cursor-comparison factory and blows up calling getRecordCursorFactory()
        // on the NULL constant. Force no overload so scalar null-comparison factories are used.
        OVERLOAD_PRIORITY_MATRIX[OVERLOAD_PRIORITY_N * NULL + CURSOR] = OVERLOAD_NONE;
    }
}
