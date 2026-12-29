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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.csv.CsvNativeDecoder;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * {@code read_csv(path, delimiter, hasHeader, schemaSpec)} table function with
 * explicit delimiter, header flag, and column schema specification (for example
 * {@code 'WatchID LONG, EventTime TIMESTAMP, URL VARCHAR'}).
 */
public class ReadCsvWithSchemaFunctionFactory extends ReadCsvFunctionFactory {
    @Override
    public String getSignature() {
        return "read_csv(ssts)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPos,
            CairoConfiguration configuration,
            SqlExecutionContext context
    ) throws SqlException {
        final int delimiter = parseDelimiterArg(args.getQuick(1), argPos.getQuick(1));
        final boolean hasHeader;
        try {
            hasHeader = args.getQuick(2).getBool(null);
        } catch (CairoException e) {
            throw SqlException.$(argPos.getQuick(2), e.getFlyweightMessage());
        }
        final CharSequence schemaSpec;
        try {
            schemaSpec = args.getQuick(3).getStrA(null);
        } catch (CairoException e) {
            throw SqlException.$(argPos.getQuick(3), e.getFlyweightMessage());
        }
        if (Chars.isBlank(schemaSpec)) {
            throw SqlException.$(argPos.getQuick(3), "csv schema specification cannot be empty");
        }
        return createCursorFunction(
                args,
                argPos,
                configuration,
                delimiter,
                hasHeader ? CsvNativeDecoder.EXPLICIT_HEADER_TRUE : CsvNativeDecoder.EXPLICIT_HEADER_FALSE,
                schemaSpec,
                argPos.getQuick(3)
        );
    }
}
