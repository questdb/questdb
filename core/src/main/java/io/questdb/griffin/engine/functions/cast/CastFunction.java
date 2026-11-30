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

package io.questdb.griffin.engine.functions.cast;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.UnaryFunction;

public interface CastFunction extends UnaryFunction {
    @Override
    default int getComplexity() {
        final int argTag = ColumnType.tagOf(getArg().getType());
        final int resTag = ColumnType.tagOf(getType());
        // String parsing (STRING/VARCHAR -> *) and variable-length formatting/allocation (* -> STRING/VARCHAR/BINARY/ARRAY,
        // excluding O(1) SYMBOL -> STRING/VARCHAR lookups) do per-row parsing or sink writes, unlike fixed-width casts.
        final boolean isVarLenParseOrFormat =
                argTag == ColumnType.STRING
                        || argTag == ColumnType.VARCHAR
                        || resTag == ColumnType.BINARY
                        || ColumnType.isArray(resTag)
                        || ((resTag == ColumnType.STRING || resTag == ColumnType.VARCHAR)
                        && argTag != ColumnType.SYMBOL);
        final int own = isVarLenParseOrFormat ? COMPLEXITY_STRING_OP : COMPLEXITY_CAST;
        return Function.addComplexity(own, getArg().getComplexity());
    }
}
