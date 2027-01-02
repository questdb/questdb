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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import org.jetbrains.annotations.Nullable;

/**
 * A predicate that reads the value of the one column of the one row of a scalar sub-query, or of two of them, once per
 * execution. It reads them as it initializes, unless a caller that takes that over opens and reads them itself, one
 * after another, before it evaluates the predicate.
 */
public interface ScalarCursorPredicate extends Function {

    default int getScalarCount() {
        return 1;
    }

    /**
     * The position of sub-query {@code index}, which errors about its rows name.
     */
    int getScalarPosition(int index);

    @Override
    default void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        for (int i = 0, n = getScalarCount(); i < n; i++) {
            try (RecordCursor cursor = openScalar(i, symbolTableSource, executionContext)) {
                if (cursor != null) {
                    final boolean hasRow = cursor.hasNext();
                    readScalarValue(i, hasRow ? cursor.getRecord() : null);
                    if (hasRow) {
                        ScalarSubQueryUtils.assertNoMoreRows(cursor, getScalarPosition(i));
                    }
                }
            }
        }
    }

    /**
     * Opens sub-query {@code index}, or returns null where the predicate inherited the values, see
     * {@link Function#offerStateTo}. The first one, 0, initializes the predicate's arguments too.
     */
    @Nullable RecordCursor openScalar(int index, SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Reads the value of sub-query {@code index} from {@code record}, its row, or null for a sub-query without rows.
     */
    void readScalarValue(int index, @Nullable Record record) throws SqlException;
}
