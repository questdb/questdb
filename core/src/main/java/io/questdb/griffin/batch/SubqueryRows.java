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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/** The results a scalar comparison or IN predicate reads from its already-open cursor argument. */
abstract class SubqueryRows {
    static SubqueryRows of(RecordCursor cursor, int type) {
        final ResultBatch batch = ResultBatch.of(cursor);
        if (batch != null) {
            return batch;
        }
        // An extension Function owns its factory and can supply a row cursor. Consume only the requested row
        // and getter. In particular the second row of a scalar sub-query establishes cardinality without a read.
        final Record.CharSequenceFunction text = switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING -> Record.GET_STR;
            case ColumnType.SYMBOL -> Record.GET_SYM;
            case ColumnType.VARCHAR -> Record.GET_VARCHAR;
            default -> null;
        };
        return new SubqueryRows() {
            private final StringSink sink = text == Record.GET_VARCHAR ? new StringSink() : null;
            private boolean ready;

            @Override
            boolean ensureRows() {
                if (!ready) {
                    ready = cursor.hasNext();
                }
                return ready;
            }

            @Override
            Record nextRow() {
                assert ready;
                final Record record = cursor.getRecord();
                ready = false;
                return record;
            }

            @Override
            @Nullable CharSequence nextText(TextOperands.Column column) {
                assert ready && text != null;
                final CharSequence value = text.get(cursor.getRecord(), 0, sink);
                ready = false;
                return value;
            }
        };
    }

    abstract boolean ensureRows();

    abstract Record nextRow();

    abstract @Nullable CharSequence nextText(TextOperands.Column column);
}
