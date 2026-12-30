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

package io.questdb.cairo.sql;

import io.questdb.cairo.TableToken;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;

public class TableReferenceOutOfDateException extends RuntimeException implements FlyweightMessageContainer {
    private static final String prefix = "cached query plan cannot be used because table schema has changed [table=";
    private final StringSink message = (StringSink) new StringSink().put(prefix);

    public static TableReferenceOutOfDateException of(CharSequence outdatedTableName) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear(prefix.length());
        ex.message.put(outdatedTableName).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException of(Utf8Sequence outdatedTableName) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear(prefix.length());
        ex.message.put(outdatedTableName).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException of(TableToken tableToken) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear(prefix.length());
        ex.message.put(tableToken.getTableName()).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException of(
            TableToken tableToken,
            int expectedTableId,
            int actualTableId,
            long expectedMetadataVersion,
            long actualMetadataVersion
    ) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear(prefix.length());
        ex.message.put(tableToken.getTableName())
                .put("', expectedTableId=").put(expectedTableId)
                .put(", actualTableId=").put(actualTableId)
                .put(", expectedMetadataVersion=").put(expectedMetadataVersion)
                .put(", actualMetadataVersion=").put(actualMetadataVersion).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException ofBindVariable(CharSequence name) {
        final TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear();
        ex.message.put("cached query plan cannot be used because bind variable type has changed [name=").put(name).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException ofExpiryPolicyChange(TableToken tableToken) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear();
        ex.message.put("cached statement cannot be used because the EXPIRE ROWS policy of the materialized view has changed [view=")
                .put(tableToken.getTableName()).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException ofOutdatedView(TableToken tableToken, long expectedTxn, long actualTxn) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        // This is to have correct stack trace in local debugging with -ea option
        ex.message.clear(prefix.length());
        ex.message.put(tableToken.getTableName())
                .put("', expectedSeqTxn=").put(expectedTxn)
                .put(", actualSeqTxn=").put(actualTxn).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException ofPartitionFormatChange(TableToken tableToken) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear();
        ex.message.put("cached query plan cannot be used because table partition format has changed [table=").put(tableToken.getTableName()).put(']');
        return ex;
    }

    /**
     * Returns the exception for a plan built on the table of id expectedTableId, whose name another table, of id
     * actualTableId, has taken since. The message gives no metadata version: nothing has read the metadata of the
     * table that took the name.
     */
    public static TableReferenceOutOfDateException ofReplacedTable(TableToken tableToken, int expectedTableId, int actualTableId) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear(prefix.length());
        ex.message.put(tableToken.getTableName())
                .put("', expectedTableId=").put(expectedTableId)
                .put(", actualTableId=").put(actualTableId).put(']');
        return ex;
    }

    public static TableReferenceOutOfDateException ofRowCountChange(TableToken tableToken) {
        TableReferenceOutOfDateException ex = new TableReferenceOutOfDateException();
        ex.message.clear();
        ex.message.put("cached query plan cannot be used because table row count has changed [table=").put(tableToken.getTableName()).put(']');
        return ex;
    }

    @Override
    public CharSequence getFlyweightMessage() {
        return message;
    }

    @Override
    public String getMessage() {
        return message.toString();
    }
}
