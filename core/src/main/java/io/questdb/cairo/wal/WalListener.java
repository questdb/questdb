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

package io.questdb.cairo.wal;

import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableToken;

public interface WalListener {

    void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn);

    void nonDataTxnCommitted(TableToken tableToken, long txn, long timestamp);

    void segmentClosed(final TableToken tableToken, long txn, int walId, int segmentId);

    /**
     * Supplies the immutable partition layout; CREATE can notify before registering the table name.
     *
     * @param timestampType designated timestamp type, or {@link io.questdb.cairo.ColumnType#UNDEFINED} when absent
     */
    void tableCreated(TableToken tableToken, long timestamp, int partitionBy, int timestampType);

    void tableDropped(TableToken tableToken, long txn, long timestamp);

    void tableRenamed(TableToken tableToken, long txn, long timestamp, TableToken oldTableToken);

    /**
     * Called by the WAL apply job right after it suspended a table whose transactions it could not
     * apply, with the tag and message the table is suspended with. A suspension an operator asks
     * for, such as {@code ALTER TABLE SUSPEND WAL}, does not call it.
     */
    default void tableSuspendedOnApplyFailure(TableToken tableToken, ErrorTag errorTag, CharSequence errorMessage) {
    }

    void walClosed(TableToken tableToken, long txn, int walId);
}
