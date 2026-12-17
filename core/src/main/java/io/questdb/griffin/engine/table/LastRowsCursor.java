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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.std.DirectLongList;

/**
 * A cursor over the last rows of a scan, which a negative LIMIT over a join reads as the master of the join, see
 * {@link MasterSuffixRows}. The LIMIT has it go on to older rows, and then return to the rows the LIMIT keeps.
 */
interface LastRowsCursor extends RecordCursor {
    /**
     * The row {@link #hasNext()} returned last.
     */
    long getRowId();

    /**
     * False when the cursor knows that the scan holds no row before the ones it returned.
     */
    boolean hasOlderRows();

    /**
     * False when the scan holds no row in this execution. Reads the last rows of the scan as the join's first read
     * would, which the join then reads from where this read left them, and leaves {@link #isRead()} to the join.
     */
    boolean hasRows();

    /**
     * True when the cursor counted the rows UNNEST returns above the scan for each master row, see
     * {@link AsyncFilterFanOut}, and stopped once they reached its row limit, leaving any older rows unread while
     * {@link #hasOlderRows()} says there are none.
     */
    boolean isFanOutCountReached();

    /**
     * True while the cursor serves an execution that reads the last rows of the scan.
     */
    boolean isOpen();

    /**
     * True once the join read the cursor.
     */
    boolean isRead();

    /**
     * Sets the rows the cursor returns from its next {@link #toTop()} to rows before the ones it returned. Returns
     * false, changing nothing, when there are none.
     */
    boolean readOlderRows();

    /**
     * Sets the rows the cursor returns from its next {@link #toTop()} to the listed rows, which the list holds newest
     * first and keeps until the cursor closes, and stops reading older rows.
     */
    void readRows(DirectLongList rowIds);
}
