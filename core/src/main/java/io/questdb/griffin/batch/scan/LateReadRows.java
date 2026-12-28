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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.SqlExecutionContext;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a scan whose columns an execution may read late, see {@link LateColumns}. The first operator over the scan
 * opens and releases them.
 */
public final class LateReadRows {
    // null where the scan keeps no rows; it owns them
    private final @Nullable RetainedRows rows;
    private boolean isLate;

    LateReadRows(@Nullable RetainedRows rows) {
        this.rows = rows;
    }

    /**
     * Whether the open execution reads the columns late. One that reads mapped pages alone has them where they are.
     */
    public boolean isLate() {
        return isLate;
    }

    /**
     * What one thread reads the columns with, or null where no execution reads them late. {@code memory}: that of the native
     * fetch and its descriptions, or null.
     */
    @Nullable RowFetch newFetch(@Nullable ExecutionMemory memory) {
        return rows != null ? rows.newFetch(false, memory) : null;
    }

    /**
     * Binds an execution whose scan is open.
     */
    public void open(SqlExecutionContext executionContext) {
        if (rows != null) {
            rows.open(executionContext);
            isLate = !rows.isRepublishCheap();
        }
    }

    public void readEvidence(ExchangeEvidence sink) {
        if (rows != null) {
            rows.readEvidence(sink);
        }
    }

    public @Nullable Throwable release(@Nullable Throwable failure) {
        isLate = false;
        return rows != null ? rows.release(failure) : failure;
    }
}
