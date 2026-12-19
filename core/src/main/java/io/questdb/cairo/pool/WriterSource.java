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

package io.questdb.cairo.pool;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public interface WriterSource {
    /**
     * Returns whether multi-batch statements such as {@code INSERT INTO ... SELECT} may commit
     * intermediate batches on writers obtained from this source. Explicit transactions return
     * {@code false} so a later {@code ROLLBACK} still rolls back the whole statement.
     */
    default boolean allowsIntermediateCommits() {
        return true;
    }

    TableWriterAPI getTableWriterAPI(TableToken tableToken, @NotNull String lockReason);

    TableWriterAPI getTableWriterAPI(CharSequence tableName, @NotNull String lockReason);

    /**
     * Releases a writer obtained from {@link #getTableWriterAPI} when it cannot be used
     * (for example, because a cached insert plan is out of date). Implementations that return
     * a writer parked in an active transaction must leave the parked writer open.
     */
    default void releaseWriter(@Nullable TableWriterAPI writer) {
        Misc.free(writer);
    }
}
