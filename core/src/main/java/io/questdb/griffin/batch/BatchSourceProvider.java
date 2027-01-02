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

import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * A table function source, prepared during binding, that the batch engine runs as a batch source.
 */
public interface BatchSourceProvider {

    /**
     * Describes the source for EXPLAIN; {@code arguments} holds the arguments of its call as written.
     */
    ExplainNode explain(ObjList<CharSequence> arguments);

    /**
     * Whether the record of the provider's cursor finds a value only when it is read, at a cost such as the walk of a
     * directory. A filter over the source then runs on the record, which the source reads in full only for a row that
     * passes, see {@link CursorBatchSource}.
     */
    default boolean isReadOnDemand() {
        return false;
    }

    /**
     * Returns a source of the given columns of the provider's metadata, in that order. Closing the source closes the
     * provider.
     */
    BatchSource newBatchSource(IntList columnIndexes);
}
