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

import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import org.jetbrains.annotations.Nullable;

/**
 * A row mapping a view writes, see {@link BatchView#getIntList}. A view that publishes takes it from its pool, whose
 * allocation owns it, so a batch whose columns map their rows through it holds that owner; a view that owns its buffers
 * owns its mappings as well, which then have no allocation.
 */
public final class BatchMapping extends DirectIntList {
    final @Nullable BufferPool.MappingAllocation allocation;

    BatchMapping(long capacity, @Nullable BufferPool.MappingAllocation allocation) {
        super(capacity, MemoryTag.NATIVE_DEFAULT, true);
        this.allocation = allocation;
    }
}
