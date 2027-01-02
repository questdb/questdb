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

package io.questdb.griffin.batch.plan;

import org.jetbrains.annotations.Nullable;

/**
 * How a stage of a plan runs, which the rule that decides it returns, and which its lowering and its EXPLAIN both read:
 * the drivers it runs on, and what EXPLAIN notes of that choice, or null: why a stage runs on one driver where the
 * context offers several, see {@link Parallelism#serial}, or how the drivers of a parallel stage share its work.
 */
public record StageChoice(int workers, @Nullable String note) {
    public static final StageChoice SERIAL = new StageChoice(1, null);

    public boolean isParallel() {
        return workers > 1;
    }
}
