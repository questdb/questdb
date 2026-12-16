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

package io.questdb.test.griffin.fuzz;

import io.questdb.test.griffin.fuzz.types.FuzzColumnType;

public final class FuzzColumn {
    private final FuzzIndex index;
    private final boolean isCoveringScanKey;
    private final boolean isKeyedBySource;
    private final String name;
    private final FuzzColumnType type;

    public FuzzColumn(String name, FuzzColumnType type) {
        this(name, type, null);
    }

    public FuzzColumn(String name, FuzzColumnType type, FuzzIndex index) {
        this(name, type, index, false, false);
    }

    private FuzzColumn(String name, FuzzColumnType type, FuzzIndex index, boolean isKeyedBySource, boolean isCoveringScanKey) {
        this.name = name;
        this.type = type;
        this.index = index;
        this.isKeyedBySource = isKeyedBySource;
        this.isCoveringScanKey = isCoveringScanKey;
    }

    /**
     * This column as the key of the covering-index scan of
     * {@link FuzzSource#rowIdJoinSide}, which reads the rows of one value of it
     * through its posting index. The source keys it, see
     * {@link #asKeyedBySource}.
     */
    public FuzzColumn asCoveringScanKey() {
        return new FuzzColumn(name, type, index, true, true);
    }

    /**
     * This column as one that the WHERE of its source keys, so that a WHERE
     * over the source meets that key in the scan it reads.
     */
    public FuzzColumn asKeyedBySource() {
        return new FuzzColumn(name, type, index, true, isCoveringScanKey);
    }

    /**
     * Index descriptor for this column, or {@code null} when the column is not
     * indexed. Only SYMBOL columns ever carry one.
     */
    public FuzzIndex getIndex() {
        return index;
    }

    public String getName() {
        return name;
    }

    public FuzzColumnType getType() {
        return type;
    }

    public boolean isCoveringScanKey() {
        return isCoveringScanKey;
    }

    public boolean isIndexed() {
        return index != null;
    }

    public boolean isKeyedBySource() {
        return isKeyedBySource;
    }
}
