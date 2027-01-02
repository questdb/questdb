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
    private final boolean hasColumnTop;
    private final FuzzIndex index;
    private final String name;
    private final FuzzColumnType type;

    public FuzzColumn(String name, FuzzColumnType type) {
        this(name, type, null, false);
    }

    public FuzzColumn(String name, FuzzColumnType type, FuzzIndex index) {
        this(name, type, index, false);
    }

    public FuzzColumn(String name, FuzzColumnType type, FuzzIndex index, boolean hasColumnTop) {
        this.name = name;
        this.type = type;
        this.index = index;
        this.hasColumnTop = hasColumnTop;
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

    /**
     * Whether the table got the column after its first rows, so that its partitions hold a column top: no file of
     * the column in the partitions written before, and NULLs below the top of the partition it was added in. Such a
     * column is never indexed nor covered by an index, which CREATE TABLE would have to name before the column exists.
     */
    public boolean hasColumnTop() {
        return hasColumnTop;
    }

    public boolean isIndexed() {
        return index != null;
    }

    /**
     * This column after ALTER COLUMN TYPE, which keeps its index and its column top.
     */
    public FuzzColumn withType(FuzzColumnType type) {
        return new FuzzColumn(name, type, index, hasColumnTop);
    }
}
