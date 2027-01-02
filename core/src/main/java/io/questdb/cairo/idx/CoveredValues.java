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

package io.questdb.cairo.idx;

/**
 * Where a covering index has the values of some rows of a run, see {@link CoveringRowCursor#locateValues} and
 * {@link CoveringRowCursor#locateTexts}. The addresses stay valid until the cursor moves to another key or locates the
 * texts of the same column again.
 */
public final class CoveredValues {
    /**
     * The block of the values, or the bytes that the offsets of the texts count from; 0 where the index has none, as every
     * value is NULL then.
     */
    public long address;
    /**
     * The rows that the location holds for: all for values, and as many as follow each other in memory for texts.
     */
    public int count;
    /**
     * The place of the first value of the rows in the block, in the order of the index.
     */
    public int first;
    /**
     * Whether the block compresses its values, see {@link CoveringCompressor}, rather than has them side by side.
     */
    public boolean isPacked;
    /**
     * The address of the offset of the first text in the order of the index. Behind it are those of the others, and the end
     * of the last one.
     */
    public long offsets;
    /**
     * The bytes of an offset.
     */
    public int offsetSize;
    /**
     * The bytes from the address to the end of the memory that holds the values.
     */
    public long size;
    /**
     * The bytes from the first text to the end of the last one.
     */
    public long textSize;

    void ofNulls(int count) {
        this.count = count;
        address = offsets = size = textSize = 0;
        first = offsetSize = 0;
        isPacked = false;
    }
}
