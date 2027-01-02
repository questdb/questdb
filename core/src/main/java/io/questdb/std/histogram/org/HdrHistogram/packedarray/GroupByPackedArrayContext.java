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

package io.questdb.std.histogram.org.HdrHistogram.packedarray;

import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByLongArray;

/**
 * Physical words of the packed HDR radix tree, kept in the query's group-by arena.
 */
final class GroupByPackedArrayContext extends PackedArrayContext {
    private final GroupByLongArray words;

    GroupByPackedArrayContext(int virtualLength, int initialPhysicalLength, GroupByAllocator allocator) {
        super(virtualLength, initialPhysicalLength, false);
        words = new GroupByLongArray(allocator, getPhysicalLength());
        init(virtualLength);
    }

    @Override
    void clearContents() {
        words.clear(0, words.length());
        init(getVirtualLength());
    }

    @Override
    long getAtLongIndex(int index) {
        return words.get(index);
    }

    @Override
    void lazySetAtLongIndex(int index, long value) {
        words.set(index, value);
    }

    @Override
    int length() {
        return words.length();
    }

    void release() {
        words.release();
    }

    @Override
    void resizeArray(int newLength) {
        words.resize(newLength);
    }

    @Override
    String unpackedToString() {
        final StringBuilder value = new StringBuilder("[");
        for (int i = 0; i < words.length(); i++) {
            if (i > 0) {
                value.append(", ");
            }
            value.append(words.get(i));
        }
        return value.append(']').toString();
    }
}
