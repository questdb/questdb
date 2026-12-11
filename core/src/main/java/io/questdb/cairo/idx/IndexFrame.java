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

public class IndexFrame {
    // Sentinel for an unfiltered scan of the entire page frame (e.g. WHERE sym = NULL on a
    // partition where the column is absent or wholly below columnTop). Long.MAX_VALUE keeps
    // SampleByFirstLast's output-buffer and period-refill loops active until the frame ends.
    public static final IndexFrame ALL_MATCH = new IndexFrame().of(0, Long.MAX_VALUE);
    public static final IndexFrame NULL_INSTANCE = new IndexFrame();
    private long address;
    private long size;

    public long getAddress() {
        return address;
    }

    public long getSize() {
        return size;
    }

    public IndexFrame of(long address, long size) {
        this.address = address;
        this.size = size;
        return this;
    }
}
