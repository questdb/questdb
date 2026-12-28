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

/**
 * The rows of the next read under a memory limit, so that a batch takes at most its share of the query's memory however
 * wide the rows are that the stages write for it, and however many batches they make of the rows of one read. The width
 * comes from what they wrote for the rows of the last read.
 */
final class ReadSizes {
    // what the stages wrote for the rows of the read
    private long bytes;
    // the most of it at once
    private long peakBytes;
    private long rows;

    /**
     * The stages wrote {@code written} bytes for the read.
     */
    void add(long written) {
        bytes += written;
        peakBytes = Math.max(peakBytes, written);
    }

    /**
     * The next writes are for a read of {@code rows} rows.
     */
    void begin(long rows) {
        this.rows = rows;
        bytes = 0;
        peakBytes = 0;
    }

    /**
     * The rows that fit {@code byteLimit} at the width of those of the read: the largest output of a read is to fit while
     * each does, as the stages then split what they make of a read into batches that fit, and all of them together once one
     * does not.
     */
    int getRows(long byteLimit) {
        final long readBytes = peakBytes <= byteLimit ? peakBytes : bytes;
        return DriverSegment.batchRows(byteLimit, (readBytes + rows - 1) / rows);
    }

    /**
     * Whether a read tells the width of a row.
     */
    boolean hasRead() {
        return rows > 0;
    }
}
