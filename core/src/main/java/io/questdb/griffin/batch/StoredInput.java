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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

/**
 * The input of a segment that reads {@link StoredRows}: a morsel is a part of the rows, whose chunks the driver that claims
 * it reads in place.
 */
public final class StoredInput extends SharedInput<StoredRows> {
    private int nextPart;

    /**
     * The columns at {@code columnIndexes} of {@code rows}, rows of {@code metadata}.
     */
    public StoredInput(StoredRows rows, RecordMetadata metadata, IntList columnIndexes) {
        super(rows, metadata, columnIndexes);
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        nextPart = 0;
        super.beginOpen(open);
    }

    @Override
    public boolean canOverlap() {
        return rows.hasDrivers();
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new PartReader();
    }

    /**
     * Completes the rows. The consumer reads the rows of a single part itself.
     */
    @Override
    public int prepare(int phase, SegmentPreparation.Host host) {
        complete();
        if (rows.getPartCount() == 0) {
            return phase + 1;
        }
        if (rows.getPartCount() == 1 || host.getActiveDriverCount() == 1) {
            host.useOwner();
        }
        return phase;
    }

    /**
     * The source of one driver, whose morsel is the part it claimed last.
     */
    private final class PartReader extends Reader {
        // the chunks of the part that are left
        private int chunk;
        private int chunkEnd;

        @Override
        public boolean canClaimAtOnce(int phase) {
            return true;
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            if (nextPart == rows.getPartCount()) {
                return false;
            }
            chunk = nextPart == 0 ? 0 : rows.getPartEnd(nextPart - 1);
            chunkEnd = rows.getPartEnd(nextPart++);
            return true;
        }

        @Override
        public @Nullable BatchView next() {
            return chunk < chunkEnd ? viewOf(rows.getChunk(chunk++)) : null;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            chunk = chunkEnd = 0;
            return super.release(failure);
        }
    }
}
