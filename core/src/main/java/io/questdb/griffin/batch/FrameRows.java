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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The full frames of a table, in the order of their rows, which an access reads by range through a reader of its own:
 * {@link #RANGE_ROW_COUNT} rows of a native frame, whose pages the range maps and batches can reference, or a whole
 * Parquet frame, which the reader decodes once into storage it decodes the next frame into.
 */
abstract class FrameRows extends RowAccess.Rows {
    private static final int RANGE_ROW_COUNT = BatchRuntime.BATCH_ROW_COUNT;
    // the row after the last of each frame
    final DirectLongList ends = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    // the scan of the table, which the subclass owns
    final TableScan scan;
    private final CairoConfiguration configuration;

    FrameRows(CairoConfiguration configuration, TableScan scan) {
        this.configuration = configuration;
        this.scan = scan;
    }

    @Override
    long getRowCount() {
        final long frameCount = ends.size();
        return frameCount == 0 ? 0 : ends.get(frameCount - 1);
    }

    @Override
    RowAccess newAccess() {
        return new Access(this);
    }

    /**
     * The address cache of the frames of the open execution, which the readers read the frames through.
     */
    abstract PageFrameAddressCache addressCache();

    /**
     * Makes {@code frame} readable before a reader reads it.
     */
    abstract void prepareFrame(int frame);

    /**
     * One reader's access to the frames, which reads them through a reader of the address cache of the open execution,
     * made again for an execution whose frames have another.
     */
    private static final class Access implements RowAccess {
        private final SharedOpen.Hold<BatchOpen> hold;
        private final FrameRows rows;
        private boolean canReference;
        // the address cache the reader reads the frames through
        private @Nullable PageFrameAddressCache frames;
        private long physicalLo;
        private long rangeHi;
        private long rangeLo;
        private @Nullable MorselSource reader;

        private Access(FrameRows rows) {
            this.rows = rows;
            this.hold = rows.newHold();
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            hold.attach(open);
            physicalLo = rangeLo = rangeHi = 0;
            final PageFrameAddressCache cache = rows.addressCache();
            if (cache != frames) {
                reader = Misc.free(reader);
                frames = null;
                reader = new MorselSource(rows.configuration, rows.scan, BatchRuntime.BATCH_ROW_COUNT, null, cache);
                frames = cache;
            }
            reader.beginOpen(open);
        }

        @Override
        public boolean canReference() {
            return canReference;
        }

        @Override
        public void checkEnd() {
            rows.checkEnd();
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, reader);
            reader = null;
            frames = null;
            CairoException.rethrowCleanupFailure(rows.unhold(failure));
        }

        @Override
        public boolean extend() {
            return rows.extend();
        }

        @Override
        public long getPhysicalLo() {
            return physicalLo;
        }

        @Override
        public long getRangeHi() {
            return rangeHi;
        }

        @Override
        public long getRangeLo() {
            return rangeLo;
        }

        @Override
        public long getRowCount() {
            return rows.getRowCount();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return reader.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNullRow() {
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return rows.scan.newSymbolTable(columnIndex);
        }

        @Override
        public BatchView position(long row) {
            final DirectLongList ends = rows.ends;
            long index = ends.binarySearch(row + 1, Vect.BIN_SEARCH_SCAN_UP);
            if (index < 0) {
                index = -index - 1;
            }
            final int frame = (int) index;
            rows.prepareFrame(frame);
            final long frameLo = frame > 0 ? ends.get(frame - 1L) : 0;
            final long frameHi = ends.get(frame);
            final boolean isNative = frames.getFrameFormat(frame) == PartitionFormat.NATIVE;
            final int lo;
            final long hi;
            if (isNative) {
                final int offset = (int) (row - frameLo);
                lo = offset - offset % RANGE_ROW_COUNT;
                hi = Math.min(frameLo + lo + RANGE_ROW_COUNT, frameHi);
            } else {
                // a Parquet frame decodes once, whole: a range of it would decode its pages again for every range
                lo = 0;
                hi = frameHi;
            }
            final BatchView view = reader.viewFrame(frame, lo, (int) (hi - frameLo));
            physicalLo = frameLo;
            rangeLo = frameLo + lo;
            rangeHi = hi;
            canReference = isNative;
            return view;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (!hold.isAttached()) {
                return failure;
            }
            if (reader != null) {
                failure = reader.release(failure);
            }
            return hold.detach(failure);
        }
    }
}
