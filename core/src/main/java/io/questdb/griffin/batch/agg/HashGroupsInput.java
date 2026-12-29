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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.ResultInput;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * The groups of {@link HashGroups} as the input of the segment above them: a morsel is a part of the groups. The drivers of
 * {@code segment}, which find the groups, run to their end before those of the segment above start, see {@link #prepare}.
 * A consumer may keep the groups by locator, see {@link RetainedGroups}: the drivers then read the columns alone by which it
 * chooses and orders them.
 */
final class HashGroupsInput extends ResultInput implements RowRetention {
    private final HashGroups groups;
    private @Nullable RetainedGroups retained;

    /**
     * Takes {@code segment} and {@code groups}.
     */
    HashGroupsInput(DriverSegment segment, HashGroups groups) {
        super(segment);
        this.groups = groups;
    }

    @Override
    public boolean canOpenLate() {
        return true;
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Reader(driver == 0);
    }

    @Override
    public RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, Publishing publishing) {
        assert retained == null : "two consumers keep the groups by locator";
        return retained = new RetainedGroups(groups, segment, columns, earlyColumns, publishing);
    }

    @Override
    public long rowBound() {
        return groups.getSpec().getGroupBound(segment.rowBound());
    }

    @Override
    public @Nullable RowRetention rowRetention() {
        return groups.getSpec().isRetainable() ? this : null;
    }

    @Override
    public @Nullable Throwable beforeSegmentRelease(@Nullable Throwable failure) {
        return retained != null ? retained.release(failure) : failure;
    }

    @Override
    public @Nullable Throwable closeBeforeSegment(@Nullable Throwable failure) {
        return Misc.freeBestEffort(failure, retained);
    }

    @Override
    public @Nullable Throwable closeResult(@Nullable Throwable failure) {
        return Misc.freeBestEffort(failure, groups);
    }

    @Override
    public int finishPrepare() {
        groups.noteWay(this);
        return groups.getPartCount();
    }

    @Override
    public void openResult(BatchOpen opened) throws SqlException {
        groups.open(opened, segment, segment.getActiveDriverCount(), segment.retainsNativePages(), segment.rowBound(), segment.hasHandedInput());
    }

    @Override
    public boolean prepareSegment(SegmentPreparation.Host host) {
        return groups.needsInput();
    }

    @Override
    public @Nullable Throwable releaseResult(@Nullable Throwable failure) {
        return groups.release(failure);
    }

    @Override
    public PipelineSink sink() {
        return groups;
    }

    /**
     * The source of one driver, which hands on the groups of the part it claimed last.
     */
    private final class Reader extends ResultInput.Reader {
        // no batch refers to the memory of the groups
        private final boolean hasCopies;
        private final HashGroupsReader reader;
        private boolean isOfRetained;
        // the groups of the part that the batches before the next one had
        private long rowLo;

        private Reader(boolean isKept) {
            super(groups.getSpec().getMetadata().getColumnCount());
            this.reader = new HashGroupsReader(groups, isKept);
            this.hasCopies = !groups.getSpec().hasReadVarSizeColumns();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return reader.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return reader.newSymbolTable(columnIndex);
        }

        @Override
        public void beginPart(int part) {
            reader.begin(part);
            rowLo = 0;
        }

        @Override
        public void openReader(BatchOpen open) {
            if (retained != null && !isOfRetained) {
                reader.setColumns(retained.getEarlyColumns());
                isOfRetained = true;
            }
            reader.open(segment);
        }

        @Override
        public boolean readNext(BatchView output) {
            final boolean hasMore = reader.next(output);
            if (retained != null) {
                output.setRowIds(Rows.toRowID(getPart() + 1, rowLo), -1).mapIdentity(0);
                rowLo += output.getRowCount();
            } else if (!hasMore && hasCopies) {
                // no one reads the part again
                groups.freePart(getPart());
            }
            return hasMore;
        }

        @Override
        public @Nullable Throwable releaseReader(@Nullable Throwable failure) {
            return reader.release(failure);
        }
    }
}
