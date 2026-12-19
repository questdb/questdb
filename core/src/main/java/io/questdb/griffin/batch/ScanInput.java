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
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The scan of a table that the drivers of a segment read, each through a reader of its own that claims the scan's
 * morsels, see {@link MorselScan#newReader}. The input owns the scan.
 */
final class ScanInput implements SegmentInput {
    private final int batchRowCount;
    private final CairoConfiguration configuration;
    private final @Nullable ObjList<BatchLatestPredicate> predicates;
    private final MorselScan scan;

    /**
     * {@code predicates}: the candidate predicate of a latest read for each driver, which the driver's reader owns, or
     * null.
     */
    ScanInput(CairoConfiguration configuration, MorselScan scan, @Nullable ObjList<BatchLatestPredicate> predicates, int batchRowCount) {
        this.configuration = configuration;
        this.scan = scan;
        this.predicates = predicates;
        this.batchRowCount = batchRowCount;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (scan.waitsAtOpen()) {
            open.await(resumed -> scan.open(resumed.getExecutionContext()));
        } else {
            scan.open(open.getExecutionContext());
        }
    }

    @Override
    public long calculateSize() {
        return scan.calculateSize();
    }

    @Override
    public void close() {
        Misc.free(scan);
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return scan.newReader(configuration, batchRowCount, predicates != null ? predicates.getQuick(driver) : null);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            scan.release();
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    @Override
    public long reportedSize() {
        return scan.reportedSize();
    }

    @Override
    public void stop() {
    }
}
