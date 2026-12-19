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

import io.questdb.PropertyKey;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.std.Hash;
import io.questdb.std.Rnd;
import io.questdb.test.cairo.Overrides;
import org.jetbrains.annotations.Nullable;

/**
 * How the batch scans of a fuzz run read the native partitions of its tables: through mapped pages or with explicit
 * reads of the column files, and, for explicit reads, the threads of the file read pool, whether the files open past
 * the page cache, and the most bytes a window budget takes, see
 * {@link io.questdb.cairo.CairoConfiguration#getBatchReadWindowByteLimit()}.
 * <p>
 * A window of the default budget reads a whole morsel of the fuzz tables, whose partitions hold tens of rows, so most
 * runs that read explicitly cap the budget far below that. A morsel that reads a column of variable size then takes
 * several windows, each stopped at the byte cap of its data: the windows carry the blocks at their boundaries, read
 * ahead of the one the driver serves, and drop the reads queued for a window a LIMIT leaves unread. A morsel of columns
 * of fixed size still takes one window, as a window holds a batch of rows at least, more than the morsels hold.
 * <p>
 * A run also picks how its filtered scans read the columns of their filter first and the others of the rows the
 * filter keeps after it: in the windows whose payload the filter thins, as the scans decide by default, or in every
 * window, see {@link io.questdb.cairo.CairoConfiguration#getBatchReadLateFractionLimit()}; and whether those reads
 * span the gaps between rows up to the default gap or read each row apart.
 * <p>
 * A run also picks how the row stores of hash builds and of the latest rows of joins keep the rows of the scans they
 * read: pinning the windows of the rows up to their shares of the query's limit, which the fuzz queries run without, or
 * keeping every row of a window by locator from its first append, which the publishes then read back, see
 * {@link io.questdb.griffin.batch.BatchTestHooks#setPinShare}.
 * <p>
 * The seed picks every setting without drawing from it, as it picks the hash join build mode, so a seed replays the
 * same tables and queries whatever it picks: the draws come from a generator of its own, seeded from the run's.
 */
public record ExplicitReadSettings(boolean isExplicitRead, int readWorkerCount, boolean isDirectIo, long windowByteLimit, double lateFractionLimit,
                                   long lateGapBytes, boolean isPinning) {
    // the default fraction of the scans, and none, which reads every window late
    private static final double[] LATE_FRACTION_LIMITS = {0.5, Double.POSITIVE_INFINITY};
    // the default gap, and none: a read for each row
    private static final long[] LATE_GAP_BYTES = {16_384, 0};
    // 0 reads on the driver, 1 orders every read behind the one before, 4 is the default
    private static final int[] READ_WORKER_COUNTS = {0, 1, 4};
    // 0 leaves the budget to the query's share; the others leave the data of a window a few kilobytes, a few hundred
    // bytes or a few dozen
    private static final long[] WINDOW_BYTE_LIMITS = {0, 4_096, 512, 64};

    /**
     * The settings the state of {@code rnd} picks; {@code pinnedReadMode}, when not null, is the read mode the run keeps,
     * as {@code -Dquestdb.test.batch.read.mode} names it.
     */
    public static ExplicitReadSettings of(Rnd rnd, @Nullable String pinnedReadMode) {
        // the state of a generator seeded from the clock moments ago differs from that of the run before in a few low
        // bits, which its next draws do not spread yet, so the picks draw from the state hashed
        final Rnd picks = new Rnd(Hash.hashLong64(rnd.getSeed0()), Hash.hashLong64(rnd.getSeed1()));
        final boolean isPickedExplicit = picks.nextBoolean();
        return new ExplicitReadSettings(
                pinnedReadMode != null ? ColumnReadMode.of(pinnedReadMode) == ColumnReadMode.IO : isPickedExplicit,
                READ_WORKER_COUNTS[picks.nextInt(READ_WORKER_COUNTS.length)],
                picks.nextBoolean(),
                WINDOW_BYTE_LIMITS[picks.nextInt(WINDOW_BYTE_LIMITS.length)],
                LATE_FRACTION_LIMITS[picks.nextInt(LATE_FRACTION_LIMITS.length)],
                LATE_GAP_BYTES[picks.nextInt(LATE_GAP_BYTES.length)],
                picks.nextBoolean()
        );
    }

    /**
     * Sets how the row stores of the engine's hash builds and latest rows keep the rows of a scan: pinning their windows
     * within their shares, or by locator, see {@link #isPinning()}.
     */
    public void apply(BatchTestHooks hooks) {
        hooks.setPinShare(isExplicitRead && !isPinning ? 0 : -1);
    }

    /**
     * Sets the run's configuration; the file read pool takes its worker count as the engine opens it.
     */
    public void apply(Overrides overrides) {
        overrides.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isExplicitRead ? "io" : "mmap");
        if (isExplicitRead) {
            overrides.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, readWorkerCount);
            overrides.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, isDirectIo);
            overrides.setBatchReadWindowByteLimit(windowByteLimit);
            overrides.setBatchReadLateFractionLimit(lateFractionLimit);
            overrides.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_GAP_BYTES, lateGapBytes);
        }
    }
}
