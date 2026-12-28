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

package io.questdb.griffin.batch.scan;

import io.questdb.std.LongList;

/**
 * Estimates the bytes the reads of a payload window ask for, see {@link IoMorselSource}, for rows a late filter keeps
 * of a window, which it adds in the order of the scan. A row takes the same bytes of each file of the payload columns:
 * the width of a column of fixed size; the aux entry of a column of variable size, and the bytes a row of its data
 * took on average. The rows whose bytes lie at most the gap apart in a file share one read of the aligned blocks
 * around them, as an {@link io.questdb.cairo.read.ExtentPlan} plans the reads. The files are held from the widest on,
 * whose reads part at the shortest runs of rows between two rows: a row closes the open reads of the widest files
 * alone, which makes a row of a dense selection cost the same whatever the number of files.
 */
final class PayloadExtents {
    // the first row of the open read of each file, which the next rows may extend
    private final LongList extentRows = new LongList();
    // the most rows between two rows for them to share a read of each file
    private final LongList gapRows = new LongList();
    private final LongList widths = new LongList();
    private long alignment;
    // the aligned bytes of the reads that no later row extends
    private long closedBytes;
    // whether a row was added since of
    private boolean hasRows;
    private long lastRow;

    /**
     * Adds {@code row} of the window, after the rows added before it in the order of the scan.
     */
    void add(long row) {
        if (!hasRows) {
            extentRows.setAll(widths.size(), row);
        } else {
            final long rowsBetween = Math.abs(row - lastRow) - 1;
            for (int i = 0, n = widths.size(); i < n && gapRows.getQuick(i) < rowsBetween; i++) {
                closedBytes += alignedBytes(i, extentRows.getQuick(i), lastRow);
                extentRows.setQuick(i, row);
            }
        }
        lastRow = row;
        hasRows = true;
    }

    /**
     * The aligned bytes the reads of the rows added since {@link #of} ask for.
     */
    long getBytes() {
        long bytes = closedBytes;
        if (hasRows) {
            for (int i = 0, n = widths.size(); i < n; i++) {
                bytes += alignedBytes(i, extentRows.getQuick(i), lastRow);
            }
        }
        return bytes;
    }

    /**
     * The aligned bytes the reads of every row of a window of {@code windowRows} rows ask for.
     */
    long getWindowBytes(long windowRows) {
        long bytes = 0;
        for (int i = 0, n = widths.size(); i < n; i++) {
            bytes += alignedBytes(i, 0, windowRows - 1);
        }
        return bytes;
    }

    /**
     * Begins the estimate of the files of payload columns of which a row takes {@code widths} bytes, read at offsets
     * and lengths aligned to {@code alignment}, whose rows share a read when at most {@code gapBytes} lie between them.
     */
    void of(LongList widths, long alignment, long gapBytes) {
        this.widths.clear();
        this.widths.add(widths);
        this.widths.sort();
        this.widths.reverse();
        gapRows.clear();
        for (int i = 0, n = this.widths.size(); i < n; i++) {
            final long width = this.widths.getQuick(i);
            gapRows.add(width > 0 ? gapBytes / width : Long.MAX_VALUE);
        }
        this.alignment = alignment;
        closedBytes = 0;
        hasRows = false;
    }

    /**
     * The aligned bytes of the read of rows {@code a} to {@code b} of file {@code index}, whichever is the first.
     */
    private long alignedBytes(int index, long a, long b) {
        final long width = widths.getQuick(index);
        final long lo = Math.min(a, b) * width;
        final long hi = (Math.max(a, b) + 1) * width;
        return ((hi + alignment - 1) & -alignment) - (lo & -alignment);
    }
}
