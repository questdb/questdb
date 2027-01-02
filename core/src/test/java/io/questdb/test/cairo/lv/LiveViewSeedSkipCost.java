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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import org.junit.Assert;

import java.util.function.Consumer;

/**
 * What each seed turn's skip by count cost the base scan's cursor, read right after the skip. The skip passes the
 * page frames ahead of the row it lands on by their row counts and decodes only the frame it lands on, from that
 * row: the cursor has yielded no row through {@code hasNext()}, inside {@code skipRows()} or around it, and holds one
 * decoded parquet frame at most. A skip that walks the rows instead yields every row it passes, and on a parquet
 * partition decodes the row groups it passes, though it lands on the same row and the turn reports the same counts.
 * {@code skipRows()} zeroes its count of the rows {@code hasNext()} yielded once a walk of its own lands, so the
 * recorder reads the rows that walk passed from {@link PageFrameRecordCursorImpl#getRowsSkippedRowByRow()}: over
 * native frames or one parquet row group, nothing else tells the walk from the skip. A batch scan must defer the
 * skip to its first claim, without reading or decoding any rows. An unknown cursor fails the bound too.
 * <p>
 * The recorder only records, so a skip that broke the bound fails {@link #assertSkipsReadNoRow()} rather than the
 * turn. The jobs it watches run on the test's thread.
 */
final class LiveViewSeedSkipCost implements Consumer<RecordCursor> {
    // The parquet frames the cursor held decoded right after the first skip that broke the bound.
    private int offenceDecodedFrames;
    // The class of the cursor the first skip that broke the bound ran on, when that was not the scan's page-frame
    // cursor; null otherwise.
    private String offenceForeignCursorClass;
    // The first skip that broke the bound, numbered from 1 among the skips this recorder saw; 0 while none has.
    private long offenceOrdinal;
    // The rows the cursor had yielded through hasNext() right after the first skip that broke the bound.
    private long offenceRows;
    // The rows the first skip that broke the bound walked through hasNext() inside skipRows().
    private long offenceRowsSkippedRowByRow;
    private long skipCount;

    /**
     * Installs a new recorder on {@code job}, next to the other test hooks the job runs.
     */
    static LiveViewSeedSkipCost install(LiveViewRefreshJob job) {
        return new LiveViewSeedSkipCost().installOn(job);
    }

    @Override
    public void accept(RecordCursor pageCursor) {
        skipCount++;
        if (offenceOrdinal != 0) {
            return;
        }
        if (pageCursor instanceof PageFrameRecordCursorImpl cursor) {
            final long rows = cursor.getRowsProducedSinceSkip();
            final long rowsSkippedRowByRow = cursor.getRowsSkippedRowByRow();
            final int decodedFrames = cursor.getFrameMemoryPool().getCachedFrameCount();
            if (rows != 0 || rowsSkippedRowByRow != 0 || decodedFrames > 1) {
                offenceOrdinal = skipCount;
                offenceRows = rows;
                offenceRowsSkippedRowByRow = rowsSkippedRowByRow;
                offenceDecodedFrames = decodedFrames;
            }
        } else if (pageCursor instanceof LiveViewFrameScan scan) {
            if (!scan.hasDeferredSkip()) {
                offenceOrdinal = skipCount;
                offenceForeignCursorClass = "a batch scan without a deferred skip";
            }
        } else {
            offenceOrdinal = skipCount;
            offenceForeignCursorClass = pageCursor.getClass().getName();
        }
    }

    /**
     * Asserts that every skip by count the recorder saw ran on the base scan's page-frame cursor, left it with no
     * row yielded through {@code hasNext()}, inside {@code skipRows()} or around it, and left it holding one decoded
     * parquet frame at most.
     */
    void assertSkipsReadNoRow() {
        if (offenceForeignCursorClass != null) {
            Assert.fail("seed skip by count " + offenceOrdinal + " of " + skipCount + " ran on "
                    + offenceForeignCursorClass + ", not on the base scan's page-frame cursor");
        }
        if (offenceOrdinal != 0) {
            Assert.fail("seed skip by count " + offenceOrdinal + " of " + skipCount + " read the base scan [rowsThroughHasNext="
                    + offenceRows + ", rowsSkippedRowByRow=" + offenceRowsSkippedRowByRow + ", decodedParquetFrames="
                    + offenceDecodedFrames + ']');
        }
    }

    /**
     * Asserts the seed turns skipped by count {@code expectedSkipCount} times, and each skip as
     * {@link #assertSkipsReadNoRow()} does.
     */
    void assertSkipsReadNoRow(long expectedSkipCount) {
        Assert.assertEquals("seed turns that skipped by count", expectedSkipCount, skipCount);
        assertSkipsReadNoRow();
    }

    long getSkipCount() {
        return skipCount;
    }

    /**
     * Installs this recorder on {@code job}. A run that starts a job on each restart installs one recorder on every
     * job, which goes on counting across them.
     */
    LiveViewSeedSkipCost installOn(LiveViewRefreshJob job) {
        LiveViewTestRefreshHooks.install(job).setSeedTurnCountedSkipObserver(this);
        return this;
    }
}
