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

package io.questdb.griffin.engine.window;

import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.WindowExpression;

public interface WindowContext {
    /**
     * The most rows a bound counts of a ROWS frame that ends at a bounded FOLLOWING offset: with the current row, a
     * frame holds at most {@code Integer.MAX_VALUE} rows, which the int indexes of the functions' rings address.
     */
    long MAX_ROWS_FRAME_BOUND = Integer.MAX_VALUE - 1;

    /**
     * Presents {@code ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW} with {@code EXCLUDE NO OTHERS}
     * until {@link #restoreFrame()}: allows a {@code RowsFrames} factory to validate its arguments and
     * null handling on a batch-only extended frame without triggering legacy frame rejections.
     */
    void enterBatchExtendedFrame();

    int getExclusionKind();

    int getExclusionKindPos();

    int getFramingMode();

    int getNullsDescPos();

    int getOrderByPos();

    /**
     * The base cursor's scan direction when the compiler dismissed this window's ORDER BY
     * against it, and {@code RecordCursorFactory.SCAN_DIRECTION_OTHER} when it did not -
     * which is also what a window carrying no ORDER BY at all reports.
     * <p>
     * {@link #isOrderedByDesignatedTimestamp()} is the same field read as a boolean, and is
     * what a RANGE frame asks. This returns the direction itself, for a caller that has to
     * record which way the rows arrive rather than only that they arrive ordered.
     */
    int getOrderByScanDirection();

    ColumnTypes getPartitionByKeyTypes();

    VirtualRecord getPartitionByRecord();

    RecordSink getPartitionBySink();

    long getRowsHi();

    int getRowsHiExprPos();

    int getRowsHiKindPos();

    long getRowsLo();

    int getRowsLoExprPos();

    int getRowsLoKindPos();

    int getTimestampIndex();

    int getTimestampType();

    /**
     * Whether this window binds for the Batch Query Engine (excluding Live Views).
     */
    boolean isBatchEngine();

    /**
     * Whether this window context carries a batch-only extended frame (GROUPS, FOLLOWING start or
     * bounded-start UNBOUNDED FOLLOWING, EXCLUDE GROUP/TIES, or SQL:2011 peer-aware RANGE).
     */
    boolean isBatchExtendedFrame();

    boolean isDefaultFrame();

    /**
     * Whether a window function factory read {@link #getTimestampIndex()} or {@link #isOrderedByDesignatedTimestamp()}
     * since the context was configured: the function it built relies on the designated timestamp of its input.
     */
    boolean isDesignatedTimestampRead();

    boolean isEmpty();

    boolean isIgnoreNulls();

    // True when this window is being compiled as part of a live view's SELECT.
    // Drives opt-in value-layout slots that only live views need (e.g. the
    // tombstone slot that RowNumberFunctionFactory and
    // RankFunctionFactory.RankOverPartitionFunction use for anchor-driven compaction).
    boolean isLiveView();

    boolean isOrdered();

    boolean isOrderedByDesignatedTimestamp();

    /**
     * Whether the window's PARTITION BY has keys, so the function computes one window per key. Binding configures a
     * partitioned window without the partition record and sink, which only generation builds.
     */
    boolean isPartitioned();

    /**
     * Whether a window function factory read {@link #isOrderedByDesignatedTimestamp()} since the context was
     * configured: the function it built requires its input in the order of the window.
     */
    boolean isTimestampOrderRead();

    /**
     * Whether the frame holds every row of the partition, so a function can compute one value per partition: the frame
     * runs from the partition's first row to its last, or it is a RANGE frame without ORDER BY that ends at the
     * current row, whose peers are every row of the partition.
     */
    default boolean isWholePartitionFrame() {
        return getRowsLo() == Long.MIN_VALUE
                && (getRowsHi() == Long.MAX_VALUE
                || getFramingMode() == WindowExpression.FRAMING_RANGE && getRowsHi() == 0 && !isOrdered());
    }

    /**
     * Restores the frame and the partition {@link #shiftFrame(long)} replaced.
     */
    void restoreFrame();

    void setBatchEngine(boolean isBatchEngine);

    void setBatchExtendedFrame(boolean isBatchExtendedFrame);

    /**
     * Presents {@code ROWS BETWEEN -rowsLo PRECEDING AND CURRENT ROW}, {@code Long.MIN_VALUE} for UNBOUNDED
     * PRECEDING, without PARTITION BY until {@link #restoreFrame()}: the frame through which
     * {@code FollowingRowsFrame} evaluates a ROWS frame that ends at a bounded FOLLOWING offset.
     */
    void shiftFrame(long rowsLo);

    void validate(int position, boolean supportTNullsDesc) throws SqlException;
}
