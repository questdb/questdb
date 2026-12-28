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

package io.questdb.cairo.mv;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.ReadableBlock;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Contains all materialized view refresh state fields, including
 * invalidation reason string.
 */
public class MatViewStateReader implements Mutable {
    private final StringSink backlogLostReason = new StringSink();
    private final StringSink invalidationReason = new StringSink();
    private final LongList refreshIntervals = new LongList();
    private long backfillBucketEnd = Long.MIN_VALUE;
    private long backfillFrontier = Long.MIN_VALUE;
    private int baseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
    private long frozenBoundaryFloor = Numbers.LONG_NULL;
    private int frozenBoundaryLimitHoursOrMonths;
    private boolean hasBacklogLostReason;
    private boolean hasTruncateKeptIntervals;
    private boolean invalid;
    private long lastPeriodHi = Numbers.LONG_NULL;
    private long lastRefreshBaseTxn = -1;
    private long lastRefreshTimestampUs = Numbers.LONG_NULL;
    private long refreshIntervalsBaseTxn = -1;

    /**
     * Reads only the base table id from a {@code _mv.s} state file. Returns {@link MatViewState#BASE_TABLE_ID_UNKNOWN}
     * when the file has no base table block. The WAL apply job reads it with the backfill records instead, see
     * {@link #ofFrozenZoneOverlay(BlockFileReader)}.
     */
    public static int readBaseTableId(@NotNull BlockFileReader reader) {
        final BlockFileReader.BlockCursor cursor = reader.getCursor();
        while (cursor.hasNext()) {
            final ReadableBlock block = cursor.next();
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_BASE_TABLE_MSG_TYPE) {
                return readBaseTableId(block);
            }
        }
        return MatViewState.BASE_TABLE_ID_UNKNOWN;
    }

    @Override
    public void clear() {
        invalid = false;
        invalidationReason.clear();
        lastRefreshBaseTxn = -1;
        lastRefreshTimestampUs = Numbers.LONG_NULL;
        lastPeriodHi = Numbers.LONG_NULL;
        refreshIntervalsBaseTxn = -1;
        refreshIntervals.clear();
        hasTruncateKeptIntervals = false;
        backfillFrontier = Long.MIN_VALUE;
        frozenBoundaryFloor = Numbers.LONG_NULL;
        frozenBoundaryLimitHoursOrMonths = 0;
        backfillBucketEnd = Long.MIN_VALUE;
        baseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
        setBacklogLostReason(null);
    }

    /**
     * Returns the highest bucket end of the backfills that the view's WAL applied, see
     * {@link MatViewState#getBackfillBucketEnd()}, or {@link Long#MIN_VALUE} when the state carries none.
     */
    public long getBackfillBucketEnd() {
        return backfillBucketEnd;
    }

    public long getBackfillFrontier() {
        return backfillFrontier;
    }

    /**
     * Returns the cause of a lost backlog that the state carries, or null when the view's backlog is tracked, the
     * view is valid, or the state predates the marker.
     */
    public @Nullable CharSequence getBacklogLostReason() {
        return hasBacklogLostReason ? backlogLostReason : null;
    }

    /**
     * Returns the id of the base table that the refresh position and the cached refresh intervals belong to, or
     * {@link MatViewState#BASE_TABLE_ID_UNKNOWN} when the state carries none.
     */
    public int getBaseTableId() {
        return baseTableId;
    }

    public long getFrozenBoundaryFloor() {
        return frozenBoundaryFloor;
    }

    public int getFrozenBoundaryLimitHoursOrMonths() {
        return frozenBoundaryLimitHoursOrMonths;
    }

    @Nullable
    public CharSequence getInvalidationReason() {
        return invalidationReason.length() > 0 ? invalidationReason : null;
    }

    public long getLastPeriodHi() {
        return lastPeriodHi;
    }

    public long getLastRefreshBaseTxn() {
        return lastRefreshBaseTxn;
    }

    public long getLastRefreshTimestampUs() {
        return lastRefreshTimestampUs;
    }

    public LongList getRefreshIntervals() {
        return refreshIntervals;
    }

    public long getRefreshIntervalsBaseTxn() {
        return refreshIntervalsBaseTxn;
    }

    public boolean hasTruncateKeptIntervals() {
        return hasTruncateKeptIntervals;
    }

    public boolean isInvalid() {
        return invalid;
    }

    public MatViewStateReader of(@NotNull WalEventCursor.MatViewDataInfo info) {
        invalid = false;
        invalidationReason.clear();
        lastRefreshBaseTxn = info.getLastRefreshBaseTableTxn();
        lastRefreshTimestampUs = info.getLastRefreshTimestampUs();
        lastPeriodHi = info.getLastPeriodHi();
        // Mat view data commit means that cached intervals were applied and should be evicted.
        refreshIntervalsBaseTxn = -1;
        refreshIntervals.clear();
        hasTruncateKeptIntervals = false;
        // WAL events don't carry the frozen-zone runtime state; reset to defaults so the
        // caller (WalUtils.readMatViewState) can overlay it from the _mv.s state file.
        backfillFrontier = Long.MIN_VALUE;
        frozenBoundaryFloor = Numbers.LONG_NULL;
        frozenBoundaryLimitHoursOrMonths = 0;
        backfillBucketEnd = Long.MIN_VALUE;
        // A data commit carries no base table id: its fixed part is followed by the symbol map diffs. The caller
        // takes the id from a newer view state event or the _mv.s state file.
        baseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
        // A data commit makes the view valid, and a valid view has no backlog.
        setBacklogLostReason(null);
        return this;
    }

    public MatViewStateReader of(@NotNull WalEventCursor.MatViewInvalidationInfo info) {
        invalid = info.isInvalid();
        invalidationReason.clear();
        invalidationReason.put(info.getInvalidationReason());
        lastRefreshBaseTxn = info.getLastRefreshBaseTableTxn();
        lastRefreshTimestampUs = info.getLastRefreshTimestampUs();
        lastPeriodHi = info.getLastPeriodHi();
        refreshIntervalsBaseTxn = info.getRefreshIntervalsBaseTxn();
        refreshIntervals.clear();
        refreshIntervals.addAll(info.getRefreshIntervals());
        hasTruncateKeptIntervals = info.hasTruncateKeptIntervals();
        // WAL events don't carry the frozen-zone runtime state; reset to defaults so the
        // caller (WalUtils.readMatViewState) can overlay it from the _mv.s state file.
        backfillFrontier = Long.MIN_VALUE;
        frozenBoundaryFloor = Numbers.LONG_NULL;
        frozenBoundaryLimitHoursOrMonths = 0;
        backfillBucketEnd = Long.MIN_VALUE;
        baseTableId = info.getBaseTableId();
        setBacklogLostReason(info.getBacklogLostReason());
        return this;
    }

    public MatViewStateReader of(
            @NotNull BlockFileReader reader,
            @NotNull TableToken matViewToken
    ) {
        // Reset first: a reused reader must not carry later-block fields (lastPeriodHi,
        // refreshIntervalsBaseTxn, refreshIntervals) from a previously-read view into a state file that
        // omits those blocks (a pre-intervals-block legacy file). The of(MatViewDataInfo) and
        // of(MatViewInvalidationInfo) siblings already fully repopulate; this block-file path must too.
        clear();
        boolean matViewStateBlockFound = false;
        // Default the frozen-zone fields: state files written before the frozen-zone feature
        // (and freshly-created views) have no block of this type.
        backfillFrontier = Long.MIN_VALUE;
        frozenBoundaryFloor = Numbers.LONG_NULL;
        frozenBoundaryLimitHoursOrMonths = 0;
        backfillBucketEnd = Long.MIN_VALUE;
        final BlockFileReader.BlockCursor cursor = reader.getCursor();
        while (cursor.hasNext()) {
            final ReadableBlock block = cursor.next();
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE) {
                matViewStateBlockFound = true;
                invalid = block.getBool(0);
                lastRefreshBaseTxn = block.getLong(Byte.BYTES);
                invalidationReason.clear();
                invalidationReason.put(block.getStr(Long.BYTES + Byte.BYTES));
                lastRefreshTimestampUs = Numbers.LONG_NULL;
                // keep going, because V2/V3 block might follow
                continue;
            }
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_TS_MSG_TYPE) {
                lastRefreshTimestampUs = block.getLong(0);
                // keep going, because V3 block might follow
                continue;
            }
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_PERIOD_MSG_TYPE) {
                lastPeriodHi = block.getLong(0);
                // keep going, because V4 block might follow
                continue;
            }
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_INTERVALS_MSG_TYPE) {
                long offset = 0;
                refreshIntervalsBaseTxn = block.getLong(offset);
                offset += Long.BYTES;
                final int intervalsLen = block.getInt(offset);
                offset += Integer.BYTES;
                refreshIntervals.clear();
                for (int i = 0; i < intervalsLen; i++) {
                    refreshIntervals.add(block.getLong(offset));
                    offset += Long.BYTES;
                }
                hasTruncateKeptIntervals = block.length() >= offset + Byte.BYTES && block.getBool(offset);
                // keep going, because the frozen-zone block might follow
                continue;
            }
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_FROZEN_MSG_TYPE) {
                readFrozenZoneBlock(block);
                // keep going, because the base table block might follow
                continue;
            }
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_BASE_TABLE_MSG_TYPE) {
                baseTableId = readBaseTableId(block);
                setBacklogLostReason(readBacklogLostReason(block));
            }
        }
        if (!matViewStateBlockFound) {
            throw CairoException.critical(0).put("cannot read materialized view state, block not found [view=")
                    .put(matViewToken.getTableName())
                    .put(']');
        }
        return this;
    }

    /**
     * Overlays only the frozen-zone runtime fields (backfill frontier, boundary floor, its LIMIT, and the applied
     * backfill bucket end) and the base table id from the {@code _mv.s} state file, leaving the refresh-state fields
     * untouched. Used by {@link io.questdb.cairo.wal.WalUtils#readMatViewState} when the refresh state was
     * reconstructed from a WAL event (which does not carry the frozen-zone fields) so the frontier still survives a
     * restart, and by the WAL apply job, whose rewrites of the file keep them. Resets the fields to their defaults when
     * the file has no frozen-zone block, and the base table id to unknown when it has no base table block. The caller
     * of readMatViewState replaces the base table id with the one of a newer view state event that the view's WAL has
     * not applied yet, see {@link #setBaseTableId(int)}.
     */
    public void ofFrozenZoneOverlay(@NotNull BlockFileReader reader) {
        backfillFrontier = Long.MIN_VALUE;
        frozenBoundaryFloor = Numbers.LONG_NULL;
        frozenBoundaryLimitHoursOrMonths = 0;
        backfillBucketEnd = Long.MIN_VALUE;
        baseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
        final BlockFileReader.BlockCursor cursor = reader.getCursor();
        while (cursor.hasNext()) {
            final ReadableBlock block = cursor.next();
            if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_FROZEN_MSG_TYPE) {
                readFrozenZoneBlock(block);
            } else if (block.type() == MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_BASE_TABLE_MSG_TYPE) {
                baseTableId = readBaseTableId(block);
            }
        }
    }

    /**
     * Sets the base table id, for the caller that takes it from a source other than the one this reader read the
     * rest of the state from, see {@link #ofFrozenZoneOverlay(BlockFileReader)}.
     */
    public void setBaseTableId(int baseTableId) {
        this.baseTableId = baseTableId;
    }

    /**
     * Sets the cause of a lost backlog, or clears it with null, for the checkpoint that marks the backlog of a view it
     * copies lost when it cannot load the base table changes the backlog misses.
     */
    public void setBacklogLostReason(@Nullable CharSequence backlogLostReason) {
        this.backlogLostReason.clear();
        if (backlogLostReason != null) {
            this.backlogLostReason.put(backlogLostReason);
            hasBacklogLostReason = true;
        } else {
            hasBacklogLostReason = false;
        }
    }

    // The frozen-zone block holds the backfill frontier and the boundary floor, then the floor's LIMIT and the applied
    // backfill bucket end, which earlier builds did not write: a block that ends before a field carries its default.
    private void readFrozenZoneBlock(ReadableBlock block) {
        backfillFrontier = block.getLong(0);
        frozenBoundaryFloor = block.getLong(Long.BYTES);
        if (block.length() >= 2L * Long.BYTES + Integer.BYTES) {
            frozenBoundaryLimitHoursOrMonths = block.getInt(2L * Long.BYTES);
        }
        if (block.length() >= 3L * Long.BYTES + Integer.BYTES) {
            backfillBucketEnd = block.getLong(2L * Long.BYTES + Integer.BYTES);
        }
    }

    // The marker follows the id in the block, and a block written before the marker existed ends at the id: such a
    // block, like one that cannot hold the marker's length, carries none.
    private static @Nullable CharSequence readBacklogLostReason(ReadableBlock block) {
        return block.length() >= 2L * Integer.BYTES ? block.getStr(Integer.BYTES) : null;
    }

    // A block shorter than the id, which no version writes, counts as carrying none: a failure to read the new
    // fields loads them as unknown, never as an error.
    private static int readBaseTableId(ReadableBlock block) {
        return block.length() >= Integer.BYTES ? block.getInt(0) : MatViewState.BASE_TABLE_ID_UNKNOWN;
    }
}
