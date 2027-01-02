/*******************************************************************************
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

package io.questdb.cairo.lv;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Freezes each repair boundary B after all rows at or below B and before any row above
 * it reaches the window functions. This cursor must sit below {@link AnchorDispatchingCursor}
 * so the crossing row's anchor reset also happens after the freeze. Freezing in the
 * replay loop is too late: the window cursor's hasNext() has already folded that row.
 * <p>
 * The capture position survives yielding turns so a resumed repair continues at the
 * next uncaptured boundary.
 */
final class BoundaryFreezingCursor implements RecordCursor {
    private LiveViewWindow anchorWindow;
    private RecordCursor base;
    private ObjList<LiveViewCheckpointTimelineEntry> boundaries;
    private LiveViewCheckpointTimelineStoreWriter.RepairCapture capture;
    private int captured;
    // What every freeze asks first, or null when the caller freezes every boundary. See
    // setFreezeBudget().
    private FreezeBudget freezeBudget;
    // The boundaries this cursor may still reach: the list's size while it is bound, and the
    // count captured when the budget refused one, so both freeze loops end there. Every caller
    // binds a list it does not change while bound, and of() resets this, so a repair that
    // parks and resumes starts from the whole list again.
    private int freezeLimit;
    private ObjList<WindowFunction> functions;
    // Whether freezeOne() ran at least once since of().
    private boolean hasFrozenSinceOf;
    // Whether the budget refused a boundary since of().
    private boolean isFreezeDeclined;
    // The view whose batch-minimum window each freeze restarts, or null when the
    // caller does not keep one. See of().
    private LiveViewInstance instance;
    // Per-boundary row positions, one per entry in boundaries; null when the
    // caller derives the position from its own running row count instead.
    private LongList positions;
    // The lowest row timestamp seen strictly after the newest boundary freezeOne() froze since of().
    private long postFreezeMinSeenTs = Long.MAX_VALUE;
    private long emitFloor;
    // The merged rows a keyed replay owes below the boundary this cursor is about to
    // freeze, or null when the replay emits every row of the range itself. See RowDrain.
    private RowDrain rowDrain;
    private long rowPosition;
    private LiveViewCheckpointRepairSession session;
    // The lowest batch minimum a freeze restarted since of(). See getSupersededMinSeenTs().
    private long supersededMinSeenTs = Long.MAX_VALUE;
    private int timestampIndex;

    @Override
    public void close() {
        // The window cursor frees its base on every incremental close, so this
        // runs per turn. It drops the delegate only: getCaptured() is read after
        // the cursor chain unwinds, and a yielding repair resumes on the same
        // freeze cursor.
        base = null;
    }

    /**
     * Releases everything the replay handed over. The freeze cursor survives so a
     * caller that clears mid-repair can still report its progress.
     */
    public void clear() {
        base = null;
        capture = null;
        boundaries = null;
        functions = null;
        anchorWindow = null;
        session = null;
        positions = null;
        instance = null;
        emitFloor = Numbers.LONG_NULL;
        rowDrain = null;
        freezeBudget = null;
        freezeLimit = 0;
        hasFrozenSinceOf = false;
        isFreezeDeclined = false;
        postFreezeMinSeenTs = Long.MAX_VALUE;
        supersededMinSeenTs = Long.MAX_VALUE;
    }

    /**
     * Freezes every boundary left, whatever its timestamp. The replay calls this
     * once its scan is exhausted: no qualifying row sits between the last row read
     * and any remaining boundary, so the state the replay ends on is theirs.
     */
    public void freezeRemaining() {
        while (captured < freezeLimit) {
            freezeOne();
        }
    }

    /**
     * @return how many boundaries this cursor has frozen
     */
    public int getCaptured() {
        return captured;
    }

    /**
     * @return the lowest row timestamp seen after the newest boundary frozen since {@link #of},
     * or {@link Long#MAX_VALUE} when no row arrived after that freeze
     */
    public long getPostFreezeMinSeenTs() {
        return postFreezeMinSeenTs;
    }

    /**
     * @return the lowest batch minimum the freezes since {@link #of} restarted, or
     * {@link Long#MAX_VALUE} when none did
     */
    public long getSupersededMinSeenTs() {
        return supersededMinSeenTs;
    }

    /**
     * @return whether at least one boundary was frozen since {@link #of}
     */
    public boolean hasFrozenSinceOf() {
        return hasFrozenSinceOf;
    }

    @Override
    public Record getRecord() {
        return base.getRecord();
    }

    @Override
    public Record getRecordB() {
        return base.getRecordB();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return base.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        if (!base.hasNext()) {
            return false;
        }
        beforeRow(base.getRecord());
        return true;
    }

    /**
     * @return whether the budget refused a boundary since {@link #of}, which leaves every
     * boundary from {@link #getCaptured()} up unfrozen
     */
    public boolean isFreezeDeclined() {
        return isFreezeDeclined;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return base.newSymbolTable(columnIndex);
    }

    /**
     * @param base           the replay's source cursor, filter included
     * @param capture        the repair capture the frozen roots land in
     * @param boundaries     the logical boundaries to re-version, ascending
     * @param positions      per-boundary live-view row positions, or null when the
     *                       caller stamps a running position through
     *                       {@link #setRowPosition(long, long)}
     * @param functions      the live compiled window functions
     * @param anchorWindow   the live anchor window, or null
     * @param session        the repair session recording freeze progress, or null
     * @param captured       boundaries a previous turn of this repair already froze
     * @param timestampIndex designated timestamp index in the BASE cursor's
     *                       metadata - the column the scan is ordered and bounded on
     */
    public void of(
            RecordCursor base,
            LiveViewCheckpointTimelineStoreWriter.RepairCapture capture,
            ObjList<LiveViewCheckpointTimelineEntry> boundaries,
            @Nullable LongList positions,
            ObjList<WindowFunction> functions,
            @Nullable LiveViewWindow anchorWindow,
            @Nullable LiveViewCheckpointRepairSession session,
            int captured,
            int timestampIndex
    ) {
        of(base, capture, boundaries, positions, functions, anchorWindow, session, captured, timestampIndex, null);
    }

    /**
     * As above, with {@code instance} naming the view whose batch-minimum window each
     * freeze restarts.
     * <p>
     * A boundary this cursor freezes is one the repair intends to publish, so the next
     * freeze above it - the chain's, or the cadence seal that closes the repair - stands
     * on it and measures its own batch from it. {@code minSeenTsSinceCheckpoint} is what
     * that seal proves strict forwardness with, and nothing else restarts it here: a
     * cadence seal gets the restart from {@code setHeadCheckpoint}, and a repair that
     * truncates gets it from the head it clears. A repair that keeps its ladder clears
     * no head, so without this the seal above the chain would read the whole replay's
     * minimum, find it below the boundary it is sealing on, and freeze the live domain
     * complete.
     * <p>
     * The restart holds only once the repair publishes those boundaries: until then the
     * root on disk is still the one the window measures from, so a caller whose roots do
     * not publish puts {@link #getSupersededMinSeenTs()} back.
     * <p>
     * Null for the head-miss rebuild. A converging one puts the pre-repair runtime back,
     * so no seal stands on its boundaries. One that reaches the end of the base table
     * leaves the minimum to span its whole replay, so the seal that closes it replaces
     * the newest root with a complete image, as it did before its splice chained.
     */
    public void of(
            RecordCursor base,
            LiveViewCheckpointTimelineStoreWriter.RepairCapture capture,
            ObjList<LiveViewCheckpointTimelineEntry> boundaries,
            @Nullable LongList positions,
            ObjList<WindowFunction> functions,
            @Nullable LiveViewWindow anchorWindow,
            @Nullable LiveViewCheckpointRepairSession session,
            int captured,
            int timestampIndex,
            @Nullable LiveViewInstance instance
    ) {
        this.base = base;
        this.capture = capture;
        this.boundaries = boundaries;
        this.positions = positions;
        this.functions = functions;
        this.anchorWindow = anchorWindow;
        this.session = session;
        this.captured = captured;
        this.timestampIndex = timestampIndex;
        this.instance = instance;
        this.emitFloor = Numbers.LONG_NULL;
        this.rowDrain = null;
        this.rowPosition = 0;
        this.freezeBudget = null;
        this.freezeLimit = boundaries.size();
        this.hasFrozenSinceOf = false;
        this.isFreezeDeclined = false;
        this.postFreezeMinSeenTs = Long.MAX_VALUE;
        this.supersededMinSeenTs = Long.MAX_VALUE;
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        // Random access skips the freeze on purpose, exactly as the anchor
        // dispatch does: recordAt positions on an arbitrary row out of order, and
        // a boundary only means anything against forward iteration.
        base.recordAt(record, atRowId);
    }

    /**
     * Binds what every freeze asks before it freezes its boundary; call after {@link #of}. A
     * refusal stops the freezing for good - this boundary and every one above it stay
     * unfrozen - while the rows keep passing through unchanged.
     * <p>
     * Only a replay whose freeze stamps the running row position may bind one: a refused
     * boundary would leave per-boundary positions or a keyed merge's drain misaligned with the
     * boundaries above it.
     */
    public void setFreezeBudget(@Nullable FreezeBudget freezeBudget) {
        assert positions == null && rowDrain == null : "a freeze budget beside per-boundary positions or a row drain";
        this.freezeBudget = freezeBudget;
    }

    public boolean hasRowDrain() {
        return rowDrain != null;
    }

    /**
     * Binds the merge a keyed replay publishes beside its own rows, so a boundary this
     * cursor freezes counts the rows that merge still owes below it.
     * <p>
     * A keyed replay's cursor yields only the affected keys' rows, and the block it
     * publishes carries every other key's stored row as well. Those rows are appended by
     * the merge rather than by the replay's loop, so without this the position a boundary
     * records would count the replayed rows below it and none of the merged ones - and
     * the ladder's cumulative positions would then describe a row set nothing wrote.
     * <p>
     * The replay still stamps {@link #setRowPosition(long)} after every row it appends itself,
     * and that stamp already carries whatever this drained before it, so the two compose
     * rather than overwrite each other.
     */
    public void setRowDrain(@Nullable RowDrain rowDrain) {
        this.rowDrain = rowDrain;
    }

    /**
     * Stamps the live-view row position the next freeze records. The replay keeps
     * it in step with the rows it has appended, so a boundary frozen before row
     * {@code k} carries the position of row {@code k - 1}.
     */
    public void setRowPosition(long rowPosition) {
        setRowPosition(rowPosition, Long.MAX_VALUE);
    }

    /**
     * Stamps the start position; when no {@link RowDrain} is bound, each subsequent
     * row at or above the emit floor advances it.
     */
    public void setRowPosition(long rowPosition, long emitFloor) {
        this.emitFloor = emitFloor;
        this.rowPosition = rowPosition;
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void toTop() {
        // The freeze cursor deliberately survives: the wrapping factory rewinds
        // the chain when it opens the incremental cursor, before any row is read.
        base.toTop();
    }

    void beforeRow(Record record) {
        beforeTimestamp(record.getTimestamp(timestampIndex));
    }

    void beforeTimestamp(long timestamp) {
        // Strictly below: a boundary AT this row's timestamp waits for the next
        // row, which is what admits the boundary's complete timestamp tie.
        while (captured < freezeLimit
                && boundaries.getQuick(captured).maxTimestamp < timestamp) {
            freezeOne();
        }
        if (hasFrozenSinceOf && timestamp < postFreezeMinSeenTs) {
            postFreezeMinSeenTs = timestamp;
        }
        if (positions == null && rowDrain == null && timestamp >= emitFloor) {
            rowPosition++;
        }
    }

    private void freezeOne() {
        if (freezeBudget != null && !freezeBudget.isAffordable(captured, boundaries.size())) {
            isFreezeDeclined = true;
            freezeLimit = captured;
            return;
        }
        if (rowDrain != null) {
            // Everything the merge owes at or below this boundary, appended before the
            // boundary records the position it stands at. The replay stamps the position
            // of its own last row; what this adds is the rows it did not emit itself.
            rowPosition += rowDrain.drainUpTo(boundaries.getQuick(captured).maxTimestamp);
        }
        capture.capture(
                boundaries.getQuick(captured),
                functions,
                anchorWindow,
                positions != null ? positions.getQuick(captured) : rowPosition
        );
        captured++;
        hasFrozenSinceOf = true;
        if (instance != null) {
            // Ordered with the freeze, and before the next row is folded: the boundary
            // just frozen is where the batch the next seal measures begins.
            supersededMinSeenTs = Math.min(supersededMinSeenTs, Math.min(postFreezeMinSeenTs, instance.getMinSeenTsSinceCheckpoint()));
            postFreezeMinSeenTs = Long.MAX_VALUE;
            instance.resetMinSeenTsSinceCheckpoint();
        } else {
            postFreezeMinSeenTs = Long.MAX_VALUE;
        }
        if (session != null) {
            session.recordProgress(captured);
        }
    }

    /**
     * What a replay that keeps its chain only while it pays for it asks before each freeze.
     */
    @FunctionalInterface
    interface FreezeBudget {
        /**
         * Called where the boundary is about to freeze: every row at or below it folded,
         * none above it.
         *
         * @param boundaryIndex the boundary about to freeze, which is how many froze before it
         * @param boundaryCount every boundary the replay was bound with
         * @return false to leave this boundary and every one above it unfrozen
         */
        boolean isAffordable(int boundaryIndex, int boundaryCount);
    }

    /**
     * Appends the rows a keyed replay's merge owes below one boundary.
     */
    @FunctionalInterface
    interface RowDrain {
        /**
         * @param tsInclusive the boundary's own timestamp
         * @return how many rows it appended, which the boundary's live-view row position
         * takes on top of the replay's own last stamp
         */
        long drainUpTo(long tsInclusive);
    }
}
