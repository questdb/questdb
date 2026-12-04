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

package io.questdb.griffin.engine.functions.window;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.lv.LiveViewCheckpointContracts;
import io.questdb.cairo.lv.LiveViewCheckpointSealState;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.FunctionFlags;
import io.questdb.griffin.engine.window.WindowAccumulatorDescriptor;
import io.questdb.griffin.engine.window.WindowAccumulatorProjection;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public abstract class BasePartitionedWindowFunction extends BaseWindowFunction
        implements Reopenable, PartitionStateEvictor.EntryCopier {
    protected final VirtualRecord partitionByRecord;
    protected final RecordSink partitionBySink;
    // Generation of the checkpoint root checkpointLogicalStateBytes and
    // checkpointDirtyPartitions are relative to. LONG_NULL until the first seal
    // publishes; a repair, truncate or compaction moves the timeline's generation
    // past it without this function having produced the new root, and the mismatch
    // is what keeps the next seal off the incremental path.
    protected long checkpointBaselineGeneration = Numbers.LONG_NULL;
    // Deduplicated partition keys touched since the last durable checkpoint. One
    // entry per distinct key, so the footprint scales with the checkpoint cadence
    // rather than with the batch: raising
    // cairo.live.view.checkpoint.max.duration.micros trades seal cost for both
    // latency and memory, charged to cairo.live.view.refresh.memory.limit.bytes. A
    // view whose max timestamp stops advancing never publishes and grows the map
    // until the tracker trips.
    protected Map checkpointDirtyPartitions;
    protected long checkpointLogicalStateBytes;
    // Reusable second partition-state Map for the frontier sweep. Allocated once
    // (lazily, via newCompactionScratch) the first time retainPartitions runs, then
    // cleared and reused on every subsequent sweep -- the two maps ping-pong so a
    // sweep never allocates. Null until the first sweep, or for functions that opt
    // out (newCompactionScratch returns null).
    protected Map compactionScratch;
    // Scratch arena the frontier sweep re-homes surviving ring slabs into, before one bulk
    // copy puts them back over the truncated primary arena. Null until the first sweep of a
    // ring-holding function; the instance outlives each sweep but its pages do not - see
    // compactRingArena for why the sweep hands them back rather than keeping them.
    protected MemoryARW compactionRingScratch;
    // True once markCheckpointPartitionDirty has built the dirty set, which is the one
    // thing that says this function names every key its own rows move. The sweep reads
    // it before recording an eviction: a subclass whose markPartitionAlive override
    // never marks dirty has to keep the complete freeze, and a dirty set holding
    // nothing but the sweep's own eviction markers would hand it the incremental path
    // instead - freezing the removals and leaving every advanced accumulator at its
    // stale durable image.
    protected boolean hasCheckpointDirtyTracking;
    // True once a sweep has put evicted keys into checkpointDirtyPartitions and the seal
    // has not consumed them yet. What it decides is whether dropping the dirty set also
    // hands the backing memory back - see clearCheckpointDirtyPartitions.
    protected boolean hasCheckpointEvictionsRecorded;
    protected boolean isCheckpointFullScanRequired = true;
    // Non-final so retainPartitions can swap the partition state Map during
    // the anchor-driven frontier sweep.
    protected Map map;
    // The per-query MemoryTracker bound by setMemoryTracker. Retained so
    // retainPartitions can bind it on the lazily-created compaction scratch too,
    // and so the binding survives the ping-pong swap that promotes the scratch to
    // the live map. Null until the owning cursor binds one (or for direct callers).
    protected MemoryTracker memoryTracker;
    // Live-view tombstone bookkeeping. Subclasses set tombstoneValueIndex in
    // their constructor (= the BYTE slot index in the partition state map's
    // value layout); -1 means "no tombstone tracking" (non-LV mode or
    // function not yet migrated). tombstoneCount tracks the number of
    // tombstoned entries in this function's map. markPartitionAlive reads it
    // for its hot-path early-exit; retainPartitions resets it after a sweep.
    // Single-writer (refresh worker), not volatile.
    protected long tombstoneCount;
    protected int tombstoneValueIndex = -1;
    // The fused window-state slots this function reads out of the group owner's one map
    // value, or -1 when it owns its state as it always has. Installed through
    // bindWindowStateSlots: WindowMapState binds every projection once at compile time for
    // an ordinary query, and LiveViewWindowStatePlan binds and clears one on the refresh
    // worker for an anchored live view.
    //
    // The component's base is the "am I fused" answer because every binding has one: the
    // counter used to serve, and stopped when the extremum families arrived - they carry a
    // single slot and no counter at all. The two named slots are -1 wherever the bound
    // component does not carry the field, which is the sum for a bare counter and both of
    // them for an extremum.
    protected int windowStateComponentSlotBase = -1;
    protected int windowStateNonNullCountSlot = -1;
    protected int windowStateSumSlot = -1;

    public BasePartitionedWindowFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg) {
        super(arg);
        this.map = map;
        this.partitionByRecord = partitionByRecord;
        this.partitionBySink = partitionBySink;
        // Start the map closed (lazy), matching the openOnInit=false pattern used
        // elsewhere for tracker-aware state: the owning cursor binds a per-query
        // MemoryTracker via setMemoryTracker() and reopen() then allocates the backing
        // under it, with reset() freeing it at cursor close, symmetric on the
        // per-query counter. Direct callers (e.g. unit tests) must reopen() before use.
        if (map != null) {
            map.close();
        }
    }

    /**
     * Records the binding itself and caches the two slots this base class has a name for. A
     * subclass whose family carries other fields - Welford's mean and m2, an extremum -
     * overrides, calls super and reads its own off the same projection.
     */
    @Override
    public void bindWindowStateSlots(@Nullable WindowAccumulatorProjection projection) {
        this.windowStateComponentSlotBase = projection == null ? -1 : projection.getComponentSlotBase();
        this.windowStateSumSlot = projection == null
                ? -1
                : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_SUM);
        this.windowStateNonNullCountSlot = projection == null
                ? -1
                : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_NON_NULL_COUNT);
    }

    @Override
    public @Nullable ObjList<? extends Function> checkpointPartitionByFunctions() {
        return partitionByRecord == null ? null : partitionByRecord.getFunctions();
    }

    /**
     * Puts the parked bookkeeping back and re-stamps the baseline against the generation
     * the repair's splice published. Whatever dirty set the replay built in the meantime
     * is freed: it names the keys of a state nothing holds any more.
     */
    @Override
    public void attachCheckpointSealState(@NotNull LiveViewCheckpointSealState state, long generation) {
        Misc.free(checkpointDirtyPartitions);
        checkpointDirtyPartitions = state.takeDirtySet();
        hasCheckpointDirtyTracking = state.hasDirtyTracking();
        hasCheckpointEvictionsRecorded = state.hasEvictionsRecorded();
        checkpointLogicalStateBytes = state.getLogicalStateBytes();
        checkpointBaselineGeneration = generation;
        isCheckpointFullScanRequired = false;
    }

    @Override
    public void close() {
        super.close();
        Misc.free(map);
        Misc.free(compactionScratch);
        Misc.free(compactionRingScratch);
        Misc.free(checkpointDirtyPartitions);
        // Goes with the map here for the same reason it does in reset(): the flag is an
        // invariant of a live dirty set, and this one is no longer live.
        hasCheckpointDirtyTracking = false;
        Misc.freeObjList(partitionByRecord.getFunctions());
    }

    /**
     * Hands the baseline, the byte figure and the dirty set to {@code state} and leaves
     * this function in the position {@link #requireCheckpointFullScan()} leaves it in -
     * except that the set travels rather than being emptied, so an attach can put the
     * cadence back exactly where it stood.
     */
    @Override
    public void detachCheckpointSealState(@NotNull LiveViewCheckpointSealState state) {
        if (isCheckpointFullScanRequired || checkpointBaselineGeneration == Numbers.LONG_NULL) {
            return;
        }
        state.of(
                checkpointDirtyPartitions,
                hasCheckpointDirtyTracking,
                hasCheckpointEvictionsRecorded,
                checkpointLogicalStateBytes
        );
        checkpointDirtyPartitions = null;
        // The flag is an invariant of a live dirty set, which this function no longer holds.
        hasCheckpointDirtyTracking = false;
        hasCheckpointEvictionsRecorded = false;
        checkpointBaselineGeneration = Numbers.LONG_NULL;
        checkpointLogicalStateBytes = 0;
        isCheckpointFullScanRequired = true;
    }

    @Override
    public void cursorClosed() {
        super.cursorClosed();
        Function.cursorClosed(partitionByRecord.getFunctions());
    }

    @Override
    public long getCheckpointBaselineGeneration() {
        return checkpointBaselineGeneration;
    }

    @Override
    public Map getCheckpointDirtyPartitionMap() {
        return checkpointDirtyPartitions;
    }

    @Override
    public long getCheckpointLogicalStateBytes() {
        return checkpointLogicalStateBytes;
    }

    @Override
    public long getTombstoneCount() {
        return tombstoneCount;
    }

    @Override
    public int getTombstoneValueIndex() {
        return tombstoneValueIndex;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        super.init(symbolTableSource, executionContext);
        Function.init(partitionByRecord.getFunctions(), symbolTableSource, executionContext, null);
    }

    @Override
    public void initPartitionBy(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        super.initPartitionBy(symbolTableSource, executionContext);
        Function.init(partitionByRecord.getFunctions(), symbolTableSource, executionContext, null);
    }

    /**
     * True unless this function is ring-shaped: {@link #onCheckpointPersisted} adopts the root
     * as the baseline, and {@link #markPartitionAlive(Record, boolean)} builds the dirty set out
     * of {@link #newCompactionScratch()}. A ring keeps no set, because its seal images every key
     * whole - {@code LiveViewCheckpointTimelineStoreWriter.freezeFunction} never reads a ring's
     * dirty set - so its scratch serves the frontier sweep alone. A subclass that keeps no set
     * for another reason answers false itself: lag supplies no scratch, and AvgDouble's bounded
     * classes override {@code markPartitionAlive} to mark nothing. A bounded-frame subclass
     * without a scratch inherits true unread, because CREATE refuses an ANCHOR on a bounded
     * frame, so the ANCHOR window never dispatches to it; see the assertion in
     * {@link #markCheckpointPartitionDirty(Record)}.
     */
    @Override
    public boolean isCheckpointDirtyTracked() {
        return !supportsCheckpointRingState();
    }

    @Override
    public boolean isCheckpointFullScanRequired() {
        return isCheckpointFullScanRequired;
    }

    @Override
    public boolean isWindowStateOwned() {
        return windowStateComponentSlotBase >= 0;
    }

    /**
     * Records the sweep's eviction of {@code record}'s partition in the same dirty map
     * the ordinary marking writes to, reusing the state layout's tombstone slot as the
     * per-key eviction marker. Per-key is what makes the seal's relaxed
     * missing-live-value branch safe: a dirty key that lost its state to anything other
     * than this sweep still carries a {@code 0} there and still raises.
     * <p>
     * Declines - returning false - when the function tracks no tombstone slot or does not
     * maintain a dirty set of its own, which is exactly the population that never freezes
     * incrementally anyway. It never creates the dirty set: only
     * {@link #markCheckpointPartitionDirty(Record)} does, so a function whose
     * {@link #markPartitionAlive(Record, boolean)} never marks cannot be handed the
     * incremental path by the sweep alone.
     */
    @Override
    public boolean markCheckpointPartitionEvicted(Record record, RecordSink keySink) {
        if (isWindowStateOwned()) {
            // The window's fused entry holds this state; the sweep drops it and records the
            // removal in the window's dirty set, so the removal is tracked, just not here.
            return true;
        }
        if (tombstoneValueIndex < 0 || !hasCheckpointDirtyTracking) {
            return false;
        }
        hasCheckpointEvictionsRecorded = true;
        // The key columns come off the anchor map's own record, so this writes through
        // the caller's sink rather than partitionBySink.
        final MapKey key = checkpointDirtyPartitions.withKey();
        key.put(record, keySink);
        key.createValue().putByte(tombstoneValueIndex, (byte) 1);
        return true;
    }

    /**
     * Generic markPartitionAlive impl shared across every partitioned window
     * function that carries a tombstone bit. The hot-path early-exit
     * (tombstoneCount == 0) keeps the per-row overhead to a single field load
     * plus a predicted-not-taken branch in steady state. The Map lookup only
     * fires when at least one tombstoned entry exists, which means
     * processRow saw an anchor cross on some partition in the recent past.
     * <p>
     * The dirty mark fires only on {@code isFirstCadenceTouch}, which spares a repeat row
     * inside one cadence the key serialization and the dirty-map probe; see
     * {@link #markCheckpointPartitionDirty(Record)} for why that still names every moved key.
     * It also needs {@link #isCheckpointDirtyTracked()}: a ring keeps no set, since its seal
     * reads none, while its tombstone still clears below.
     * <p>
     * Subclasses that need to clear additional per-partition scratch state
     * may override; most do not. An override that keeps the checkpoint dirty
     * tracking must call {@link #markCheckpointPartitionDirty(Record)} on every
     * flagged path through the method - see that method's contract.
     */
    @Override
    public void markPartitionAlive(Record record, boolean isFirstCadenceTouch) {
        if (isWindowStateOwned()) {
            // The window keeps the fused value alive and marks it dirty once, for the group.
            return;
        }
        if (isFirstCadenceTouch && isCheckpointDirtyTracked()) {
            markCheckpointPartitionDirty(record);
        }
        if (tombstoneValueIndex < 0 || tombstoneCount == 0) {
            return;
        }
        partitionByRecord.of(record);
        MapKey key = map.withKey();
        key.put(partitionByRecord, partitionBySink);
        MapValue value = key.findValue();
        if (value != null && value.getByte(tombstoneValueIndex) == 1) {
            value.putByte(tombstoneValueIndex, (byte) 0);
            tombstoneCount--;
        }
    }

    @Override
    public void onCheckpointBaselineCarried(long fromGeneration, long toGeneration) {
        if (checkpointBaselineGeneration == fromGeneration) {
            checkpointBaselineGeneration = toGeneration;
        }
    }

    @Override
    public void onCheckpointPersisted(long logicalStateBytes, long generation) {
        checkpointBaselineGeneration = generation;
        checkpointLogicalStateBytes = logicalStateBytes;
        isCheckpointFullScanRequired = false;
        clearCheckpointDirtyPartitions();
    }

    /**
     * Moves the provisional repair stamp onto the generation the splice published,
     * leaving the dirty set - the keys the replay touched above the newest root the
     * splice holds - for the head seal that follows to freeze.
     */
    @Override
    public void onCheckpointRepairBaselinePublished(long generation) {
        if (checkpointBaselineGeneration == LiveViewCheckpointContracts.REPAIR_BASELINE_GENERATION) {
            checkpointBaselineGeneration = generation;
        }
    }

    /**
     * Empties the partition-state map and zeroes the tombstone counter before the
     * live-view snapshot framework rehydrates partitions. Native-memory-backed
     * subclasses (ring/deque functions) override to also reset their backing arena
     * and free list, calling {@code super.onCheckpointRestoreBegin()}.
     */
    @Override
    public void onCheckpointRestoreBegin() {
        // A fused function's map stays closed: a restore replaces the window's fused map
        // instead. Only the legacy-checkpoint adapter restores into this map, and it opens
        // the map first (LiveViewWindowStatePlan.reopenProjectionMaps).
        if (map != null && (!isWindowStateOwned() || map.isOpen())) {
            // On a fresh restart the lazy per-partition map is still closed: the
            // live-view restore path (restoreFromHead) runs before any cursor
            // of()/ofIncremental reopens it. reopen() allocates the backing when
            // closed and is a no-op when already open, so restoreCheckpointState's
            // createValue() always has a live map. The subsequent first
            // ofIncremental reopen() is then a no-op and preserves this state.
            map.reopen();
            map.clear();
        }
        tombstoneCount = 0;
        checkpointBaselineGeneration = Numbers.LONG_NULL;
        checkpointLogicalStateBytes = 0;
        isCheckpointFullScanRequired = true;
        clearCheckpointDirtyPartitions();
    }

    /**
     * Re-homes one surviving partition's ring slab into the sweep's scratch arena and points the
     * rebuilt entry at where it landed. {@link MapValue#copyFrom(MapValue)} has already carried
     * the geometry across verbatim, so without this the rebuilt entry would name an offset into
     * the arena the sweep is about to compact out from under it.
     */
    @Override
    public void onEntryRetained(MapValue srcValue, MapValue dstValue) {
        copyRingSlab(srcValue, dstValue, compactionRingScratch);
    }

    @Override
    public void reopen() {
        // A fused function's map stays closed: reopening it would charge the per-view
        // tracker for a map no row writes to. Only the legacy-checkpoint adapter reopens it,
        // briefly, to hoist the state across.
        if (map != null && !isWindowStateOwned()) {
            map.reopen();
        }
        tombstoneCount = 0;
    }

    /**
     * Drops the baseline and the dirty set the next seal would have built on. The two go
     * together: a full scan reads neither, and leaving the set standing would make the
     * seal after that one freeze keys whose entries it already wrote.
     */
    @Override
    public void requireCheckpointFullScan() {
        checkpointBaselineGeneration = Numbers.LONG_NULL;
        checkpointLogicalStateBytes = 0;
        isCheckpointFullScanRequired = true;
        clearCheckpointDirtyPartitions();
    }

    @Override
    public void retainPartitions(Map survivingKeys, RecordSink survivingKeySink) {
        // Every caller other than the frontier sweep removes keys without naming them,
        // so it gets the conservative complete freeze.
        retainPartitions(survivingKeys, survivingKeySink, false);
    }

    @Override
    public void retainPartitions(
            Map survivingKeys,
            RecordSink survivingKeySink,
            boolean hasRecordedCheckpointRemovals
    ) {
        if (isWindowStateOwned()) {
            // The sweep rebuilt the window's fused map, and this function's accumulator
            // rode across inside the entries it kept. There is no second map to prune.
            return;
        }
        if (!hasRecordedCheckpointRemovals) {
            // The removals are nowhere the seal can read them, so only a complete freeze
            // finds the keys the root still holds and this map no longer does.
            checkpointBaselineGeneration = Numbers.LONG_NULL;
            isCheckpointFullScanRequired = true;
        }
        if (compactionScratch == null) {
            // First sweep: allocate the reusable second map once. A null factory
            // result means the function opts out of frontier compaction; its map
            // keeps every partition (still correct -- a behind-frontier partition
            // that revives does so in a new bucket and resetPartition zeroes it).
            // Into a local, and published only once bindScratchTracker has it open:
            // that rebind reopens through the per-view tracker and throws on a breach
            // of cairo.live.view.refresh.memory.limit.bytes, and assigning first would
            // leave the field naming a closed map that the next sweep clears and
            // rebuilds into. markCheckpointPartitionDirty and
            // LiveViewWindow.createTrackedAnchorMap have the same shape for the same
            // reason.
            final Map scratch = newCompactionScratch();
            if (scratch == null) {
                return;
            }
            bindScratchTracker(scratch);
            compactionScratch = scratch;
        } else {
            // Discard the previous sweep's old map (held here as scratch) before
            // reuse. Clearing up front -- rather than after the swap -- keeps the
            // scratch consistent even if a prior sweep threw mid-rebuild.
            compactionScratch.clear();
        }
        final MemoryARW ringArena = getRingArena();
        if (ringArena != null) {
            if (compactionRingScratch == null) {
                // Lazily, like the scratch map, and bound to the tracker before first use: the
                // arena allocates nothing until something appends to it, so binding here keeps
                // its malloc and its free on the same counter.
                compactionRingScratch = newCompactionRingScratch();
                if (compactionRingScratch == null) {
                    // Half an enrolment: the map rebuild would drop the evicted entries while
                    // nothing re-homed the survivors' slabs, so the arena would keep every
                    // evicted slab AND the survivors would end up naming a stale layout. Refuse
                    // rather than corrupt - the class either enrols in full or not at all.
                    throw CairoException.critical(0)
                            .put("window function declares a ring arena but no compaction scratch [function=")
                            .put(getClass().getName())
                            .put(']');
                }
                if (memoryTracker != null) {
                    compactionRingScratch.setMemoryTracker(memoryTracker);
                }
            } else {
                // Empty it up front rather than trusting the previous sweep's tail, for the same
                // reason the scratch map is cleared up front: a sweep that threw part-way -- the
                // realistic source being the per-view tracker tripping inside an append, which is
                // exactly the pressure this sweep exists to relieve -- leaves slabs behind that
                // nothing names. Appending on top of them would copy that dead prefix back into
                // the primary arena and quietly give away the reclamation this is here to make.
                // A sweep that completed already freed the block here, so this is then a no-op.
                compactionRingScratch.close();
            }
        }
        PartitionStateEvictor.rebuildKeepingMembers(
                map,
                compactionScratch,
                survivingKeys,
                survivingKeySink,
                compactionRingScratch != null ? this : null
        );
        if (compactionRingScratch != null) {
            compactRingArena(ringArena);
        }
        // Ping-pong: the rebuilt scratch becomes the live map; the old live map
        // becomes the scratch for the next sweep. No allocation, no free.
        Map old = map;
        map = compactionScratch;
        compactionScratch = old;
        tombstoneCount = 0;
    }

    @Override
    public void reset() {
        Misc.free(map);
        compactionScratch = Misc.free(compactionScratch);
        compactionRingScratch = Misc.free(compactionRingScratch);
        checkpointDirtyPartitions = Misc.free(checkpointDirtyPartitions);
        // Goes with the map: the field names a map this function no longer holds, and a
        // rebound cursor has to earn the tracking back through markCheckpointPartitionDirty.
        hasCheckpointDirtyTracking = false;
        hasCheckpointEvictionsRecorded = false;
        tombstoneCount = 0;
        checkpointBaselineGeneration = Numbers.LONG_NULL;
        checkpointLogicalStateBytes = 0;
        isCheckpointFullScanRequired = true;
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        // Retain the tracker so retainPartitions can charge the lazily-created
        // compaction scratch to it. The live map (which may itself be a scratch
        // promoted by a prior swap) is tracked here directly.
        this.memoryTracker = tracker;
        if (map != null) {
            map.setMemoryTracker(tracker);
        }
        if (checkpointDirtyPartitions != null) {
            checkpointDirtyPartitions.setMemoryTracker(tracker);
        }
        if (compactionRingScratch != null) {
            compactionRingScratch.setMemoryTracker(tracker);
        }
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(getName());
        if (arg != null) {
            sink.val('(').val(arg).val(')');
        } else {
            sink.val("(*)");
        }
        if (isIgnoreNulls()) {
            sink.val(" ignore nulls");
        }
        sink.val(" over (");
        sink.val("partition by ");
        sink.val(partitionByRecord.getFunctions());
        sink.val(')');
    }

    @Override
    public void toTop() {
        super.toTop();
        // isOpen() rather than a null test: a fused function's map is closed for the
        // whole of its life, and clearing a closed map would walk backing it no longer
        // holds.
        if (map != null && map.isOpen()) {
            map.clear();
        }
        clearCheckpointDirtyPartitions();
        tombstoneCount = 0;
        checkpointBaselineGeneration = Numbers.LONG_NULL;
        checkpointLogicalStateBytes = 0;
        isCheckpointFullScanRequired = true;
    }

    /**
     * Adds the current row's partition to the checkpoint dirty set. The scratch map
     * has the same key layout as the state map, so the existing partition sink can
     * populate it without allocating or serialising a key on every input row.
     * <p>
     * <b>Call this on every {@code isFirstCadenceTouch} path through
     * {@link #markPartitionAlive(Record, boolean)} or on none at all.</b> A seal that
     * finds a dirty map freezes exactly the keys it names and leaves every other entry
     * of the persistent root alone, so a key whose state moved without being marked
     * keeps the root's stale image - a wrong result that only surfaces on a restart.
     * The flag loses nothing the set needs: the anchor raises it on the first row a
     * cadence sees for a partition and lowers it only once that row's marks are all
     * made, so every key a cadence moves is named, once. Opting out is fail-safe by
     * construction: this is the only place the map is created and the only place
     * {@code hasCheckpointDirtyTracking} is set, so a function that never calls this
     * leaves {@link #getCheckpointDirtyPartitionMap()} null, has the sweep's eviction
     * hook decline on its behalf, and every seal full-scans. There is no correct middle
     * ground, and a partial mark is indistinguishable from a complete one at the seal.
     */
    protected void markCheckpointPartitionDirty(Record record) {
        if (checkpointDirtyPartitions == null) {
            // The value slots this borrows from the state layout are padding - the
            // seal reads only the key back. Reusing newCompactionScratch() is what
            // puts those keys at getCheckpointKeyStartIndex(), which is the index the
            // seal encodes them from; a narrower layout would have to carry that
            // index too, through every one of the subclasses that override the
            // factory.
            // Into a local, and published only once it is open: reopen() allocates
            // through the per-view tracker and throws on a breach of
            // cairo.live.view.refresh.memory.limit.bytes - which is the very limit this
            // map is charged against - and assigning first would leave the field naming a
            // closed map that the seal reads anyway. Publishing both together is what
            // makes hasCheckpointDirtyTracking an invariant of the map rather than a
            // second thing to keep in step. LiveViewWindow.createTrackedAnchorMap has the
            // same shape for the same reason.
            final Map dirtyPartitions = newCompactionScratch();
            if (dirtyPartitions == null) {
                // A dispatched function that keeps no set must not claim one: the checkpoint
                // chain price and the adaptive cadence read the claim as an incremental seal.
                // A stateless call holds no state to image at all.
                assert isCheckpointStateless() || !isCheckpointDirtyTracked()
                        : "a window function the ANCHOR window dispatches to keeps no checkpoint dirty set but claims one";
                return;
            }
            if (memoryTracker != null) {
                try {
                    dirtyPartitions.close();
                    dirtyPartitions.setMemoryTracker(memoryTracker);
                    dirtyPartitions.reopen();
                } catch (Throwable th) {
                    // Holding it in a local is what puts this cleanup here: no field names
                    // it yet, so close() and reset() would both walk straight past it.
                    Misc.free(dirtyPartitions);
                    throw th;
                }
            }
            checkpointDirtyPartitions = dirtyPartitions;
            hasCheckpointDirtyTracking = true;
        }
        partitionByRecord.of(record);
        MapKey key = checkpointDirtyPartitions.withKey();
        key.put(partitionByRecord, partitionBySink);
        final MapValue value = key.createValue();
        if (tombstoneValueIndex >= 0) {
            // Unconditionally, including on an entry that already existed: this row is
            // what turns a key the sweep evicted earlier in the cadence back into an
            // upsert. Writing it on a fresh entry also keeps the marker off whatever
            // bytes the map's backing happened to hold - createValue() zero-fills on
            // no implementation.
            value.putByte(tombstoneValueIndex, (byte) 0);
        }
    }

    /**
     * Puts the survivors' slabs back over a truncated primary arena, which is what actually
     * hands the evicted partitions' bytes back.
     * <p>
     * The bulk copy lands the whole scratch block at offset 0, so the offsets
     * {@link #onEntryRetained} already wrote into the rebuilt entries - each relative to the
     * scratch's own base - address the primary arena correctly without a second walk to fix
     * them up.
     * <p>
     * {@link MemoryARW#truncate()} rather than {@code jumpTo(0)}: only truncate reallocates,
     * and reallocating is the entire point. {@code jumpTo} moves the append pointer and leaves
     * the allocation at its high-water mark, which would make this a no-op against the refresh
     * memory limit the sweep exists to keep the view under.
     * <p>
     * The free list goes with it. Its entries name offsets into the arena as it was laid out
     * before this ran, and a compacted arena has no holes for it to describe anyway.
     */
    private void compactRingArena(MemoryARW ringArena) {
        final long usedBytes = compactionRingScratch.getAppendOffset();
        ringArena.truncate();
        if (usedBytes > 0) {
            Vect.memcpy(ringArena.appendAddressFor(usedBytes), compactionRingScratch.getPageAddress(0), usedBytes);
        }
        // Free the scratch rather than truncate it. truncate() reallocates down to ONE page and
        // keeps it for the life of this function instance, so a view holds
        // cairo.sql.window.store.page.size (1 MB by default) per ring-shaped call - 18 MB for a
        // view whose window carries the six decimal widths of avg, avg(x, scale) and sum -
        // against cairo.live.view.refresh.memory.limit.bytes, for memory only a sweep ever
        // reads. close() hands the block back and leaves the instance reusable: a MemoryARW
        // allocates nothing until something appends to it, so the next sweep pays one malloc,
        // against a sweep that has just memcpy'd every surviving slab twice. The sweep's own
        // peak is unchanged either way - both arenas are live while the copies run.
        compactionRingScratch.close();
        final LongList ringFreeList = getRingFreeList();
        if (ringFreeList != null) {
            ringFreeList.clear();
        }
    }

    /**
     * Charges the freshly created compaction scratch to the per-query tracker.
     * {@link #newCompactionScratch()} returns an OPEN map allocated under no tracker,
     * so - mirroring the deferred lifecycle the constructor gives the primary map -
     * free that untracked backing (still on the null tracker), bind the tracker, then
     * reopen to reallocate under it. This keeps the scratch's malloc and free
     * symmetric on the per-query counter once the ping-pong swap promotes it to the
     * live map. A no-op when no tracker is bound.
     * <p>
     * Takes {@code scratch} as an argument rather than reading the field, because the
     * caller has not published it yet: the reopen allocates through the tracker and
     * raises on a breach of {@code cairo.live.view.refresh.memory.limit.bytes}, and a
     * field already naming the map would then name a CLOSED one - which the next sweep
     * takes the reuse arm for, clearing it and rebuilding into a zero heap address.
     * Nothing else holds the map on the throwing path, so this frees it before
     * rethrowing; {@link #close()} and {@link #reset()} would both walk past it.
     */
    private void bindScratchTracker(Map scratch) {
        if (memoryTracker == null) {
            return;
        }
        try {
            scratch.close();
            scratch.setMemoryTracker(memoryTracker);
            scratch.reopen();
        } catch (Throwable th) {
            Misc.free(scratch);
            throw th;
        }
    }

    /**
     * Empties the checkpoint dirty set, handing its backing memory back when the frontier
     * sweep is what grew it.
     * <p>
     * {@link Map#clear()} keeps the capacity, which is what a cadence wants: the dirty set
     * holds roughly the same touched-key count every time, so re-growing it per cadence
     * would be pure churn. A sweep breaks that - it adds one entry per evicted key on top
     * of the touched ones, and the trigger fires only when at least half the anchor map is
     * reclaimable, so the peak is a multiple of the steady state and then stays resident
     * against {@code cairo.live.view.refresh.memory.limit.bytes} for the view's lifetime.
     * {@link Map#restoreInitialCapacity()} is the only primitive that gives it back -
     * {@code setKeyCapacity} grows only - so the sweep-inflated cadence pays a re-grow next
     * time and every other cadence keeps today's behaviour exactly.
     */
    private void clearCheckpointDirtyPartitions() {
        if (checkpointDirtyPartitions == null) {
            return;
        }
        if (hasCheckpointEvictionsRecorded && checkpointDirtyPartitions.isOpen()) {
            checkpointDirtyPartitions.restoreInitialCapacity();
        }
        // Unconditionally, and after the shrink rather than instead of it: OrderedMap's
        // restoreInitialCapacity() clears only as a side effect of actually reallocating,
        // so a map already at its initial capacity would keep every entry and the next
        // seal would freeze the same removals a second time.
        checkpointDirtyPartitions.clear();
        hasCheckpointEvictionsRecorded = false;
    }

    /**
     * Copies one surviving partition's ring slab out of this function's arena and into
     * {@code scratch}, then rewrites {@code dstValue}'s start-offset slot to name where it
     * landed. The default does nothing, which is correct for every function that owns no ring.
     * <p>
     * Implement on the concrete class whose value layout it reads, using
     * {@link AbstractWindowFunctionFactory#copyRingSlab}. Doing it here rather than through
     * three separate slot accessors keeps the whole layout dependency - both indices and the
     * record width - in one expression per class, which is what makes it checkable against the
     * layout comment sitting next to it.
     */
    protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
    }

    /**
     * Returns a fresh, empty arena for the sweep to re-home surviving ring slabs into, or
     * {@code null} for a function that owns no ring. Mirrors {@link #newCompactionScratch()}:
     * the caller binds the memory tracker and owns the result thereafter.
     */
    protected @Nullable MemoryARW newCompactionRingScratch() {
        return null;
    }

    /**
     * This function's per-partition ring free list, or {@code null} when it owns no ring.
     * The sweep clears it: a compacted arena holds the surviving slabs back to back and so
     * has no holes for the list to name, and every offset it held addressed the arena as it
     * was laid out before the compaction.
     */
    protected @Nullable LongList getRingFreeList() {
        return null;
    }

    /**
     * Returns a fresh, empty partition-state {@link Map} with this function's exact
     * key/value layout, or {@code null} to opt out of the live-view frontier sweep.
     * Anchored (UNBOUNDED PRECEDING ... CURRENT ROW) functions override this so
     * {@link #retainPartitions(Map, RecordSink)} can rebuild the map keeping only the
     * partitions the anchor map kept. The default {@code null} leaves the map untouched.
     */
    protected Map newCompactionScratch() {
        return null;
    }

    @Override
    public boolean hasPerCallState() {
        return super.hasPerCallState() || FunctionFlags.hasPerCallState(partitionByRecord);
    }

    @Override
    public boolean isNonDeterministic() {
        return super.isNonDeterministic() || FunctionFlags.isNonDeterministic(partitionByRecord);
    }

    @Override
    public boolean isRandom() {
        return super.isRandom() || FunctionFlags.isRandom(partitionByRecord);
    }

    @Override
    public boolean isStableWithinExecution() {
        return super.isStableWithinExecution() && FunctionFlags.isStableWithinExecution(partitionByRecord);
    }
}
