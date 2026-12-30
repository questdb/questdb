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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.lv.LiveViewCheckpointDependency;
import io.questdb.cairo.lv.LiveViewCheckpointFunctionIdentity;
import io.questdb.cairo.lv.LiveViewSnapshotKeyCodec;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.window.WindowAccumulatorDescriptor;
import io.questdb.griffin.engine.window.WindowAccumulatorProjection;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

public class RowNumberFunctionFactory implements FunctionFactory {

    public static final String NAME = "row_number";
    // Base value layout for regular queries: [rowNumber:LONG]. When compiling
    // inside a live view, RowNumberFunction appends a BYTE tombstone slot
    // consumed by anchor-driven compaction. The slot is omitted for
    // non-live-view queries to avoid the per-partition-key overhead.
    private static final LiveViewWindowFunctionPlan.Renderer PLAN = (sink, arg, second, keys) -> toPlan(sink, keys);
    private static final int ROW_NUMBER_VALUE_INDEX = 0;
    private static final String SIGNATURE = NAME + "()";

    @Override
    public int bindWindow(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (windowContext.isEmpty()) {
            throw SqlException.emptyWindowContext(position);
        }
        return 0;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.LONG;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isPrefixCount() {
        return true;
    }

    @Override
    public boolean isWindow() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final WindowContext windowContext = sqlExecutionContext.getWindowContext();
        if (windowContext.isEmpty()) {
            throw SqlException.emptyWindowContext(position);
        }

        if (windowContext.isPartitioned()) {
            // The WindowContext's partitionByKeyTypes is a transient buffer owned by
            // SqlCodeGenerator that gets cleared on every window function compile.
            // The live-view frontier sweep needs to allocate a scratch Map with the same
            // key shape after compilation has moved on, so take our own copy.
            ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            ColumnTypes contextKeyTypes = windowContext.getPartitionByKeyTypes();
            for (int i = 0, n = contextKeyTypes.getColumnCount(); i < n; i++) {
                keyTypes.add(contextKeyTypes.getColumnType(i));
            }
            final boolean liveView = windowContext.isLiveView();
            final ColumnTypes valueTypes = liveView ? BasePartitionedWindowFunction.LONG_WITH_TOMBSTONE : new SingleColumnType(ColumnType.LONG);
            final int tombstoneValueIndex = liveView ? 1 : -1;
            // A live-view map first opens after its refresh or restore binds the query's memory tracker.
            final Map map = MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, false, !liveView);
            return new RowNumberFunction(
                    map,
                    windowContext.getPartitionByRecord(),
                    windowContext.getPartitionBySink(),
                    keyTypes,
                    valueTypes,
                    tombstoneValueIndex,
                    configuration
            );
        }

        return new SequenceRowNumberFunction();
    }

    /**
     * The scalar and kernel plans keep the partition expressions in their own input record.
     */
    public static void toPlan(PlanSink sink, @Nullable ObjList<? extends Function> partitionBy) {
        sink.val(SIGNATURE);
        if (partitionBy != null && partitionBy.size() > 0) {
            sink.val(" over (partition by ").val(partitionBy).val(')');
        }
    }

    private static class RowNumberFunction extends LongFunction implements LiveViewWindowFunctionPlan.Binding, Reopenable {
        private final CairoConfiguration configuration;
        private final ColumnTypes keyColumnTypes;
        private final VirtualRecord partitionByRecord;
        private final RecordSink partitionBySink;
        // -1 outside live-view mode; index of the BYTE tombstone slot in LV mode.
        private final int tombstoneValueIndex;
        private final ColumnTypes valueColumnTypes;
        private LiveViewCheckpointDependency checkpointDependency;
        private LiveViewCheckpointFunctionIdentity checkpointFunctionIdentity;
        private int columnIndex;
        // Reusable second map for the live-view frontier sweep; ping-pongs with map
        // so a sweep never allocates. Allocated once on the first sweep.
        private Map compactionScratch;
        private Map map;
        // The per-query MemoryTracker bound by setMemoryTracker; retained so
        // retainPartitions can charge the lazily-created compaction scratch too.
        private MemoryTracker memoryTracker;
        private long rowNumber;
        // Single-writer (refresh worker), not volatile.
        private long tombstoneCount;
        // The row counter's slot in the fused map value WindowMapState owns, or -1 when this
        // function owns its state in the map above as it always has. Installed and
        // cleared by the window-state plan, both on the refresh worker.
        private int windowStateRowCountSlot = -1;

        public RowNumberFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                ColumnTypes keyColumnTypes,
                ColumnTypes valueColumnTypes,
                int tombstoneValueIndex,
                CairoConfiguration configuration
        ) {
            this.map = map;
            this.partitionByRecord = partitionByRecord;
            this.partitionBySink = partitionBySink;
            this.keyColumnTypes = keyColumnTypes;
            this.valueColumnTypes = valueColumnTypes;
            this.tombstoneValueIndex = tombstoneValueIndex;
            this.configuration = configuration;
            // Start the map closed (lazy): the owning cursor binds the per-query
            // MemoryTracker via setMemoryTracker() before reopen() allocates the
            // backing under it, so a high-cardinality PARTITION BY is charged to the
            // per-query limit. reset() frees it symmetrically at cursor close.
            this.map.close();
        }

        /**
         * Counts the row into the window's fused value. Identical arithmetic to
         * {@link #computeNext(Record)}'s, against a slot the window has already loaded
         * rather than a map entry this function has to find.
         */
        @Override
        public void accumulateWindowState(Record record, MapValue value) {
            value.putLong(windowStateRowCountSlot, value.getLong(windowStateRowCountSlot) + 1);
        }

        @Override
        public void bindWindowStateSlots(@Nullable WindowAccumulatorProjection projection) {
            windowStateRowCountSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_NON_NULL_COUNT);
        }

        @Override
        public void close() {
            Misc.free(map);
            Misc.free(compactionScratch);
            Misc.freeObjList(partitionByRecord.getFunctions());
        }

        @Override
        public void cursorClosed() {
            Function.cursorClosed(partitionByRecord.getFunctions());
        }

        /**
         * The running count of rows since the partition's last anchor crossing, which is
         * exactly what {@code count(*)} over the same window keeps. Sharing it is what
         * makes the pair cost one counter rather than two.
         * <p>
         * The two agree because
         * {@code CountFunctionFactoryHelper.CountOverUnboundedPartitionRowsFrameFunction}
         * stops at the current row even under RANGE framing, where a peer-inclusive count
         * would run ahead of the row number on tied timestamps. That is a deliberate
         * property of the count implementation rather than an accident of this one, and a
         * change to it has to withdraw this declaration with it.
         */
        @Override
        public int windowAccumulatorFamily() {
            return WindowAccumulatorDescriptor.FAMILY_ROW_COUNT;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_COUNT;
        }

        /**
         * The image is the one row counter.
         */
        @Override
        public int checkpointStateFixedLength() {
            return Long.BYTES;
        }

        @Override
        public LiveViewCheckpointDependency checkpointDependency() {
            return checkpointDependency;
        }

        @Override
        public LiveViewCheckpointFunctionIdentity checkpointFunctionIdentity() {
            return checkpointFunctionIdentity;
        }

        @Override
        public void retainPartitions(Map survivingKeys, RecordSink survivingKeySink) {
            if (isWindowStateOwned()) {
                // A bound function keeps no partition map of its own: the group owns the
                // one entry the counter lives in, and there is no second map to prune.
                return;
            }
            // RowNumber implements WindowFunction directly (no BasePartitionedWindowFunction),
            // so it overrides retainPartitions itself. The reusable scratch ping-pongs
            // with map; only the first sweep allocates.
            if (compactionScratch == null) {
                compactionScratch = MapFactory.createUnorderedMap(configuration, keyColumnTypes, valueColumnTypes);
                // createUnorderedMap returns an OPEN map allocated under no tracker.
                // Free that untracked backing, bind the tracker, then reopen so the
                // scratch's malloc and free stay symmetric on the per-query counter
                // once the ping-pong swap below promotes it to the live map.
                if (memoryTracker != null) {
                    compactionScratch.close();
                    compactionScratch.setMemoryTracker(memoryTracker);
                    compactionScratch.reopen();
                }
            } else {
                compactionScratch.clear();
            }
            PartitionStateEvictor.rebuildKeepingMembers(map, compactionScratch, survivingKeys, survivingKeySink);
            Map old = map;
            map = compactionScratch;
            compactionScratch = old;
            tombstoneCount = 0;
        }

        @Override
        public void computeNext(Record record) {
            if (isWindowStateOwned()) {
                // The window counted this row into the group's one accumulator and
                // materialized the projection before the cursor got here.
                return;
            }
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();
            long x;
            if (value.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    value.putByte(tombstoneValueIndex, (byte) 0);
                }
                x = 0;
            } else {
                x = value.getLong(ROW_NUMBER_VALUE_INDEX);
            }
            rowNumber = x + 1;
            value.putLong(ROW_NUMBER_VALUE_INDEX, rowNumber);
        }

        @Override
        public void resetPartition(Record record) {
            if (isWindowStateOwned()) {
                // The window zeroes the component in the fused value it has already
                // loaded, so the crossing costs no probe of this function's own.
                return;
            }
            // ANCHOR-driven reset. Drop the partition's row counter back to
            // zero so the next computeNext sees x=0 and emits 1.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(ROW_NUMBER_VALUE_INDEX, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long getLong(Record rec) {
            return rowNumber;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public boolean isWindowStateOwned() {
            return windowStateRowCountSlot >= 0;
        }

        /**
         * Reads the counter the window keeps. It is this function's own component unless
         * the plan bound it to a {@code count(*)}'s, which reads the same rows.
         */
        @Override
        public void projectWindowState(Record record, MapValue value) {
            rowNumber = value.getLong(windowStateRowCountSlot);
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return valueColumnTypes.getColumnCount();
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
            Function.init(partitionByRecord.getFunctions(), symbolTableSource, executionContext, null);
        }

        @Override
        public void markPartitionAlive(Record record, boolean isFirstCadenceTouch) {
            // The flag goes unread: this override keeps no checkpoint dirty set, so every seal
            // full-scans it.
            if (isWindowStateOwned()) {
                // Nothing of this function's is tombstoned any more: the window keeps the
                // one value this row touches alive, for the whole group.
                return;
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
        public void onCheckpointRestoreBegin() {
            // The map starts closed (lazy) and the live-view restore path can run
            // before any cursor of()/ofIncremental reopens it, so reopen() first;
            // it allocates the backing when closed and is a no-op when already open.
            map.reopen();
            map.clear();
            tombstoneCount = 0;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), rowNumber);
        }

        @Override
        public void reopen() {
            rowNumber = 0;
            tombstoneCount = 0;
            // A fused function's map stays closed: the window allocated one value layout
            // for the whole group, and reopening this one would charge the per-view
            // tracker for a map no row ever writes to.
            if (!isWindowStateOwned()) {
                map.reopen();
            }
        }

        @Override
        public void reset() {
            map.close();
            compactionScratch = Misc.free(compactionScratch);
            tombstoneCount = 0;
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            value.putLong(ROW_NUMBER_VALUE_INDEX, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setColumnIndex(int columnIndex) {
            this.columnIndex = columnIndex;
        }

        @Override
        public void setCheckpointCompilerMetadata(
                LiveViewCheckpointFunctionIdentity identity,
                LiveViewCheckpointDependency dependency
        ) {
            if (checkpointFunctionIdentity != null || checkpointDependency != null) {
                throw new IllegalStateException("live view checkpoint compiler metadata already set");
            }
            checkpointFunctionIdentity = identity;
            checkpointDependency = dependency;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            // Retain the tracker so retainPartitions can charge the compaction scratch
            // to it, and bind it on the lazily-allocated map before the cursor's
            // reopen() allocates the backing under it.
            this.memoryTracker = tracker;
            map.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(ROW_NUMBER_VALUE_INDEX));
        }

        @Override
        public boolean supportsCheckpointState() {
            // tombstoneValueIndex >= 0 marks a live-view compile; this class has no
            // dedicated liveView flag, so it stands in for the guard the other
            // window families carry.
            return tombstoneValueIndex >= 0
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public LiveViewWindowFunctionPlan takeWindowPlan(ObjList<? extends Function> nativeKeys) {
            return new LiveViewWindowFunctionPlan(PLAN, null, partitionByRecord.getFunctions(), nativeKeys);
        }

        @Override
        public Map takePartitionMap() {
            assert tombstoneValueIndex == 1 && map != null && !map.isOpen();
            final Map owned = map;
            map = null;
            return owned;
        }

        @Override
        public void toPlan(PlanSink sink) {
            RowNumberFunctionFactory.toPlan(sink, partitionByRecord.getFunctions());
        }

        @Override
        public void toTop() {
            rowNumber = 0;
            tombstoneCount = 0;
            // isOpen() rather than an unconditional clear: a fused function's map is
            // closed for the whole of its life, and clearing a closed map would walk
            // backing it no longer holds.
            if (map.isOpen()) {
                map.clear();
            }
        }
    }

    private static class SequenceRowNumberFunction extends LongFunction implements LiveViewWindowFunctionPlan.Binding, Reopenable {
        private LiveViewCheckpointDependency checkpointDependency;
        private LiveViewCheckpointFunctionIdentity checkpointFunctionIdentity;
        private int columnIndex;
        private long rowNumber = 0;

        @Override
        public void computeNext(Record record) {
            ++rowNumber;
        }

        @Override
        public LiveViewCheckpointDependency checkpointDependency() {
            return checkpointDependency;
        }

        @Override
        public LiveViewCheckpointFunctionIdentity checkpointFunctionIdentity() {
            return checkpointFunctionIdentity;
        }

        @Override
        public long getLong(Record rec) {
            return rowNumber;
        }

        @Override
        public int getPassCount() {
            return ZERO_PASS;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            toTop();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), ++rowNumber);
        }

        @Override
        public void reopen() {
            toTop();
        }

        @Override
        public void reset() {
            toTop();
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            rowNumber = source.getLong(offset);
            return offset + Long.BYTES;
        }

        @Override
        public void setColumnIndex(int columnIndex) {
            this.columnIndex = columnIndex;
        }

        @Override
        public void setCheckpointCompilerMetadata(
                LiveViewCheckpointFunctionIdentity identity,
                LiveViewCheckpointDependency dependency
        ) {
            if (checkpointFunctionIdentity != null || checkpointDependency != null) {
                throw new IllegalStateException("live view checkpoint compiler metadata already set");
            }
            checkpointFunctionIdentity = identity;
            checkpointDependency = dependency;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(rowNumber);
        }

        @Override
        public boolean supportsCheckpointState() {
            return true;
        }

        @Override
        public LiveViewWindowFunctionPlan takeWindowPlan(ObjList<? extends Function> nativeKeys) {
            return new LiveViewWindowFunctionPlan(PLAN, null, null, nativeKeys);
        }

        @Override
        public void toPlan(PlanSink sink) {
            RowNumberFunctionFactory.toPlan(sink, null);
        }

        @Override
        public void toTop() {
            rowNumber = 0;
        }
    }
}
