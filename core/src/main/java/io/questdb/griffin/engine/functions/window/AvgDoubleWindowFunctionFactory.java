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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSource;
import io.questdb.cairo.lv.LiveViewSnapshotKeyCodec;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.KeyRunWindowFunction;
import io.questdb.griffin.engine.window.WindowAccumulatorDescriptor;
import io.questdb.griffin.engine.window.WindowAccumulatorProjection;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

public class AvgDoubleWindowFunctionFactory extends AbstractWindowFunctionFactory {

    public static final ArrayColumnTypes AVG_COLUMN_TYPES;
    public static final ArrayColumnTypes AVG_COLUMN_TYPES_LV;
    public static final ArrayColumnTypes AVG_OVER_PARTITION_RANGE_COLUMN_TYPES;
    public static final ArrayColumnTypes AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV;
    public static final ArrayColumnTypes AVG_OVER_PARTITION_ROWS_COLUMN_TYPES;
    public static final ArrayColumnTypes AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV;

    private static final String NAME = "avg";
    private static final String SIGNATURE = NAME + "(D)";

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        WindowContext windowContext = sqlExecutionContext.getWindowContext();
        windowContext.validate(position, supportNullsDesc());
        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (rowsHi < rowsLo) {
            return new DoubleNullFunction(args.get(0),
                    NAME,
                    rowsLo,
                    rowsHi,
                    framingMode == WindowExpression.FRAMING_RANGE,
                    partitionByRecord);
        }

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                // moving average over whole partition (no order by, default frame) or (order by, unbounded preceding to unbounded following)
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            AVG_COLUMN_TYPES
                    );

                    return new AvgOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0)
                    );
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            liveView ? AVG_COLUMN_TYPES_LV : AVG_COLUMN_TYPES
                    );

                    // same as for rows because calculation stops at current rows even if there are 'equal' following rows
                    return new AvgOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            partitionByKeyTypes,
                            liveView,
                            configuration
                    );
                } // range between [unbounded | x] preceding and [x preceding | current row], except unbounded preceding to current row
                else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }

                    int timestampIndex = windowContext.getTimestampIndex();

                    final boolean liveView = windowContext.isLiveView();
                    Map map = null;
                    MemoryARW mem = null;
                    try {
                        map = MapFactory.createUnorderedMap(
                                configuration,
                                partitionByKeyTypes,
                                liveView ? AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV
                                        : AVG_OVER_PARTITION_RANGE_COLUMN_TYPES
                        );
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );

                        // moving average over range between timestamp - rowsLo and timestamp + rowsHi (inclusive)
                        return new AvgOverPartitionRangeFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                configuration.getSqlWindowInitialRangeBufferSize(),
                                timestampIndex,
                                partitionByKeyTypes,
                                liveView,
                                configuration
                        );
                    } catch (Throwable th) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw th;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                // between unbounded preceding and current row
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            liveView ? AVG_COLUMN_TYPES_LV : AVG_COLUMN_TYPES
                    );

                    return new AvgOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            partitionByKeyTypes,
                            liveView,
                            configuration
                    );
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    return new AvgOverCurrentRowFunction(args.get(0));
                } // whole partition
                else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            AVG_COLUMN_TYPES
                    );

                    return new AvgOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0)
                    );
                }
                //between [unbounded | x] preceding and [x preceding | current row]
                else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = null;
                    MemoryARW mem = null;
                    try {
                        map = MapFactory.createUnorderedMap(
                                configuration,
                                partitionByKeyTypes,
                                liveView ? AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV
                                        : AVG_OVER_PARTITION_ROWS_COLUMN_TYPES
                        );
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );

                        // moving average over preceding N rows
                        return new AvgOverPartitionRowsFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                partitionByKeyTypes,
                                liveView
                        );
                    } catch (Throwable th) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw th;
                    }
                }
            }
        } else { // no partition key
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                // if there's no order by then all elements are equal in range mode, thus calculation is done on whole result set
                if (!windowContext.isOrdered() && windowContext.isDefaultFrame()) {
                    return new AvgOverWholeResultSetFunction(args.get(0));
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    // same as for rows because calculation stops at current rows even if there are 'equal' following rows
                    return new AvgOverUnboundedRowsFrameFunction(args.get(0));
                } // range between [unbounded | x] preceding and [x preceding | current row]
                else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }

                    int timestampIndex = windowContext.getTimestampIndex();

                    // moving average over range between timestamp - rowsLo and timestamp + rowsHi (inclusive)
                    return new AvgOverRangeFrameFunction(
                            rowsLo,
                            rowsHi,
                            args.get(0),
                            configuration,
                            timestampIndex
                    );
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                // between unbounded preceding and current row
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new AvgOverUnboundedRowsFrameFunction(args.get(0));
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    return new AvgOverCurrentRowFunction(args.get(0));
                } // whole result set
                else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new AvgOverWholeResultSetFunction(args.get(0));
                } // between [unbounded | x] preceding and [x preceding | current row]
                else {
                    MemoryARW mem = Vm.getCARWInstance(
                            configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(),
                            MemoryTag.NATIVE_CIRCULAR_BUFFER
                    );
                    return new AvgOverRowsFrameFunction(
                            args.get(0),
                            rowsLo,
                            rowsHi,
                            mem
                    );
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    // (rows between current row and current row) processes 1-element-big set, so simply it returns expression value
    static class AvgOverCurrentRowFunction extends BaseWindowFunction implements WindowDoubleFunction {

        private double value;

        AvgOverCurrentRowFunction(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(Record record) {
            value = arg.getDouble(record);
        }

        @Override
        public double getDouble(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return ZERO_PASS;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), value);
        }
    }

    // handles avg() over (partition by x)
    // order by is absent so default frame mode includes all rows in partition
    static class AvgOverPartitionFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {
        // What this output projects out of the group's shared component, materialized by
        // projectWindowState in the pass-2 traversal and written to the row by pass2 a moment
        // later. Untouched while the function owns its own map, where the answer never leaves
        // the Map value.
        protected double windowStateResult;

        public AvgOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg) {
            super(map, partitionByRecord, partitionBySink, arg);
        }

        @Override
        public void accumulateWindowState(Record record, MapValue value) {
            accumulateWindowState(record, value, arg.getDouble(record));
        }

        /**
         * Absorbs an argument the caller already read: the group's pass-1 skip evaluates this same
         * {@code arg}, so taking its value avoids a second read; see
         * {@link io.questdb.griffin.engine.window.WindowMapState#computeNext(Record)}.
         */
        @Override
        public void accumulateWindowState(Record record, MapValue value, double argument) {
            if (Numbers.isFinite(argument)) {
                value.putDouble(windowStateSumSlot, value.getDouble(windowStateSumSlot) + argument);
                value.putLong(windowStateNonNullCountSlot, value.getLong(windowStateNonNullCountSlot) + 1);
            }
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            if (isWindowStateOwned()) {
                // The group absorbed this row into its one accumulator before the bucket's
                // pass-1 loop reached this function, and nothing reads an output until pass 2.
                return;
            }
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                partitionByRecord.of(record);
                MapKey key = map.withKey();
                key.put(partitionByRecord, partitionBySink);
                MapValue value = key.createValue();

                long count;
                double sum;

                if (value.isNew()) {
                    count = 1;
                    sum = d;
                } else {
                    count = value.getLong(1) + 1;
                    sum = value.getDouble(0) + d;
                }
                value.putDouble(0, sum);
                value.putLong(1, count);
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            if (isWindowStateOwned()) {
                // The group's projection loop ran over this row's entry immediately before
                // this call, so the write is all that is left to do.
                Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), windowStateResult);
                return;
            }
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();

            double val = value != null ? value.getDouble(0) : Double.NaN;

            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), val);
        }

        /**
         * Replaces the partition's running sum with its average, which is the destructive
         * finalization a shared component cannot carry: a {@code sum} over the same argument
         * still needs the sum this would overwrite. A bound function has nothing to finalize -
         * the group keeps the raw {@code (sum, nonNullCount)} pair and every output computes
         * its own result from it at projection time - so the whole of it is skipped, and an
         * unbound one keeps it byte for byte.
         */
        @Override
        public void preparePass2() {
            if (isWindowStateOwned()) {
                return;
            }
            RecordCursor cursor = map.getCursor();
            MapRecord record = map.getRecord();
            while (cursor.hasNext()) {
                MapValue value = record.getValue();
                long count = value.getLong(1);
                if (count > 0) {
                    double sum = value.getDouble(0);
                    value.putDouble(0, sum / count);
                }
            }
        }

        @Override
        public void projectWindowState(Record record, MapValue value) {
            final long count = value.getLong(windowStateNonNullCountSlot);
            windowStateResult = count != 0 ? value.getDouble(windowStateSumSlot) / count : Double.NaN;
        }

        @Override
        public void resetPartition(Record record) {
            // ANCHOR-driven reset. The Map value's [sum, count] slots
            // return to identity so the next row in the new bucket starts fresh.
            // findValue() returns null when the partition has no recorded state
            // yet — nothing to reset.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putDouble(0, 0.0);
                value.putLong(1, 0L);
            }
        }

        @Override
        public Function windowAccumulatorArgument() {
            return arg;
        }

        /**
         * The same {@code (sum, nonNullCount)} pair the cumulative
         * {@link AvgOverUnboundedPartitionRowsFrameFunction} keeps, absorbed over the whole
         * partition rather than up to the current row. The frame is the window's own business
         * and the traversal's; what the component describes is the arithmetic, and the two
         * frames run identical arithmetic over different row sets.
         */
        @Override
        public int windowAccumulatorFamily() {
            return WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_AVG;
        }
    }

    // Handles avg() over (partition by x order by ts range between [unbounded | y] preceding and [z preceding | current row])
    // Removable cumulative aggregation with timestamp & value stored in resizable ring buffers
    // When lower bound is unbounded we add but immediately discard any values that enter the frame so buffer should only contain values
    // between upper bound and current row's value.
    public static class AvgOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {

        private static final int RECORD_SIZE = Long.BYTES + Double.BYTES;
        // Retained for the live-view frontier sweep, which sizes both of its scratch
        // containers - the state map and the ring arena - from it.
        private final CairoConfiguration configuration;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        // list of [size, startOffset] pairs marking free space within mem
        private final LongList freeList = new LongList();
        private final int initialBufferSize;
        // Deep copy of partition-by key column types; outlives the WindowContext
        // buffer that backs the original partitionByKeyTypes argument.
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        // Full value layout (including tombstone slot) for the snapshot codec.
        // Null outside live-view mode.
        private final ArrayColumnTypes mapValueTypes;
        private final long maxDiff;
        // holds resizable ring buffers
        private final MemoryARW memory;
        private final RingBufferDesc memoryDesc = new RingBufferDesc();
        private final long minDiff;
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        private final int timestampIndex;
        // Value-slot index of the per-partition tombstone byte; -1 outside LV.
        protected double sum;
        private double avg;
        // The four ring slots of the group's fused map value, or -1 when this function owns its
        // state. Installed by bindWindowStateSlots and cleared the same way. A RANGE ring is
        // resizable, so its geometry is two more slots than a ROWS one's: the address and the read
        // cursor, plus how many pairs it holds and how many it can hold.
        private int windowStateRingCapacitySlot = -1;
        private int windowStateRingIndexSlot = -1;
        private int windowStateRingOffsetSlot = -1;
        private int windowStateRingSizeSlot = -1;
        // Single-writer (refresh worker), not volatile.

        public AvgOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Long.MAX_VALUE; // maxDiff must be used only if frameLoBounded
            minDiff = Math.abs(rangeHi);
            this.configuration = configuration;
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;

            frameIncludesCurrentValue = rangeHi == 0;

            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 6;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        /**
         * Absorbs one row into the group's bounded RANGE frame, leaving the frame's own total and
         * count in the slice for every projection on it to read.
         * <p>
         * The arithmetic is {@link #computeNext(Record)}'s, operation for operation and in the same
         * order, against the group's slots instead of this function's own six - the pairs the frame
         * has passed are dropped, the current row is buffered, the pairs the frame has reached are
         * added. No schedule moves, unlike the bounded ROWS family's: a RANGE row already ends with
         * the frame's own total in its slots, because what leaves the frame is decided by the
         * timestamps at the top of the row rather than by a position at the bottom of it.
         * <p>
         * The ring is this function's own arena and this method is the only thing that writes to
         * it: a component has exactly one contributor, so the group's other projections read the
         * slice and never the frame.
         */
        @Override
        public void accumulateWindowState(Record record, MapValue value) {
            final long timestamp = record.getTimestamp(timestampIndex);
            final double d = arg.getDouble(record);

            double sum;
            long frameSize;
            long startOffset = value.getLong(windowStateRingOffsetSlot);
            long size;
            long capacity;
            long firstIdx;

            if (startOffset == WindowAccumulatorDescriptor.RING_STATE_UNALLOCATED) {
                // The group put the slice to identity and the ring's address is the one field it
                // could not fill, so this is the partition's first row and the ring is ours to
                // allocate. Nothing initializes the cells: a RANGE ring holds only the pairs that
                // contributed, and the length slot is what says how many that is.
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;

                if (Numbers.isFinite(d)) {
                    memory.putLong(startOffset, timestamp);
                    memory.putDouble(startOffset + Long.BYTES, d);

                    if (frameIncludesCurrentValue) {
                        sum = d;
                        frameSize = 1;
                        size = frameLoBounded ? 1 : 0;
                    } else {
                        sum = 0.0;
                        frameSize = 0;
                        size = 1;
                    }
                } else {
                    size = 0;
                    sum = 0.0;
                    frameSize = 0;
                }
            } else {
                sum = value.getDouble(windowStateSumSlot);
                frameSize = value.getLong(windowStateNonNullCountSlot);
                size = value.getLong(windowStateRingSizeSlot);
                capacity = value.getLong(windowStateRingCapacitySlot);
                firstIdx = value.getLong(windowStateRingIndexSlot);

                long newFirstIdx = firstIdx;

                if (frameLoBounded) {
                    // find new bottom border of range frame and remove unneeded elements
                    for (long i = 0, n = size; i < n; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            // if rangeHi < 0, some elements from the window can be not in the frame
                            if (frameSize > 0) {
                                double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                                sum -= val;
                                frameSize--;
                            }
                            newFirstIdx = (idx + 1) % capacity;
                            size--;
                        } else {
                            break;
                        }
                    }
                }
                firstIdx = newFirstIdx;

                // add new element if not null
                if (Numbers.isFinite(d)) {
                    if (size == capacity) { //buffer full
                        memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                        expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                        capacity = memoryDesc.capacity;
                        startOffset = memoryDesc.startOffset;
                        firstIdx = memoryDesc.firstIdx;
                    }

                    // add element to buffer
                    memory.putLong(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE, timestamp);
                    memory.putDouble(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE + Long.BYTES, d);
                    size++;
                }

                // find new top border of range frame and add new elements
                if (frameLoBounded) {
                    for (long i = frameSize; i < size; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);

                        if (diff <= maxDiff && diff >= minDiff) {
                            double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            sum += val;
                            frameSize++;
                        } else {
                            break;
                        }
                    }
                } else {
                    newFirstIdx = firstIdx;
                    for (long i = 0, n = size; i < n; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            sum += val;
                            frameSize++;
                            newFirstIdx = (idx + 1) % capacity;
                            size--;
                        } else {
                            break;
                        }
                    }

                    firstIdx = newFirstIdx;
                }
            }

            value.putDouble(windowStateSumSlot, sum);
            value.putLong(windowStateNonNullCountSlot, frameSize);
            value.putLong(windowStateRingIndexSlot, firstIdx);
            value.putLong(windowStateRingOffsetSlot, startOffset);
            value.putLong(windowStateRingSizeSlot, size);
            value.putLong(windowStateRingCapacitySlot, capacity);
        }

        @Override
        public void bindWindowStateSlots(@Nullable WindowAccumulatorProjection projection) {
            super.bindWindowStateSlots(projection);
            this.windowStateRingIndexSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_RING_INDEX);
            this.windowStateRingOffsetSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_RING_OFFSET);
            this.windowStateRingSizeSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_RING_SIZE);
            this.windowStateRingCapacitySlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_RING_CAPACITY);
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        /**
         * Enrols this function in the live-view frontier sweep. The value layout the two indices
         * name is the one {@link #computeNext(Record)} documents: slot 2 is the ring's start
         * offset, slot 4 its capacity.
         */
        @Override
        protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
            AbstractWindowFunctionFactory.copyRingSlab(srcValue, dstValue, memory, scratch, 2, 4, RECORD_SIZE);
        }

        @Override
        public MemoryARW getRingArena() {
            return memory;
        }

        @Override
        protected LongList getRingFreeList() {
            return freeList;
        }

        @Override
        protected MemoryARW newCompactionRingScratch() {
            return Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
        }

        @Override
        protected Map newCompactionScratch() {
            // Outside live-view mode the layout copies were never taken, and nothing calls the
            // sweep either; keep the opt-out rather than dereference a null layout.
            return liveView ? MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes) : null;
        }

        @Override
        public void computeNext(Record record) {
            if (isWindowStateOwned()) {
                // The group absorbed this row into its one accumulator and materialized the
                // projection before the cursor got here.
                return;
            }
            // map stores
            // 0 - sum, never a NaN
            // 1 - current number of non-null rows in in-memory frame (equals to frame size because we don't store nulls)
            // 2 - native array start offset (relative to memory address)
            // 3 - size of ring buffer (number of elements stored in it; not all of them need to belong to frame)
            // 4 - capacity of ring buffer
            // 5 - index of first (the oldest) valid buffer element
            // actual frame data - [timestamp, value] pairs - is stored in mem at [ offset + first_idx*16, offset + last_idx*16]
            // note: we ignore nulls to reduce memory usage
            // if frameLoBounded == false ring buffer store only suffix of the window with ts > current_ts + rangeHi (rangeHi is negative),
            // because all values on remained prefix will always be accumulated, and we don't need to store them in the buffer

            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            double sum;
            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;

            long timestamp = record.getTimestamp(timestampIndex);
            double d = arg.getDouble(record);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;

                if (Numbers.isFinite(d)) {
                    memory.putLong(startOffset, timestamp);
                    memory.putDouble(startOffset + Long.BYTES, d);

                    if (frameIncludesCurrentValue) {
                        sum = d;
                        avg = d;
                        this.sum = d;
                        frameSize = 1;
                        size = frameLoBounded ? 1 : 0;
                    } else {
                        sum = 0.0;
                        avg = Double.NaN;
                        this.sum = Double.NaN;
                        frameSize = 0;
                        size = 1;
                    }
                } else {
                    size = 0;
                    sum = 0.0;
                    avg = Double.NaN;
                    this.sum = Double.NaN;
                    frameSize = 0;
                }
            } else {
                sum = mapValue.getDouble(0);
                frameSize = mapValue.getLong(1);
                startOffset = mapValue.getLong(2);
                size = mapValue.getLong(3);
                capacity = mapValue.getLong(4);
                firstIdx = mapValue.getLong(5);

                long newFirstIdx = firstIdx;

                if (frameLoBounded) {
                    // find new bottom border of range frame and remove unneeded elements
                    for (long i = 0, n = size; i < n; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            // if rangeHi < 0, some elements from the window can be not in the frame
                            if (frameSize > 0) {
                                double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                                sum -= val;
                                frameSize--;
                            }
                            newFirstIdx = (idx + 1) % capacity;
                            size--;
                        } else {
                            break;
                        }
                    }
                }
                firstIdx = newFirstIdx;

                // add new element if not null
                if (Numbers.isFinite(d)) {
                    if (size == capacity) { //buffer full
                        memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                        expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                        capacity = memoryDesc.capacity;
                        startOffset = memoryDesc.startOffset;
                        firstIdx = memoryDesc.firstIdx;
                    }

                    // add element to buffer
                    memory.putLong(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE, timestamp);
                    memory.putDouble(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE + Long.BYTES, d);
                    size++;
                }

                // find new top border of range frame and add new elements
                if (frameLoBounded) {
                    for (long i = frameSize; i < size; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);

                        if (diff <= maxDiff && diff >= minDiff) {
                            double value = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            sum += value;
                            frameSize++;
                        } else {
                            break;
                        }
                    }
                } else {
                    newFirstIdx = firstIdx;
                    for (long i = 0, n = size; i < n; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            sum += val;
                            frameSize++;
                            newFirstIdx = (idx + 1) % capacity;
                            size--;
                        } else {
                            break;
                        }
                    }

                    firstIdx = newFirstIdx;
                }

                if (frameSize != 0) {
                    avg = sum / frameSize;
                    this.sum = sum;
                } else {
                    avg = Double.NaN;
                    this.sum = Double.NaN;
                }

            }

            mapValue.putDouble(0, sum);
            mapValue.putLong(1, frameSize);
            mapValue.putLong(2, startOffset);
            mapValue.putLong(3, size);
            mapValue.putLong(4, capacity);
            mapValue.putLong(5, firstIdx);
        }

        @Override
        public double getDouble(Record rec) {
            return avg;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        /**
         * Reads the frame the group's contributor left in the slice. The same two fields and the
         * same empty test a cumulative {@code avg} reads, because a bounded RANGE contributor
         * leaves the current frame's total and count there exactly as an unfused row does.
         * <p>
         * Both scalars are materialized because {@code sum} over the same frame is this class with
         * a different reading of them, exactly as it is on the unfused path.
         */
        @Override
        public void projectWindowState(Record record, MapValue value) {
            final long count = value.getLong(windowStateNonNullCountSlot);
            if (count != 0) {
                sum = value.getDouble(windowStateSumSlot);
                avg = sum / count;
            } else {
                sum = Double.NaN;
                avg = Double.NaN;
            }
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : AVG_OVER_PARTITION_RANGE_COLUMN_TYPES.getColumnCount();
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The per-partition state is the frame itself: a ring of the (timestamp, value)
            // pairs inside [t - W, t], plus the running sum and count over exactly those
            // pairs. Replaying from the frame's lower edge rebuilds all three, so the values
            // this emits from the output floor onward carry only the documented floating
            // drift of a re-accumulated sum.
            return true;
        }

        /**
         * False: {@link #markPartitionAlive} keeps no checkpoint dirty set.
         */
        @Override
        public boolean isCheckpointDirtyTracked() {
            return false;
        }

        @Override
        public void markPartitionAlive(Record record, boolean isFirstCadenceTouch) {
            // The flag goes unread: this override keeps no checkpoint dirty set, so every seal
            // full-scans it.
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
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), avg);
        }

        @Override
        public void reopen() {
            super.reopen();
            // memory will allocate on first use
            avg = Double.NaN;
            sum = Double.NaN;
            tombstoneCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
            tombstoneCount = 0;
        }

        @Override
        public void resetPartition(Record record) {
            // ANCHOR-driven reset. RANGE-bounded windows reject ANCHOR at
            // CREATE, but a mixed LV with an anchored window in the same
            // function list still dispatches resetPartition to every
            // function. Drop the partition's frame to empty: sum=0,
            // frameSize=0, size=0, firstIdx=0; the ring slot stays allocated
            // and the next row writes from index 0.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putDouble(0, 0.0);
                value.putLong(1, 0L);
                // slot 2 (startOffset) stays — the ring slab is reused.
                value.putLong(3, 0L);
                // slot 4 (capacity) stays.
                value.putLong(5, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        /**
         * The in-RAM whole-state form, used by
         * {@link io.questdb.cairo.lv.LiveViewFunctionSnapshot} to clone a partition
         * into an out-of-order repair's scratch overlay. The durable checkpoint
         * uses the chunked ring form instead, which shares pages across roots -
         * sharing a scratch clone has nothing to share with. Both carry the same
         * six map slots, so a state-layout change must move both together.
         */
        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final double partitionSum = source.getDouble(offset);
            offset += Double.BYTES;
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                memory.putLong(newStartOffset + i * RECORD_SIZE, source.getLong(offset));
                offset += Long.BYTES;
                memory.putDouble(newStartOffset + i * RECORD_SIZE + Long.BYTES, source.getDouble(offset));
                offset += Double.BYTES;
            }
            value.putDouble(0, partitionSum);
            value.putLong(1, frameSize);
            value.putLong(2, newStartOffset);
            value.putLong(3, size);
            value.putLong(4, capacity);
            value.putLong(5, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint avg RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putDouble(0, Double.longBitsToDouble(source.getScalarBits()));
            value.putLong(1, source.getFrameSize());
            value.putLong(2, newStartOffset);
            value.putLong(3, size);
            value.putLong(4, capacity);
            value.putLong(5, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        /**
         * The in-RAM whole-state form. See
         * {@link #restoreCheckpointState(LiveViewStatePageReader, long, MapValue)}
         * for why it stands beside the chunked ring form.
         */
        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putDouble(value.getDouble(0));
            sink.putLong(value.getLong(1));
            final long startOffset = value.getLong(2);
            final long size = value.getLong(3);
            final long capacity = value.getLong(4);
            final long firstIdx = value.getLong(5);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long idx = (firstIdx + i) % capacity;
                sink.putLong(memory.getLong(startOffset + idx * RECORD_SIZE));
                sink.putDouble(memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES));
            }
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            sink.putScalarState(Double.doubleToRawLongBits(value.getDouble(0)), value.getLong(1));
            final long startOffset = value.getLong(2);
            final long size = value.getLong(3);
            final long capacity = value.getLong(4);
            final long firstIdx = value.getLong(5);
            for (long i = 0; i < size; i++) {
                final long idx = (firstIdx + i) % capacity;
                sink.putRow(
                        memory.getLong(startOffset + idx * RECORD_SIZE),
                        Double.doubleToRawLongBits(memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES))
                );
            }
        }

        @Override
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        /**
         * Writes restored ring rows straight into the partition's freshly sized
         * slab. Reused across partitions so a restore that walks thousands of them
         * allocates nothing per partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long valueBits) {
                final double value = Double.longBitsToDouble(valueBits);
                // The avg/sum ring never stores a null (computeNext excludes them),
                // so a non-finite value here is a corrupt value page. The shared
                // reader admits non-finite values for first/last/nth, so avg
                // re-asserts the invariant it relies on rather than fold garbage
                // into the running sum.
                if (!Numbers.isFinite(value)) {
                    throw CairoException.critical(0)
                            .put("live view checkpoint avg RANGE ring value is not finite");
                }
                memory.putLong(startOffset + rows * RECORD_SIZE, timestamp);
                memory.putDouble(startOffset + rows * RECORD_SIZE + Long.BYTES, value);
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" range between ");
            if (frameLoBounded) {
                sink.val(maxDiff);
            } else {
                sink.val("unbounded");
            }
            sink.val(" preceding and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            // Bound or not, the arena goes back to the start: the group's map is cleared by the
            // same toTop, so every partition allocates a ring again on its first row and nothing
            // addresses what this drops.
            memory.truncate();
            freeList.clear();
            tombstoneCount = 0;
        }

        @Override
        public Function windowAccumulatorArgument() {
            return arg;
        }

        /**
         * The bounded-RANGE running {@code (sum, count)} over the frame's own values. Separate from
         * the bounded-ROWS family and from the cumulative one for the reason its javadoc gives -
         * the ring it addresses is resizable and holds timestamps beside the values - and reported
         * by {@code sum} over the same frame too, which is this class with a different output.
         */
        @Override
        public int windowAccumulatorFamily() {
            return WindowAccumulatorDescriptor.FAMILY_DOUBLE_RANGE_SUM_COUNT;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_AVG;
        }
    }

    // handles avg() over (partition by x [order by o] rows between y and z)
    // removable cumulative aggregation
    static class AvgOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction, KeyRunWindowFunction, ReplayableWindowFunction {
        // A run keeps its frame in a heap ring of bufferSize values; a frame larger than this
        // stays on the map path.
        private static final int KEY_RUN_MAX_BUFFER_SIZE = 1 << 16;

        //number of values we need to keep to compute over frame
        // (can be bigger than frame because we've to buffer values between rowsHi and current row )
        private final int bufferSize;

        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        private final int frameSize;
        // Where the value entering the frame sits, counted from the ring's oldest cell, when the
        // frame's high bound lags the current row. One more than the unfused reading of the same
        // thing for a bounded low bound, because the fused ring holds one cell more - see
        // fusedRingSize. Always below fusedRingSize: a frame is at most as long as the buffer it
        // is read out of, and validate() admits no high bound above the current row here, so
        // accumulateWindowState wraps with a compare rather than a modulo.
        private final int fusedEnteringOffset;
        // The fused ring's length. It is the unfused bufferSize plus the one cell a deferred
        // subtraction needs: a bound contributor leaves the current frame's total in the map
        // value and drops the value leaving the frame on the row that actually drops it, so that
        // value has to survive one row longer than the unfused ring keeps it. Only where the low
        // bound is bounded - with nothing ever leaving the frame there is nothing to defer.
        private final int fusedRingSize;
        // holds fixed-size ring buffers of double values
        private final MemoryARW memory;
        // Deep copy of the partition-by key column types. The factory's
        // partitionByKeyTypes buffer is reused across compiles; keeping a copy
        // here outlives that lifetime for the snapshot codec.
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        // Full value-layout (including tombstone slot) for the snapshot codec.
        // Null for non-live-view compiles.
        private final ArrayColumnTypes mapValueTypes;
        // Value-slot index of the per-partition tombstone byte; -1 outside LV.
        protected double sum;
        private double avg;
        // The state of a key run, see KeyRunWindowFunction: the partition's map value and ring,
        // held here instead. Ring cells are indexed like the map path's native ring.
        private long keyRunCount;
        private int keyRunLoIdx;
        private boolean keyRunOpen;
        private double[] keyRunRing;
        private double keyRunSum;
        // The two ring slots of the group's fused map value, or -1 when this function owns its
        // state. Installed by bindWindowStateSlots and cleared the same way.
        private int windowStateRingIndexSlot = -1;
        private int windowStateRingOffsetSlot = -1;
        // Single-writer (refresh worker), not volatile.

        public AvgOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);

            if (rowsLo > Long.MIN_VALUE) {
                frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
                bufferSize = (int) Math.abs(rowsLo);
                frameLoBounded = true;
            } else {
                frameSize = 1;
                bufferSize = (int) Math.abs(rowsHi);
                frameLoBounded = false;
            }
            frameIncludesCurrentValue = rowsHi == 0;
            fusedRingSize = bufferSize + (frameLoBounded ? 1 : 0);
            fusedEnteringOffset = frameSize - 1 + (frameLoBounded ? 1 : 0);

            this.memory = memory;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 4;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        /**
         * Absorbs one row into the group's bounded frame, leaving the frame's own total and
         * count in the slice for every projection on it to read.
         * <p>
         * The arithmetic is {@link #computeNext(Record)}'s with the subtraction moved: where the
         * unfused row ends by dropping the value that leaves the frame <b>next</b> - which is
         * what leaves its slot holding a total no output ever emits - this one starts by
         * dropping the value that has just left. The two operations and their order are
         * identical, so the fused and unfused answers agree bit for bit, and the price is the one
         * extra ring cell that lets the departing value survive the row it is needed on.
         * <p>
         * The ring is this function's own arena and this method is the only thing that writes to
         * it: a component has exactly one contributor, so the group's other projections read the
         * slice and never the frame.
         */
        @Override
        public void accumulateWindowState(Record record, MapValue value) {
            final double d = arg.getDouble(record);
            long ringOffset = value.getLong(windowStateRingOffsetSlot);
            final long loIdx;
            double sum;
            long count;
            if (ringOffset == WindowAccumulatorDescriptor.RING_STATE_UNALLOCATED) {
                // The group put the slice to identity and the ring's address is the one field it
                // could not fill, so this is the partition's first row and the ring is ours to
                // allocate. NaN in every cell is "no value here yet", which the contribution
                // predicate refuses exactly as it refuses a null argument.
                ringOffset = memory.appendAddressFor((long) fusedRingSize * Double.BYTES) - memory.getPageAddress(0);
                for (int i = 0; i < fusedRingSize; i++) {
                    memory.putDouble(ringOffset + (long) i * Double.BYTES, Double.NaN);
                }
                value.putLong(windowStateRingOffsetSlot, ringOffset);
                loIdx = 0;
                if (frameIncludesCurrentValue && Numbers.isFinite(d)) {
                    // Assigned rather than added to the identity zero, which is what the unfused
                    // first row does - and the difference is observable: 0.0 + -0.0 is 0.0.
                    sum = d;
                    count = 1;
                } else {
                    sum = 0.0;
                    count = 0;
                }
            } else {
                loIdx = value.getLong(windowStateRingIndexSlot);
                assert loIdx >= 0 && loIdx < fusedRingSize;
                sum = value.getDouble(windowStateSumSlot);
                count = value.getLong(windowStateNonNullCountSlot);
                if (frameLoBounded) {
                    // The oldest cell holds the value the frame dropped between the previous row
                    // and this one. Nothing leaves an unbounded low bound, which is why such a
                    // frame needs no extra cell either.
                    final double leaving = memory.getDouble(ringOffset + loIdx * Double.BYTES);
                    if (Numbers.isFinite(leaving)) {
                        sum -= leaving;
                        count--;
                    }
                }
                // A compare and a subtract rather than a divide, on a row's own path. Both
                // terms are below fusedRingSize, so one wrap is the most the sum can need:
                // the slot is written reduced below and by nothing else, and a frame whose
                // high bound lags the current row by fusedEnteringOffset rows is at most as
                // long as the ring it is buffered in - which is what the extra cell of a
                // bounded low bound leaves room for. An unbounded low bound reads the oldest
                // cell itself, at offset zero.
                long enteringIdx = loIdx + fusedEnteringOffset;
                if (enteringIdx >= fusedRingSize) {
                    enteringIdx -= fusedRingSize;
                }
                final double entering = frameIncludesCurrentValue
                        ? d
                        : memory.getDouble(ringOffset + enteringIdx * Double.BYTES);
                if (Numbers.isFinite(entering)) {
                    sum += entering;
                    count++;
                }
            }
            value.putDouble(windowStateSumSlot, sum);
            value.putLong(windowStateNonNullCountSlot, count);
            // The current row's value takes the cell the departing one has now been accounted
            // for, and the oldest cell moves on to what the next row will drop. Stored reduced,
            // which is what lets the reads above skip the divide.
            memory.putDouble(ringOffset + loIdx * Double.BYTES, d);
            final long nextLoIdx = loIdx + 1;
            value.putLong(windowStateRingIndexSlot, nextLoIdx == fusedRingSize ? 0 : nextLoIdx);
        }

        @Override
        public void bindWindowStateSlots(@Nullable WindowAccumulatorProjection projection) {
            super.bindWindowStateSlots(projection);
            this.windowStateRingIndexSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_RING_INDEX);
            this.windowStateRingOffsetSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_RING_OFFSET);
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            if (isWindowStateOwned()) {
                // The group absorbed this row into its one accumulator and materialized the
                // projection before the cursor got here.
                return;
            }
            // map stores:
            // 0 - sum, never store NaN in it
            // 1 - current number of non-null rows in frame
            // 2 - (0-based) index of oldest value [0, bufferSize]
            // 3 - native array start offset (relative to memory address)
            // we keep nulls in window and reject them when computing avg

            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            long count;
            double sum;
            long loIdx;//current index of lo frame value ('oldest')
            long startOffset;
            double d = arg.getDouble(record);

            if (value.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    value.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Double.BYTES) - memory.getPageAddress(0);
                if (frameIncludesCurrentValue && Numbers.isFinite(d)) {
                    sum = d;
                    count = 1;
                    avg = d;
                    this.sum = d;
                } else {
                    sum = 0.0;
                    avg = Double.NaN;
                    this.sum = Double.NaN;
                    count = 0;
                }

                for (int i = 0; i < bufferSize; i++) {
                    memory.putDouble(startOffset + (long) i * Double.BYTES, Double.NaN);
                }
            } else {
                sum = value.getDouble(0);
                count = value.getLong(1);
                loIdx = value.getLong(2);
                startOffset = value.getLong(3);

                //compute value using top frame element (that could be current or previous row)
                double hiValue = frameIncludesCurrentValue ? d : memory.getDouble(startOffset + ((loIdx + frameSize - 1) % bufferSize) * Double.BYTES);
                if (Numbers.isFinite(hiValue)) {
                    count++;
                    sum += hiValue;
                }

                //here sum is correct for current row
                if (count != 0) {
                    avg = sum / count;
                    this.sum = sum;
                } else {
                    avg = Double.NaN;
                    this.sum = Double.NaN;
                }


                if (frameLoBounded) {
                    //remove the oldest element
                    double loValue = memory.getDouble(startOffset + loIdx * Double.BYTES);
                    if (Numbers.isFinite(loValue)) {
                        sum -= loValue;
                        count--;
                    }
                }
            }

            value.putDouble(0, sum);
            value.putLong(1, count);
            value.putLong(2, (loIdx + 1) % bufferSize);
            value.putLong(3, startOffset);//not necessary because it doesn't change
            memory.putDouble(startOffset + loIdx * Double.BYTES, d);
        }

        @Override
        public Function getKeyRunArgument() {
            return arg;
        }

        @Override
        public boolean isKeyRunSupported() {
            return !liveView && bufferSize > 0 && bufferSize <= KEY_RUN_MAX_BUFFER_SIZE;
        }

        /**
         * {@link #computeNext(Record)} for the next row of the run's partition, with the map
         * value's four fields and the native ring held in fields: the same operations on the same
         * values in the same order, so the same bits.
         */
        @Override
        public void keyRunNext(Record record) {
            replayNext(arg.getDouble(record));
        }

        @Override
        public double getReplayedValue() {
            return getDouble(null);
        }

        /**
         * A replay is a key run (see {@link #keyRunNext}) whose values another thread read: the
         * same arithmetic in fields, bit for bit {@link #computeNext(Record)}'s and the fused
         * group's.
         */
        @Override
        public boolean isReplayable() {
            return isKeyRunSupported();
        }

        @Override
        public void replayKeyStart() {
            keyRunStart();
        }

        /**
         * The row went through the map, or the group, which the run's fields do not see: they
         * take it too. Both leave the same value in {@code avg} and {@code sum}.
         */
        @Override
        public void replayPrefixRow(Record record) {
            replayNext(arg.getDouble(record));
        }

        @Override
        public void replayNext(double d) {
            final double[] ring = keyRunRing;
            final int loIdx;
            if (!keyRunOpen) {
                // the partition's first row: computeNext's value.isNew() branch
                keyRunOpen = true;
                loIdx = 0;
                Arrays.fill(ring, Double.NaN);
                if (frameIncludesCurrentValue && Numbers.isFinite(d)) {
                    keyRunSum = d;
                    keyRunCount = 1;
                    avg = d;
                    this.sum = d;
                } else {
                    keyRunSum = 0.0;
                    keyRunCount = 0;
                    avg = Double.NaN;
                    this.sum = Double.NaN;
                }
            } else {
                loIdx = keyRunLoIdx;
                double sum = keyRunSum;
                long count = keyRunCount;
                final double hiValue;
                if (frameIncludesCurrentValue) {
                    hiValue = d;
                } else {
                    // (loIdx + frameSize - 1) % bufferSize, with both terms below bufferSize
                    int hiIdx = loIdx + frameSize - 1;
                    if (hiIdx >= bufferSize) {
                        hiIdx -= bufferSize;
                    }
                    hiValue = ring[hiIdx];
                }
                if (Numbers.isFinite(hiValue)) {
                    count++;
                    sum += hiValue;
                }
                if (count != 0) {
                    avg = sum / count;
                    this.sum = sum;
                } else {
                    avg = Double.NaN;
                    this.sum = Double.NaN;
                }
                if (frameLoBounded) {
                    final double loValue = ring[loIdx];
                    if (Numbers.isFinite(loValue)) {
                        sum -= loValue;
                        count--;
                    }
                }
                keyRunSum = sum;
                keyRunCount = count;
            }
            ring[loIdx] = d;
            final int nextLoIdx = loIdx + 1;
            keyRunLoIdx = nextLoIdx == bufferSize ? 0 : nextLoIdx;
        }

        @Override
        public void keyRunStart() {
            keyRunOpen = false;
            if (keyRunRing == null) {
                keyRunRing = new double[bufferSize];
            }
        }

        @Override
        public double getDouble(Record rec) {
            return avg;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        /**
         * Reads the frame the group's contributor left in the slice. The same two fields and the
         * same empty test a cumulative {@code avg} reads, because the contributor leaves the
         * current frame's total and count there rather than the carry the unfused row ends on.
         * <p>
         * Both scalars are materialized because {@code sum} over the same frame is this class
         * with a different reading of them, exactly as it is on the unfused path.
         */
        @Override
        public void projectWindowState(Record record, MapValue value) {
            final long count = value.getLong(windowStateNonNullCountSlot);
            if (count != 0) {
                sum = value.getDouble(windowStateSumSlot);
                avg = sum / count;
            } else {
                sum = Double.NaN;
                avg = Double.NaN;
            }
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : AVG_OVER_PARTITION_ROWS_COLUMN_TYPES.getColumnCount();
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own N values and the sum/count accumulate over
            // exactly those, so a warm-up of N predecessors reconstructs the state. The ring
            // starts at a different rotation than a whole-history recompute leaves it at,
            // which the contract allows: the values it emits are the same, up to the
            // documented floating drift.
            return true;
        }

        /**
         * False: {@link #markPartitionAlive} keeps no checkpoint dirty set.
         */
        @Override
        public boolean isCheckpointDirtyTracked() {
            return false;
        }

        @Override
        public void markPartitionAlive(Record record, boolean isFirstCadenceTouch) {
            // The flag goes unread: this override keeps no checkpoint dirty set, so every seal
            // full-scans it.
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
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), avg);
        }

        @Override
        public void reopen() {
            super.reopen();
            tombstoneCount = 0;
            // memory will allocate on first use
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            tombstoneCount = 0;
        }

        @Override
        public void resetPartition(Record record) {
            // ANCHOR-driven reset. Drop the partition's bounded-ROWS frame to
            // empty: sum=0, count=0, loIdx=0, ring slots back to NaN so the
            // next row in the new anchor bucket re-anchors cleanly. The ring's
            // startOffset (slot 3) stays allocated and the next row's write
            // reuses it from index 0.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                final long startOffset = value.getLong(3);
                value.putDouble(0, 0.0);
                value.putLong(1, 0L);
                value.putLong(2, 0L);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putDouble(startOffset + (long) i * Double.BYTES, Double.NaN);
                }
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long ringBytes = (long) bufferSize * Double.BYTES;
            final double partitionSum = source.getDouble(offset);
            offset += Double.BYTES;
            final long partitionCountVal = source.getLong(offset);
            offset += Long.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                memory.putDouble(newStartOffset + (long) i * Double.BYTES, source.getDouble(offset));
                offset += Double.BYTES;
            }
            value.putDouble(0, partitionSum);
            value.putLong(1, partitionCountVal);
            value.putLong(2, loIdx);
            value.putLong(3, newStartOffset);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putDouble(value.getDouble(0));
            sink.putLong(value.getLong(1));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(3);
            for (int i = 0; i < bufferSize; i++) {
                sink.putDouble(memory.getDouble(startOffset + (long) i * Double.BYTES));
            }
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());

            sink.val(" rows between ");
            if (frameLoBounded) {
                sink.val(bufferSize);
            } else {
                sink.val("unbounded");
            }
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(bufferSize - frameSize).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            // Bound or not, the ring goes back to the start of the arena: the group's map is
            // cleared by the same toTop, so every partition allocates a ring again on its first
            // row and nothing addresses what this drops.
            memory.truncate();
            tombstoneCount = 0;
        }

        @Override
        public Function windowAccumulatorArgument() {
            return arg;
        }

        /**
         * The bounded-ROWS running {@code (sum, count)} over the frame's own values. Separate
         * from the cumulative family for the reason its javadoc gives - the state continues into
         * a ring this function owns - and reported by {@code sum} over the same frame too, which
         * is this class with a different output.
         */
        @Override
        public int windowAccumulatorFamily() {
            return WindowAccumulatorDescriptor.FAMILY_DOUBLE_ROWS_SUM_COUNT;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_AVG;
        }
    }

    // Handles avg() over ([order by ts] range between [unbounded | x] preceding and [ x preceding | current row ] ); no partition by key
    // When lower bound is unbounded we add but immediately discard any values that enter the frame so buffer should only contain values
    // between upper bound and current row's value .
    static class AvgOverRangeFrameFunction extends BaseWindowFunction implements Reopenable, WindowDoubleFunction {
        private static final int RECORD_SIZE = Long.BYTES + Double.BYTES;
        private final boolean frameLoBounded;
        private final long initialCapacity;
        private final long maxDiff;
        // holds resizable ring buffers
        // actual frame data - [timestamp, value] pairs - is stored in mem at [ offset + first_idx*16, offset + last_idx*16]
        // note: we ignore nulls to reduce memory usage
        private final MemoryARW memory;
        private final long minDiff;
        private final int timestampIndex;
        protected double externalSum;
        private double avg;
        private long capacity;
        private long firstIdx;
        private long frameSize;
        private long size;
        private long startOffset;
        private double sum;

        public AvgOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx
        ) {
            this(
                    rangeLo,
                    rangeHi,
                    arg,
                    configuration.getSqlWindowStorePageSize() / RECORD_SIZE,
                    Vm.getCARWInstance(
                            configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(),
                            MemoryTag.NATIVE_CIRCULAR_BUFFER
                    ),
                    timestampIdx
            );
        }

        public AvgOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                long initialCapacity,
                MemoryARW memory,
                int timestampIdx
        ) {
            super(arg);
            this.initialCapacity = initialCapacity;
            this.memory = memory;
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Long.MAX_VALUE; // maxDiff must be used only if frameLoBounded
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;

            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            firstIdx = 0;
            frameSize = 0;
            sum = 0.0;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            long timestamp = record.getTimestamp(timestampIndex);
            double d = arg.getDouble(record);

            long newFirstIdx = firstIdx;

            if (frameLoBounded) {
                // find new bottom border of range frame and remove unneeded elements
                for (long i = 0, n = size; i < n; i++) {
                    long idx = (firstIdx + i) % capacity;
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        // if rangeHi < 0, some elements from the window can be not in the frame
                        if (frameSize > 0) {
                            double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            sum -= val;
                            frameSize--;
                        }
                        newFirstIdx = (idx + 1) % capacity;
                        size--;
                    } else {
                        break;
                    }
                }
            }
            firstIdx = newFirstIdx;

            // add new element if not null
            if (Numbers.isFinite(d)) {
                if (size == capacity) { //buffer full
                    long newAddress = memory.appendAddressFor((capacity << 1) * RECORD_SIZE);
                    // call above can end up resizing and thus changing memory start address
                    long oldAddress = memory.getPageAddress(0) + startOffset;

                    if (firstIdx == 0) {
                        Vect.memcpy(newAddress, oldAddress, size * RECORD_SIZE);
                    } else {
                        firstIdx %= size;
                        //we can't simply copy because that'd leave a gap in the middle
                        long firstPieceSize = (size - firstIdx) * RECORD_SIZE;
                        Vect.memcpy(newAddress, oldAddress + firstIdx * RECORD_SIZE, firstPieceSize);
                        Vect.memcpy(newAddress + firstPieceSize, oldAddress, firstIdx * RECORD_SIZE);
                        firstIdx = 0;
                    }

                    startOffset = newAddress - memory.getPageAddress(0);
                    capacity <<= 1;
                }

                // add element to buffer
                memory.putLong(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE, timestamp);
                memory.putDouble(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE + Long.BYTES, d);
                size++;
            }

            // find new top border of range frame and add new elements
            if (frameLoBounded) {
                for (long i = frameSize, n = size; i < n; i++) {
                    long idx = (firstIdx + i) % capacity;
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);

                    if (diff <= maxDiff && diff >= minDiff) {
                        double value = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                        sum += value;
                        frameSize++;
                    } else {
                        break;
                    }
                }
            } else {
                newFirstIdx = firstIdx;
                for (long i = 0, n = size; i < n; i++) {
                    long idx = (firstIdx + i) % capacity;
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                        sum += val;
                        frameSize++;
                        newFirstIdx = (idx + 1) % capacity;
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = newFirstIdx;
            }
            if (frameSize != 0) {
                avg = sum / frameSize;
                externalSum = sum;

            } else {
                avg = Double.NaN;
                externalSum = Double.NaN;
            }
        }

        @Override
        public double getDouble(Record rec) {
            return avg;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), avg);
        }

        @Override
        public void reopen() {
            avg = Double.NaN;
            externalSum = Double.NaN;
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            sum = 0.0;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(')');
            sink.val(" over (");
            sink.val("range between ");
            if (frameLoBounded) {
                sink.val(maxDiff);
            } else {
                sink.val("unbounded");
            }
            sink.val(" preceding and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            avg = Double.NaN;
            externalSum = Double.NaN;
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            sum = 0.0;
        }
    }

    // Handles avg() over ([order by o] rows between y and z); there's no partition by.
    // Removable cumulative aggregation.
    static class AvgOverRowsFrameFunction extends BaseWindowFunction implements Reopenable, WindowDoubleFunction, ReplayableWindowFunction {
        private final MemoryARW buffer;
        private final int bufferSize;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        private final int frameSize;
        protected double externalSum = 0;
        private double avg = 0;
        private long count = 0;
        // the next row is the first since toTop(), see adoptPartitionedArithmetic()
        private boolean firstRow = true;
        private int loIdx = 0;
        // whether a first row sets the sum, as AvgOverPartitionRowsFrameFunction does
        private boolean partitionedFirstRow;
        private double sum = 0.0;

        public AvgOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory) {
            super(arg);

            assert rowsLo != Long.MIN_VALUE || rowsHi != 0; // use AvgOverUnboundedRowsFrameFunction in case of (Long.MIN_VALUE, 0) range
            if (rowsLo > Long.MIN_VALUE) {
                frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
                bufferSize = (int) Math.abs(rowsLo);//number of values we need to keep to compute over frame
                frameLoBounded = true;
            } else {
                frameSize = (int) Math.abs(rowsHi);
                bufferSize = frameSize;
                frameLoBounded = false;
            }

            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
        }

        /**
         * A partition's first row sets the sum to its value, as
         * {@link AvgOverPartitionRowsFrameFunction} does, rather than adding it to 0.0: the two
         * differ for -0.0, which 0.0 + -0.0 turns into 0.0. Every later row is the same arithmetic
         * in both.
         */
        @Override
        public void adoptPartitionedArithmetic() {
            partitionedFirstRow = true;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            replayNext(arg.getDouble(record));
        }

        @Override
        public double getReplayedValue() {
            return getDouble(null);
        }

        @Override
        public boolean isReplayable() {
            return true;
        }

        @Override
        public void replayKeyStart() {
            toTop();
        }

        @Override
        public void replayPrefixRow(Record record) {
            // computeNext() replays: the function's state is the replay's
        }

        @Override
        public void replayNext(double d) {
            if (firstRow) {
                firstRow = false;
                if (partitionedFirstRow) {
                    // AvgOverPartitionRowsFrameFunction.computeNext's value.isNew() branch
                    if (frameIncludesCurrentValue && Numbers.isFinite(d)) {
                        sum = d;
                        count = 1;
                        avg = d;
                        externalSum = d;
                    } else {
                        avg = Double.NaN;
                        externalSum = Double.NaN;
                    }
                    buffer.putDouble((long) loIdx * Double.BYTES, d);
                    loIdx = (loIdx + 1) % bufferSize;
                    return;
                }
            }
            //compute value using top frame element (that could be current or previous row)
            double hiValue = d;
            if (frameLoBounded && !frameIncludesCurrentValue) {
                hiValue = buffer.getDouble((long) ((loIdx + frameSize - 1) % bufferSize) * Double.BYTES);
            } else if (!frameLoBounded && !frameIncludesCurrentValue) {
                hiValue = buffer.getDouble((long) (loIdx % bufferSize) * Double.BYTES);
            }
            if (Numbers.isFinite(hiValue)) {
                sum += hiValue;
                count++;
            }
            if (count != 0) {
                avg = sum / count;
                externalSum = sum;
            } else {
                avg = Double.NaN;
                externalSum = Double.NaN;
            }


            if (frameLoBounded) {
                //remove the oldest element with newest
                double loValue = buffer.getDouble((long) loIdx * Double.BYTES);
                if (Numbers.isFinite(loValue)) {
                    sum -= loValue;
                    count--;
                }
            }

            //overwrite oldest element
            buffer.putDouble((long) loIdx * Double.BYTES, d);
            loIdx = (loIdx + 1) % bufferSize;
        }

        @Override
        public double getDouble(Record rec) {
            return avg;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), avg);
        }

        @Override
        public void reopen() {
            avg = 0;
            count = 0;
            firstRow = true;
            loIdx = 0;
            sum = 0.0;
            initBuffer();
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            avg = 0;
            count = 0;
            firstRow = true;
            loIdx = 0;
            sum = 0.0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(')');
            sink.val(" over (");
            sink.val(" rows between ");
            if (frameLoBounded) {
                sink.val(bufferSize);
            } else {
                sink.val("unbounded");
            }
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(bufferSize - frameSize).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            avg = 0;
            count = 0;
            firstRow = true;
            loIdx = 0;
            sum = 0.0;
            initBuffer();
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putDouble((long) i * Double.BYTES, Double.NaN);
            }
        }
    }

    // Handles:
    // - avg(a) over (partition by x rows between unbounded preceding and current row)
    // - avg(a) over (partition by x order by ts range between unbounded preceding and current row)
    // Doesn't require value buffering.
    static class AvgOverUnboundedPartitionRowsFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {
        private final CairoConfiguration configuration;
        // Stable snapshot of the partition-by key column types, taken at
        // construction. The factory passes the live WindowContext buffer
        // which it reuses across window-function compiles; the function's
        // own copy keeps the types available after compilation has moved
        // on (live-view snapshot, partition-state eviction).
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        // Full value layout (including tombstone slot) for the
        // newCompactionScratch() scratch Map used by the frontier sweep. Null
        // outside live-view mode.
        private final ArrayColumnTypes mapValueTypes;
        // Value-slot index of the per-partition tombstone byte; -1 outside LV.
        private double avg;
        // Single-writer (refresh worker), not volatile.

        public AvgOverUnboundedPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                Function arg,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(i));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = AVG_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(AVG_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 2;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        @Override
        public void accumulateWindowState(Record record, MapValue value) {
            final double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                value.putDouble(windowStateSumSlot, value.getDouble(windowStateSumSlot) + d);
                value.putLong(windowStateNonNullCountSlot, value.getLong(windowStateNonNullCountSlot) + 1);
            }
        }

        @Override
        public void computeNext(Record record) {
            if (isWindowStateOwned()) {
                // The window absorbed this row into the group's one accumulator and
                // materialized the projection before the cursor got here.
                return;
            }
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            double sum;
            long count;

            if (value.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    value.putByte(tombstoneValueIndex, (byte) 0);
                }
                sum = 0;
                count = 0;
            } else {
                sum = value.getDouble(0);
                count = value.getLong(1);
            }

            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                sum += d;
                count++;
            }

            value.putDouble(0, sum);
            value.putLong(1, count);
            avg = count != 0 ? sum / count : Double.NaN;
        }

        @Override
        public double getDouble(Record rec) {
            return avg;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public void projectWindowState(Record record, MapValue value) {
            final long count = value.getLong(windowStateNonNullCountSlot);
            avg = count != 0 ? value.getDouble(windowStateSumSlot) / count : Double.NaN;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : AVG_COLUMN_TYPES.getColumnCount();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), avg);
        }

        @Override
        public void reopen() {
            super.reopen();
            tombstoneCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            tombstoneCount = 0;
        }

        @Override
        public void resetPartition(Record record) {
            if (isWindowStateOwned()) {
                // The window zeroes the component in the fused value it has already
                // loaded, so the crossing costs no probe of this function's own.
                return;
            }
            // ANCHOR-driven reset. Zero the [sum, count] slots; next
            // computeNext reads sum=0, count=0 and re-anchors on the post-reset row.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putDouble(0, 0.0);
                value.putLong(1, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            value.putDouble(0, source.getDouble(offset));
            offset += Double.BYTES;
            value.putLong(1, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public Function windowAccumulatorArgument() {
            return arg;
        }

        /**
         * The running {@code (sum, nonNullCount)} pair, which is the same accumulator a
         * DOUBLE {@code sum} over the same window and argument maintains. The two differ
         * only in what they project out of it.
         */
        @Override
        public int windowAccumulatorFamily() {
            return WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_AVG;
        }

        /**
         * The image is {@code (sum, nonNullCount)}; an unbounded frame start retains no rows.
         */
        @Override
        public int checkpointStateFixedLength() {
            return Double.BYTES + Long.BYTES;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putDouble(value.getDouble(0));
            sink.putLong(value.getLong(1));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(NAME);
            sink.val('(').val(arg).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            tombstoneCount = 0;
        }
    }

    // Handles avg() over (rows between unbounded preceding and current row); there's no partition by.
    static class AvgOverUnboundedRowsFrameFunction extends BaseWindowFunction implements WindowDoubleFunction {

        private double avg;
        private long count = 0;
        private double sum = 0.0;

        public AvgOverUnboundedRowsFrameFunction(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(Record record) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                sum += d;
                count++;
            }

            avg = count != 0 ? sum / count : Double.NaN;
        }

        @Override
        public double getDouble(Record rec) {
            return avg;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), avg);
        }

        @Override
        public void reset() {
            super.reset();
            avg = Double.NaN;
            count = 0;
            sum = 0.0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(NAME);
            sink.val('(').val(arg).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();

            avg = Double.NaN;
            count = 0;
            sum = 0.0;
        }
    }

    // avg() over () - empty clause, no partition by no order by, no frame == default frame
    static class AvgOverWholeResultSetFunction extends BaseWindowFunction implements WindowDoubleFunction {
        private double avg;
        private long count;
        private double sum;

        public AvgOverWholeResultSetFunction(Function arg) {
            super(arg);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                sum += d;
                count++;
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), avg);
        }

        @Override
        public void preparePass2() {
            avg = count > 0 ? sum / count : Double.NaN;
        }

        @Override
        public void reset() {
            super.reset();
            avg = Double.NaN;
            count = 0;
            sum = 0.0;
        }

        @Override
        public void toTop() {
            super.toTop();

            avg = Double.NaN;
            count = 0;
            sum = 0.0;
        }
    }

    static {
        AVG_COLUMN_TYPES = new ArrayColumnTypes();
        AVG_COLUMN_TYPES.add(ColumnType.DOUBLE);
        AVG_COLUMN_TYPES.add(ColumnType.LONG);

        AVG_COLUMN_TYPES_LV = new ArrayColumnTypes();
        AVG_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // sum
        AVG_COLUMN_TYPES_LV.add(ColumnType.LONG);   // count
        AVG_COLUMN_TYPES_LV.add(ColumnType.BYTE);   // tombstone (anchor-driven compaction)

        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES = new ArrayColumnTypes();
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.DOUBLE);// current frame sum
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);  // number of (non-null) values in current frame
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);  // native array start offset, requires updating on resize
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // native buffer size
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // native buffer capacity
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // index of first buffered element

        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV = new ArrayColumnTypes();
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.DOUBLE);// current frame sum
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);  // number of (non-null) values in current frame
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);  // native array start offset
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);  // native buffer size
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);  // native buffer capacity
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);  // index of first buffered element
        AVG_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.BYTE);  // tombstone (anchor-driven compaction)

        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES = new ArrayColumnTypes();
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.DOUBLE);// sum
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG);// current frame size
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG);// position of current oldest element
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG);// start offset of native array

        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV = new ArrayColumnTypes();
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.DOUBLE);// sum
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.LONG);// current frame size
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.LONG);// position of current oldest element
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.LONG);// start offset of native array
        AVG_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.BYTE);// tombstone (anchor-driven compaction)
    }
}
