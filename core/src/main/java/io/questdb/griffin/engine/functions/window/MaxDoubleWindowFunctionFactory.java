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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.lv.LiveViewCheckpointRangeRingStateReader;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSource;
import io.questdb.cairo.lv.LiveViewSnapshotKeyCodec;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowAccumulatorDescriptor;
import io.questdb.griffin.engine.window.WindowAccumulatorProjection;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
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

public class MaxDoubleWindowFunctionFactory extends AbstractWindowFunctionFactory {

    public static final DoubleComparator GREATER_THAN = (a, b) -> Double.compare(a, b) > 0;
    public static final ArrayColumnTypes MAX_COLUMN_TYPES;
    public static final ArrayColumnTypes MAX_COLUMN_TYPES_LV;
    public static final ArrayColumnTypes MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES;
    public static final ArrayColumnTypes MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV;
    public static final ArrayColumnTypes MAX_OVER_PARTITION_RANGE_COLUMN_TYPES;
    public static final ArrayColumnTypes MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES;
    public static final ArrayColumnTypes MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV;
    public static final ArrayColumnTypes MAX_OVER_PARTITION_ROWS_COLUMN_TYPES;
    public static final String NAME = "max";
    private static final String SIGNATURE = NAME + "(D)";

    @Override
    public int bindWindow(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return bindStandardFrameWindow(position, windowContext, supportNullsDesc());
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.DOUBLE;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isFrameAggregate() {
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
        validateRowsBounds(windowContext);

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                // moving max over whole partition (no order by, default frame) or (order by, unbounded preceding to unbounded following)
                if (windowContext.isWholePartitionFrame()) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            MAX_COLUMN_TYPES
                    );

                    return new MaxMinOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            GREATER_THAN,
                            NAME
                    );
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            liveView ? MAX_COLUMN_TYPES_LV : MAX_COLUMN_TYPES
                    );

                    return new MaxMinOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            GREATER_THAN,
                            NAME,
                            partitionByKeyTypes,
                            liveView,
                            configuration,
                            WindowAccumulatorDescriptor.FAMILY_DOUBLE_MAX
                    );
                } // range between {unbounded | x} preceding and {x preceding | current row}, except unbounded preceding to current row
                else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }

                    int timestampIndex = windowContext.getTimestampIndex();

                    final boolean liveView = windowContext.isLiveView();
                    Map map = null;
                    MemoryARW mem = null;
                    MemoryARW dequeMem = null;
                    try {
                        final ArrayColumnTypes valueTypes;
                        if (rowsLo == Long.MIN_VALUE) {
                            // An unbounded frame start carries no live-view layout, and needs none:
                            // CREATE refuses every route to it. See MaxMinOverPartitionRangeFrameBase
                            // in MaxMinWindowFunctionFactoryHelper.
                            valueTypes = MAX_OVER_PARTITION_RANGE_COLUMN_TYPES;
                        } else {
                            valueTypes = liveView ? MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV : MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES;
                        }
                        map = MapFactory.createUnorderedMap(
                                configuration,
                                partitionByKeyTypes,
                                valueTypes
                        );
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );
                        if (rowsLo != Long.MIN_VALUE) {
                            dequeMem = Vm.getCARWInstance(
                                    configuration.getSqlWindowStorePageSize(),
                                    configuration.getSqlWindowStoreMaxPages(),
                                    MemoryTag.NATIVE_CIRCULAR_BUFFER
                            );
                        }

                        // moving max over range between timestamp - rowsLo and timestamp + rowsHi (inclusive)
                        return new MaxMinOverPartitionRangeFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                dequeMem,
                                configuration.getSqlWindowInitialRangeBufferSize(),
                                timestampIndex,
                                GREATER_THAN,
                                NAME,
                                partitionByKeyTypes,
                                liveView
                        );
                    } catch (Throwable th) {
                        Misc.free(map);
                        Misc.free(mem);
                        Misc.free(dequeMem);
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
                            liveView ? MAX_COLUMN_TYPES_LV : MAX_COLUMN_TYPES
                    );

                    return new MaxMinOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            GREATER_THAN,
                            NAME,
                            partitionByKeyTypes,
                            liveView,
                            configuration,
                            WindowAccumulatorDescriptor.FAMILY_DOUBLE_MAX
                    );
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, partitionByRecord.getFunctions()));
                    return new MaxMinOverCurrentRowFunction(args.get(0), NAME);
                } // whole partition
                else if (windowContext.isWholePartitionFrame()) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            MAX_COLUMN_TYPES
                    );

                    return new MaxMinOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            GREATER_THAN,
                            NAME
                    );
                }
                //between [unbounded | x] preceding and [x preceding | current row]
                else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = null;
                    MemoryARW mem = null;
                    MemoryARW dequeMem = null;
                    try {
                        final ArrayColumnTypes valueTypes;
                        if (rowsLo == Long.MIN_VALUE) {
                            // An unbounded frame start carries no live-view layout: the parser
                            // turns the shape away at CREATE, so this arm never checkpoints.
                            valueTypes = MAX_OVER_PARTITION_ROWS_COLUMN_TYPES;
                        } else {
                            valueTypes = liveView ? MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV : MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES;
                        }
                        map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, valueTypes);
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );
                        if (rowsLo != Long.MIN_VALUE) {
                            dequeMem = Vm.getCARWInstance(
                                    configuration.getSqlWindowStorePageSize(),
                                    configuration.getSqlWindowStoreMaxPages(),
                                    MemoryTag.NATIVE_CIRCULAR_BUFFER
                            );
                        }

                        // moving max over preceding N rows
                        return new MaxMinOverPartitionRowsFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                dequeMem,
                                GREATER_THAN,
                                NAME,
                                partitionByKeyTypes,
                                liveView
                        );
                    } catch (Throwable th) {
                        Misc.free(map);
                        Misc.free(mem);
                        Misc.free(dequeMem);
                        throw th;
                    }
                }
            }
        } else { // no partition key
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isWholePartitionFrame()) {
                    return new MaxMinOverWholeResultSetFunction(args.get(0), GREATER_THAN, NAME);
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    // same as for rows because calculation stops at current rows even if there are 'equal' following rows
                    return new MaxMinOverUnboundedRowsFrameFunction(args.get(0), GREATER_THAN, NAME);
                } // range between {unbounded | x} preceding and {x preceding | current row}
                else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }

                    int timestampIndex = windowContext.getTimestampIndex();
                    MemoryARW mem = null;
                    MemoryARW dequeMem = null;
                    try {
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );
                        if (rowsLo != Long.MIN_VALUE) {
                            dequeMem = Vm.getCARWInstance(
                                    configuration.getSqlWindowStorePageSize(),
                                    configuration.getSqlWindowStoreMaxPages(),
                                    MemoryTag.NATIVE_CIRCULAR_BUFFER
                            );
                        }
                        // moving max over range between timestamp - rowsLo and timestamp + rowsHi (inclusive)
                        return new MaxMinOverRangeFrameFunction(
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                configuration,
                                mem,
                                dequeMem,
                                timestampIndex,
                                GREATER_THAN,
                                NAME
                        );
                    } catch (Throwable th) {
                        Misc.free(mem);
                        Misc.free(dequeMem);
                        throw th;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                // between unbounded preceding and current row
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new MaxMinOverUnboundedRowsFrameFunction(args.get(0), GREATER_THAN, NAME);
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    return new MaxMinOverCurrentRowFunction(args.get(0), NAME);
                } // whole result set
                else if (windowContext.isWholePartitionFrame()) {
                    return new MaxMinOverWholeResultSetFunction(args.get(0), GREATER_THAN, NAME);
                } // between {unbounded | x} preceding and {x preceding | current row}
                else {
                    MemoryARW mem = Vm.getCARWInstance(
                            configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(),
                            MemoryTag.NATIVE_CIRCULAR_BUFFER
                    );
                    MemoryARW dequeMem = null;
                    if (rowsLo != Long.MIN_VALUE) {
                        dequeMem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );
                    }
                    return new MaxMinOverRowsFrameFunction(
                            args.get(0),
                            rowsLo,
                            rowsHi,
                            mem,
                            dequeMem,
                            GREATER_THAN,
                            NAME
                    );
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    // Avoid autoboxing by not using the Comparator functional interface with generic parameters.
    @FunctionalInterface
    public interface DoubleComparator {
        boolean compare(double a, double b);
    }

    // (rows between current row and current row) processes 1-element-big set, so simply it returns expression value
    static class MaxMinOverCurrentRowFunction extends BaseWindowFunction implements WindowDoubleFunction {

        private final String name;
        private double value;

        MaxMinOverCurrentRowFunction(Function arg, String name) {
            super(arg);
            this.name = name;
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
            return name;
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

    // handles max() over (partition by x)
    // order by is absent so default frame mode includes all rows in partition
    static class MaxMinOverPartitionFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {

        private final DoubleComparator comparator;
        private final String name;

        public MaxMinOverPartitionFunction(Map map,
                                           VirtualRecord partitionByRecord,
                                           RecordSink partitionBySink,
                                           Function arg,
                                           DoubleComparator comparator,
                                           String name) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.name = name;
            this.comparator = comparator;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                partitionByRecord.of(record);
                MapKey key = map.withKey();
                key.put(partitionByRecord, partitionBySink);
                MapValue value = key.createValue();

                if (!value.isNew()) {
                    if (comparator.compare(d, value.getDouble(0))) {
                        value.putDouble(0, d);
                    }
                } else {
                    value.putDouble(0, d);
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();

            double val = value != null ? value.getDouble(0) : Double.NaN;

            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), val);
        }
    }

    // Handles max() over (partition by x order by ts range between {unbounded | y} preceding and {z preceding | current row})
    // Removable cumulative aggregation with timestamp & value stored in resizable ring buffers
    // When the lower bound is unbounded, we only need to keep one maximum value in history.
    // However, when the lower bound is not unbounded, we need a monotonically deque to maintain the history of records.
    public static class MaxMinOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {

        private static final int DEQUE_RECORD_SIZE = Double.BYTES;
        private static final int RECORD_SIZE = Long.BYTES + Double.BYTES;
        private final DoubleComparator comparator;
        private final LongList dequeFreeList = new LongList();
        private final int dequeInitialBufferSize;
        // holds another resizable ring buffers as monotonically decreasing deque
        private final MemoryARW dequeMemory;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        // list of {size, startOffset} pairs marking free space within mem
        private final LongList freeList = new LongList();
        private final int initialBufferSize;
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        private final ArrayColumnTypes mapValueTypes;
        private final long maxDiff;
        // holds resizable ring buffers
        private final MemoryARW memory;
        private final RingBufferDesc memoryDesc = new RingBufferDesc();
        private final long minDiff;
        private final String name;
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        private final int timestampIndex;
        // current max value
        private double maxMin;

        public MaxMinOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                MemoryARW dequeMemory,
                int initialBufferSize,
                int timestampIdx,
                DoubleComparator comparator,
                String name,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Long.MAX_VALUE; // maxDiff must be used only if frameLoBounded
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            frameIncludesCurrentValue = rangeHi == 0;

            this.dequeMemory = dequeMemory;
            this.dequeInitialBufferSize = initialBufferSize;
            this.comparator = comparator;
            this.name = name;
            this.liveView = liveView;
            // Only the bounded-lo frame carries a live-view layout; CREATE refuses
            // every route to the unbounded-lo one, so that arm keeps the plain layout
            // and reports no checkpoint support. See MaxMinOverPartitionRangeFrameBase
            // in MaxMinWindowFunctionFactoryHelper.
            if (liveView && frameLoBounded) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 9;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
            dequeFreeList.clear();
            if (dequeMemory != null) {
                dequeMemory.close();
            }
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();
            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;

            long dequeStartOffset = 0;
            long dequeCapacity = 0;
            long dequeStartIndex = 0;
            long dequeEndIndex = 0;
            long timestamp = record.getTimestamp(timestampIndex);
            double d = arg.getDouble(record);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;

                if (frameLoBounded) {
                    dequeCapacity = dequeInitialBufferSize;
                    dequeStartOffset = dequeMemory.appendAddressFor(dequeCapacity * DEQUE_RECORD_SIZE) - dequeMemory.getPageAddress(0);
                }

                if (Numbers.isFinite(d)) {
                    memory.putLong(startOffset, timestamp);
                    memory.putDouble(startOffset + Long.BYTES, d);

                    if (frameIncludesCurrentValue) {
                        this.maxMin = d;
                        frameSize = 1;
                        size = frameLoBounded ? 1 : 0;
                    } else {
                        this.maxMin = Double.NaN;
                        frameSize = 0;
                        size = 1;
                    }

                    if (frameLoBounded && frameIncludesCurrentValue) {
                        dequeMemory.putDouble(dequeStartOffset, d);
                        dequeEndIndex++;
                    }
                } else {
                    size = 0;
                    this.maxMin = Double.NaN;
                    frameSize = 0;
                }
            } else {
                frameSize = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                size = mapValue.getLong(2);
                capacity = mapValue.getLong(3);
                firstIdx = mapValue.getLong(4);
                if (frameLoBounded) {
                    dequeStartOffset = mapValue.getLong(5);
                    dequeCapacity = mapValue.getLong(6);
                    dequeStartIndex = mapValue.getLong(7);
                    dequeEndIndex = mapValue.getLong(8);

                    // find new bottom border of range frame and remove unneeded elements
                    long idx = firstIdx;
                    for (long i = 0, n = size; i < n; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            // if rangeHi < 0, some elements from the window can be not in the frame
                            if (frameSize > 0) {
                                if (dequeStartIndex != dequeEndIndex &&
                                        dequeMemory.getDouble(dequeStartOffset + dequeStartIndex * DEQUE_RECORD_SIZE) ==
                                                memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES)) {
                                    if (++dequeStartIndex == dequeCapacity) {
                                        dequeStartIndex = 0;
                                        dequeEndIndex -= dequeCapacity;
                                    }
                                }
                                frameSize--;
                            }
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }
                    firstIdx = idx;
                }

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
                    long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                    memory.putLong(slotOffset, timestamp);
                    memory.putDouble(slotOffset + Long.BYTES, d);
                    size++;
                }

                // find new top border of range frame and add new elements
                if (frameLoBounded) {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                        if (diff <= maxDiff && diff >= minDiff) {
                            double value = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            while (dequeStartIndex != dequeEndIndex &&
                                    comparator.compare(value, dequeMemory.getDouble(dequeStartOffset + wrapRingIndex(dequeEndIndex - 1, dequeCapacity) * DEQUE_RECORD_SIZE))) {
                                dequeEndIndex--;
                            }

                            if (dequeEndIndex - dequeStartIndex == dequeCapacity) { // deque full
                                memoryDesc.reset(dequeCapacity, dequeStartOffset, dequeEndIndex - dequeStartIndex, dequeStartIndex, dequeFreeList);
                                expandRingBuffer(dequeMemory, memoryDesc, DEQUE_RECORD_SIZE);
                                dequeCapacity = memoryDesc.capacity;
                                dequeStartOffset = memoryDesc.startOffset;
                                dequeStartIndex = memoryDesc.firstIdx;
                                dequeEndIndex = dequeStartIndex + memoryDesc.size;
                            }

                            dequeMemory.putDouble(dequeStartOffset + wrapRingIndex(dequeEndIndex, dequeCapacity) * DEQUE_RECORD_SIZE, value);
                            dequeEndIndex++;
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                    if (dequeStartIndex == dequeEndIndex) {
                        this.maxMin = Double.NaN;
                    } else {
                        this.maxMin = dequeMemory.getDouble(dequeStartOffset + dequeStartIndex * DEQUE_RECORD_SIZE);
                    }
                } else {
                    double oldMax = mapValue.getDouble(5);
                    long idx = firstIdx;
                    for (long i = 0, n = size; i < n; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            if (Numbers.isNull(oldMax) || comparator.compare(val, oldMax)) {
                                oldMax = val;
                            }

                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }

                    firstIdx = idx;
                    this.maxMin = oldMax;
                }
            }

            mapValue.putLong(0, frameSize);
            mapValue.putLong(1, startOffset);
            mapValue.putLong(2, size);
            mapValue.putLong(3, capacity);
            mapValue.putLong(4, firstIdx);
            if (frameLoBounded) {
                mapValue.putLong(5, dequeStartOffset);
                mapValue.putLong(6, dequeCapacity);
                mapValue.putLong(7, dequeStartIndex);
                mapValue.putLong(8, dequeEndIndex);
            } else {
                mapValue.putDouble(5, this.maxMin);
            }
        }

        @Override
        public double getDouble(Record rec) {
            return maxMin;
        }

        @Override
        public String getName() {
            return name;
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
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : (frameLoBounded
                       ? MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES
                       : MAX_OVER_PARTITION_RANGE_COLUMN_TYPES).getColumnCount();
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own (timestamp, value) pairs and the monotonic deque
            // holds their decreasing suffix, so both follow from the frame's contents alone. A
            // replay from the frame's lower edge rebuilds them, and the value read off the
            // deque's front is one of the frame's rows rather than an accumulator: unlike the
            // sum this function carries no rounding across a re-accumulation, so it converges
            // exactly even over DOUBLE.
            return true;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
            if (dequeMemory != null) {
                dequeMemory.jumpTo(0);
            }
            dequeFreeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), maxMin);
        }

        @Override
        public void reopen() {
            super.reopen();
            // memory will allocate on first use
            maxMin = Double.NaN;
            tombstoneCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
            dequeFreeList.clear();
            if (dequeMemory != null) {
                dequeMemory.close();
            }
            tombstoneCount = 0;
        }

        @Override
        public void resetPartition(Record record) {
            // ANCHOR-driven reset. Drop the partition's frame and the deque
            // (when bounded). Ring slabs stay allocated; the next post-reset
            // row writes from index 0.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(0, 0L);
                // slot 1 (startOffset) stays.
                value.putLong(2, 0L);
                // slot 3 (capacity) stays.
                value.putLong(4, 0L);
                if (frameLoBounded) {
                    // slots 5 (dequeStartOffset) and 6 (dequeCapacity) stay.
                    value.putLong(7, 0L);
                    value.putLong(8, 0L);
                } else {
                    value.putDouble(5, Double.NaN);
                }
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long frameSize = source.getFrameSize();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint max/min RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            // Rebuild the monotonic deque from the ring's in-frame prefix - the first
            // frameSize rows. Replaying the same pop-and-push the runtime uses over the
            // same in-frame value sequence reproduces the deque values; the deque indexes
            // rebase to zero, which the frame-local contract permits, and the front - the
            // emitted max/min - matches exactly.
            final long dequeCapacity = WindowFunction.restoredRingCapacity(frameSize, dequeInitialBufferSize);
            final long newDequeStartOffset = dequeMemory.appendAddressFor(dequeCapacity * DEQUE_RECORD_SIZE) - dequeMemory.getPageAddress(0);
            long dequeEndIndex = 0;
            for (long i = 0; i < frameSize; i++) {
                final double v = memory.getDouble(newStartOffset + i * RECORD_SIZE + Long.BYTES);
                while (dequeEndIndex > 0
                        && comparator.compare(v, dequeMemory.getDouble(newDequeStartOffset + (dequeEndIndex - 1) * DEQUE_RECORD_SIZE))) {
                    dequeEndIndex--;
                }
                dequeMemory.putDouble(newDequeStartOffset + dequeEndIndex * DEQUE_RECORD_SIZE, v);
                dequeEndIndex++;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            value.putLong(5, newDequeStartOffset);
            value.putLong(6, dequeCapacity);
            value.putLong(7, 0L);
            value.putLong(8, dequeEndIndex);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            final long dequeSize = source.getLong(offset);
            offset += Long.BYTES;
            for (long i = 0; i < size; i++) {
                memory.putLong(newStartOffset + i * RECORD_SIZE, source.getLong(offset));
                offset += Long.BYTES;
                memory.putDouble(newStartOffset + i * RECORD_SIZE + Long.BYTES, source.getDouble(offset));
                offset += Double.BYTES;
            }
            final long dequeCapacity = WindowFunction.restoredRingCapacity(dequeSize, dequeInitialBufferSize);
            final long newDequeStartOffset = dequeMemory.appendAddressFor(dequeCapacity * DEQUE_RECORD_SIZE) - dequeMemory.getPageAddress(0);
            for (long i = 0; i < dequeSize; i++) {
                dequeMemory.putDouble(newDequeStartOffset + i * DEQUE_RECORD_SIZE, source.getDouble(offset));
                offset += Double.BYTES;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            value.putLong(5, newDequeStartOffset);
            value.putLong(6, dequeCapacity);
            value.putLong(7, 0L);
            value.putLong(8, dequeSize);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointRingValueKind() {
            return LiveViewCheckpointRangeRingStateReader.VALUE_KIND_DEQUE_DOUBLE;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            // The shared ring carries the frame ring (timestamp, value) rows - the same
            // shape first_value/last_value/nth_value share - so adjacent roots reference
            // the same pages. The scalar slot is unused (NaN): the emitted max/min is the
            // deque front, which restore recomputes, and frameSize carries the in-frame
            // count the deque reconstruction replays. The ring holds only finite rows,
            // max/min drop NULL (NaN) inputs, so the exact-double codec never sees a NaN.
            final long frameSize = value.getLong(0);
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putScalarState(Double.doubleToRawLongBits(Double.NaN), frameSize);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(memory.getLong(rec), Double.doubleToRawLongBits(memory.getDouble(rec + Long.BYTES)));
            }
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putLong(size);
            final long dequeStartOffset = value.getLong(5);
            final long dequeCapacity = value.getLong(6);
            final long dequeStartIndex = value.getLong(7);
            final long dequeEndIndex = value.getLong(8);
            final long dequeSize = dequeEndIndex - dequeStartIndex;
            sink.putLong(dequeSize);
            for (long i = 0; i < size; i++) {
                final long idx = (firstIdx + i) % capacity;
                sink.putLong(memory.getLong(startOffset + idx * RECORD_SIZE));
                sink.putDouble(memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES));
            }
            for (long i = 0; i < dequeSize; i++) {
                final long idx = (dequeStartIndex + i) % dequeCapacity;
                sink.putDouble(dequeMemory.getDouble(dequeStartOffset + idx * DEQUE_RECORD_SIZE));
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

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
            if (dequeMemory != null) {
                dequeMemory.setMemoryTracker(tracker);
            }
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
            memory.truncate();
            freeList.clear();
            dequeFreeList.clear();
            if (dequeMemory != null) {
                dequeMemory.truncate();
            }
            tombstoneCount = 0;
        }

        /**
         * Writes restored frame-ring rows straight into the partition's freshly
         * sized slab, rebasing firstIdx to zero. Reused across partitions so a
         * restore that walks thousands of them allocates nothing per partition. The
         * value column is a raw 64-bit word - the argument's IEEE-754 bits; max/min
         * drop NULL (NaN) rows, so a stored value is always finite.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long valueBits) {
                memory.putLong(startOffset + rows * RECORD_SIZE, timestamp);
                memory.putDouble(startOffset + rows * RECORD_SIZE + Long.BYTES, Double.longBitsToDouble(valueBits));
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }
    }

    // handles max() over (partition by x {order by o} rows between y and z)
    // removable cumulative aggregation
    public static class MaxMinOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {

        //number of values we need to keep to compute over frame
        // (can be bigger than frame because we've to buffer values between rowsHi and current row )
        private final int bufferSize;
        private final DoubleComparator comparator;
        private final long dequeBufferSize;
        // holds another resizable ring buffers as monotonically decreasing deque
        private final MemoryARW dequeMemory;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        private final int frameSize;
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        private final ArrayColumnTypes mapValueTypes;
        // holds fixed-size ring buffers of double values
        private final MemoryARW memory;
        private final String name;
        private double maxMin;

        public MaxMinOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                MemoryARW dequeMemory,
                DoubleComparator comparator,
                String name,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);

            if (rowsLo > Long.MIN_VALUE) {
                frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
                bufferSize = (int) Math.abs(rowsLo);
                frameLoBounded = true;
                dequeBufferSize = rowsHi - rowsLo + 1;
            } else {
                frameSize = 1;
                bufferSize = (int) Math.abs(rowsHi);
                frameLoBounded = false;
                dequeBufferSize = 0;
            }
            frameIncludesCurrentValue = rowsHi == 0;

            this.memory = memory;
            this.dequeMemory = dequeMemory;
            this.comparator = comparator;
            this.name = name;
            this.liveView = liveView;
            // Only the bounded-lo frame reaches a live view; an unbounded start is
            // rejected at CREATE, so that arm keeps the plain layout and reports no
            // checkpoint support.
            if (liveView && frameLoBounded) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 5;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            if (dequeMemory != null) {
                dequeMemory.close();
            }
        }

        @Override
        public void computeNext(Record record) {
            // map stores:
            // 0 - (0-based) index of oldest value {0, bufferSize}
            // 1 - native array start offset (relative to memory address)
            // we keep nulls in window and reject them when computing max
            // 2 - max value if frameLoBounded is false
            // 2 - deque memory startOffset is frameLoBounded is true
            // 3 - deque memory startIndex is frameLoBounded is true
            // 4 - deque memory endIndex is frameLoBounded is true

            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            long loIdx; //current index of lo frame value ('oldest')
            long startOffset;
            double d = arg.getDouble(record);

            long dequeStartOffset = 0;
            long dequeStartIndex = 0;
            long dequeEndIndex = 0;

            if (value.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    value.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Double.BYTES) - memory.getPageAddress(0);
                if (frameIncludesCurrentValue && Numbers.isFinite(d)) {
                    this.maxMin = d;
                } else {
                    this.maxMin = Double.NaN;
                }

                for (int i = 0; i < bufferSize; i++) {
                    memory.putDouble(startOffset + (long) i * Double.BYTES, Double.NaN);
                }
                if (frameLoBounded) {
                    dequeStartOffset = dequeMemory.appendAddressFor(dequeBufferSize * Double.BYTES) - dequeMemory.getPageAddress(0);
                    if (Numbers.isFinite(d) && frameIncludesCurrentValue) {
                        dequeMemory.putDouble(dequeStartOffset, d);
                        dequeEndIndex++;
                    }
                } else {
                    value.putDouble(2, this.maxMin);
                }
            } else {
                loIdx = value.getLong(0);
                startOffset = value.getLong(1);
                //compute value using top frame element (that could be current or previous row)
                double hiValue = frameIncludesCurrentValue ? d : memory.getDouble(startOffset + wrapRingIndex(loIdx + frameSize - 1, bufferSize) * Double.BYTES);
                if (frameLoBounded) {
                    dequeStartOffset = value.getLong(2);
                    dequeStartIndex = value.getLong(3);
                    dequeEndIndex = value.getLong(4);

                    if (Numbers.isFinite(hiValue)) {
                        while (dequeStartIndex != dequeEndIndex &&
                                comparator.compare(hiValue, dequeMemory.getDouble(dequeStartOffset + wrapRingIndex(dequeEndIndex - 1, dequeBufferSize) * Double.BYTES))) {
                            dequeEndIndex--;
                        }
                        dequeMemory.putDouble(dequeStartOffset + wrapRingIndex(dequeEndIndex, dequeBufferSize) * Double.BYTES, hiValue);
                        dequeEndIndex++;
                        this.maxMin = dequeMemory.getDouble(dequeStartOffset + dequeStartIndex * Double.BYTES);
                    } else {
                        if (dequeStartIndex != dequeEndIndex) {
                            this.maxMin = dequeMemory.getDouble(dequeStartOffset + dequeStartIndex * Double.BYTES);
                        } else {
                            this.maxMin = Double.NaN;
                        }
                    }
                } else {
                    double max = value.getDouble(2);
                    if (Numbers.isFinite(hiValue)) {
                        if (Numbers.isNull(max) || comparator.compare(hiValue, max)) {
                            max = hiValue;
                            value.putDouble(2, max);
                        }
                    }
                    this.maxMin = max;
                }

                if (frameLoBounded) {
                    //remove the oldest element
                    double loValue = memory.getDouble(startOffset + loIdx * Double.BYTES);
                    if (Numbers.isFinite(loValue) && dequeStartIndex != dequeEndIndex && loValue == dequeMemory.getDouble(dequeStartOffset + dequeStartIndex * Double.BYTES)) {
                        if (++dequeStartIndex == dequeBufferSize) {
                            dequeStartIndex = 0;
                            dequeEndIndex -= dequeBufferSize;
                        }
                    }
                }
            }

            value.putLong(0, advanceRingIndex(loIdx, bufferSize));
            value.putLong(1, startOffset);
            if (frameLoBounded) {
                value.putLong(2, dequeStartOffset);
                value.putLong(3, dequeStartIndex);
                value.putLong(4, dequeEndIndex);
            }
            memory.putDouble(startOffset + loIdx * Double.BYTES, d);
        }

        @Override
        public double getDouble(Record rec) {
            return maxMin;
        }

        @Override
        public String getName() {
            return name;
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
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : (frameLoBounded
                       ? MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES
                       : MAX_OVER_PARTITION_ROWS_COLUMN_TYPES).getColumnCount();
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring and the monotonic deque hold only values from the frame's N rows,
            // so a warm-up of N predecessors rebuilds both. The max/min is one of those
            // values, so it converges exactly even over DOUBLE.
            return true;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            if (dequeMemory != null) {
                dequeMemory.jumpTo(0);
            }
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), maxMin);
        }

        @Override
        public void reopen() {
            super.reopen();
            tombstoneCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            if (dequeMemory != null) {
                dequeMemory.close();
            }
            tombstoneCount = 0;
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                final long startOffset = value.getLong(1);
                value.putLong(0, 0L);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putDouble(startOffset + (long) i * Double.BYTES, Double.NaN);
                }
                if (frameLoBounded) {
                    // slot 2 = dequeStartOffset stays allocated; reset indices.
                    value.putLong(3, 0L);
                    value.putLong(4, 0L);
                } else {
                    value.putDouble(2, Double.NaN);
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
            final long dequeBytes = dequeBufferSize * Double.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            long dequeStartIndex = source.getLong(offset);
            offset += Long.BYTES;
            long dequeEndIndex = source.getLong(offset);
            offset += Long.BYTES;
            // Normalize legacy 10.3.0 checkpoints that persisted unbounded dequeStartIndex.
            if (dequeBufferSize > 0 && dequeStartIndex >= dequeBufferSize) {
                final long dequeSize = dequeEndIndex - dequeStartIndex;
                dequeStartIndex %= dequeBufferSize;
                dequeEndIndex = dequeStartIndex + dequeSize;
            }
            for (int i = 0; i < bufferSize; i++) {
                memory.putDouble(newStartOffset + (long) i * Double.BYTES, source.getDouble(offset));
                offset += Double.BYTES;
            }
            final long newDequeStartOffset = dequeMemory.appendAddressFor(dequeBytes) - dequeMemory.getPageAddress(0);
            for (long i = 0; i < dequeBufferSize; i++) {
                dequeMemory.putDouble(newDequeStartOffset + i * Double.BYTES, source.getDouble(offset));
                offset += Double.BYTES;
            }
            value.putLong(0, loIdx);
            value.putLong(1, newStartOffset);
            value.putLong(2, newDequeStartOffset);
            value.putLong(3, dequeStartIndex);
            value.putLong(4, dequeEndIndex);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            if (dequeMemory != null) {
                dequeMemory.setMemoryTracker(tracker);
            }
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            sink.putLong(value.getLong(3));
            sink.putLong(value.getLong(4));
            for (int i = 0; i < bufferSize; i++) {
                sink.putDouble(memory.getDouble(startOffset + (long) i * Double.BYTES));
            }
            final long dequeStartOffset = value.getLong(2);
            for (long i = 0; i < dequeBufferSize; i++) {
                sink.putDouble(dequeMemory.getDouble(dequeStartOffset + i * Double.BYTES));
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
            memory.truncate();
            if (dequeMemory != null) {
                dequeMemory.truncate();
            }
            tombstoneCount = 0;
        }
    }

    // Handles max() over ({order by ts} range between {unbounded | x} preceding and { x preceding | current row } ); no partition by key
    // When lower bound is unbounded we add but immediately discard any values that enter the frame so buffer should only contain values
    // between upper bound and current row's value.
    // When the lower bound is unbounded, we only need to keep one maximum value(max) in history.
    // However, when the lower bound is not unbounded, we need a monotonically deque to maintain the history of records.
    public static class MaxMinOverRangeFrameFunction extends BaseWindowFunction implements Reopenable, WindowDoubleFunction {

        private static final int RECORD_SIZE = Long.BYTES + Double.BYTES;
        private final DoubleComparator comparator;
        private final boolean frameLoBounded;
        private final long initialCapacity;
        private final long maxDiff;
        // holds resizable ring buffers
        // actual frame data - {timestamp, value} pairs - is stored in mem at { offset + first_idx*16, offset + last_idx*16}
        // note: we ignore nulls to reduce memory usage
        private final MemoryARW memory;
        private final long minDiff;
        private final String name;
        private final int timestampIndex;
        private long capacity;
        private long dequeCapacity;
        private long dequeEndIndex = 0;
        // holds another resizable ring buffers as monotonically decreasing deque
        private MemoryARW dequeMemory;
        private long dequeStartIndex = 0;
        private long dequeStartOffset;
        private long firstIdx;
        private long frameSize;
        private double maxMin;
        private long size;
        private long startOffset;

        public MaxMinOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                MemoryARW memory,
                MemoryARW dequeMemory,
                int timestampIdx,
                DoubleComparator comparator,
                String name
        ) {
            super(arg);
            this.initialCapacity = configuration.getSqlWindowStorePageSize() / RECORD_SIZE;
            this.memory = memory;
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Long.MAX_VALUE; // maxDiff must be used only if frameLoBounded
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;

            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            firstIdx = 0;
            frameSize = 0;
            maxMin = Double.NaN;

            if (frameLoBounded) {
                this.dequeMemory = dequeMemory;
                dequeCapacity = initialCapacity;
                // dequeMemory allocates lazily on reopen(), under the tracker bound by the cursor
            }
            this.comparator = comparator;
            this.name = name;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            if (dequeMemory != null) {
                dequeMemory.close();
            }
        }

        @Override
        public void computeNext(Record record) {
            long timestamp = record.getTimestamp(timestampIndex);
            double d = arg.getDouble(record);

            if (frameLoBounded) {
                // find new bottom border of range frame and remove unneeded elements
                long idx = firstIdx;
                for (long i = 0, n = size; i < n; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        // if rangeHi < 0, some elements from the window can be not in the frame
                        if (frameSize > 0) {
                            double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            if (Numbers.isFinite(val) && dequeStartIndex != dequeEndIndex && val ==
                                    dequeMemory.getDouble(dequeStartOffset + dequeStartIndex * Double.BYTES)) {
                                if (++dequeStartIndex == dequeCapacity) {
                                    dequeStartIndex = 0;
                                    dequeEndIndex -= dequeCapacity;
                                }
                            }
                            frameSize--;
                        }
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }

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
                long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                memory.putLong(slotOffset, timestamp);
                memory.putDouble(slotOffset + Long.BYTES, d);
                size++;
            }

            // find new top border of range frame and add new elements
            if (frameLoBounded) {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, n = size; i < n; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);

                    if (diff <= maxDiff && diff >= minDiff) {
                        double value = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);

                        while (dequeStartIndex != dequeEndIndex &&
                                comparator.compare(value, dequeMemory.getDouble(dequeStartOffset + wrapRingIndex(dequeEndIndex - 1, dequeCapacity) * Double.BYTES))) {
                            dequeEndIndex--;
                        }

                        if (dequeEndIndex - dequeStartIndex == dequeCapacity) { // deque full
                            long newAddress = dequeMemory.appendAddressFor((dequeCapacity << 1) * Double.BYTES);
                            // call above can end up resizing and thus changing deque memory start address
                            long oldAddress = dequeMemory.getPageAddress(0) + dequeStartOffset;

                            if (dequeStartIndex == 0) {
                                Vect.memcpy(newAddress, oldAddress, dequeCapacity * Double.BYTES);
                            } else {
                                dequeStartIndex %= dequeCapacity;
                                //we can't simply copy because that'd leave a gap in the middle
                                long firstPieceSize = (dequeCapacity - dequeStartIndex) * Double.BYTES;
                                Vect.memcpy(newAddress, oldAddress + dequeStartIndex * Double.BYTES, firstPieceSize);
                                Vect.memcpy(newAddress + firstPieceSize, oldAddress, dequeStartIndex * Double.BYTES);
                                dequeStartIndex = 0;
                            }

                            dequeStartOffset = newAddress - dequeMemory.getPageAddress(0);
                            dequeEndIndex = dequeStartIndex + dequeCapacity;
                            dequeCapacity <<= 1;
                        }

                        dequeMemory.putDouble(dequeStartOffset + wrapRingIndex(dequeEndIndex, dequeCapacity) * Double.BYTES, value);
                        dequeEndIndex++;
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
                if (dequeStartIndex == dequeEndIndex) {
                    this.maxMin = Double.NaN;
                } else {
                    this.maxMin = dequeMemory.getDouble(dequeStartOffset + dequeStartIndex * Double.BYTES);
                }
            } else {
                long idx = firstIdx;
                for (long i = 0, n = size; i < n; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                        if (Numbers.isNull(this.maxMin) || comparator.compare(val, this.maxMin)) {
                            this.maxMin = val;
                        }
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }
        }

        @Override
        public double getDouble(Record rec) {
            return maxMin;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), maxMin);
        }

        @Override
        public void reopen() {
            maxMin = Double.NaN;
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            if (dequeMemory != null) {
                dequeCapacity = initialCapacity;
                dequeStartOffset = dequeMemory.appendAddressFor(dequeCapacity * Double.BYTES) - dequeMemory.getPageAddress(0);
                dequeStartIndex = 0;
                dequeEndIndex = 0;
            }
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            if (dequeMemory != null) {
                dequeMemory.close();
            }
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
            if (dequeMemory != null) {
                dequeMemory.setMemoryTracker(tracker);
            }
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
            maxMin = Double.NaN;
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            if (dequeMemory != null) {
                dequeMemory.truncate();
                dequeCapacity = initialCapacity;
                dequeStartOffset = dequeMemory.appendAddressFor(dequeCapacity * Double.BYTES) - dequeMemory.getPageAddress(0);
                dequeEndIndex = 0;
                dequeStartIndex = 0;
            }
        }
    }

    // Handles max() over ({order by o} rows between y and z); there's no partition by.
    // Removable cumulative aggregation.
    public static class MaxMinOverRowsFrameFunction extends BaseWindowFunction implements Reopenable, WindowDoubleFunction {

        private final MemoryARW buffer;
        private final int bufferSize;
        private final DoubleComparator comparator;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        private final int frameSize;
        private final String name;
        private long dequeBufferSize;
        private long dequeEndIndex = 0;
        // holds another resizable ring buffers as monotonically decreasing deque
        private MemoryARW dequeMemory;
        private long dequeStartIndex = 0;
        private int loIdx = 0;
        private double maxMin = Double.NaN;

        public MaxMinOverRowsFrameFunction(Function arg,
                                           long rowsLo,
                                           long rowsHi,
                                           MemoryARW memory,
                                           MemoryARW dequeMemory,
                                           DoubleComparator comparator,
                                           String name) {
            super(arg);

            assert rowsLo != Long.MIN_VALUE || rowsHi != 0; // use MaxOverUnboundedRowsFrameFunction in case of (Long.MIN_VALUE, 0) range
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

            if (frameLoBounded) {
                this.dequeMemory = dequeMemory;
                dequeBufferSize = rowsHi - rowsLo + 1;
            }
            this.comparator = comparator;
            this.name = name;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
            if (dequeMemory != null) {
                dequeMemory.close();
            }
        }

        @Override
        public void computeNext(Record record) {
            double d = arg.getDouble(record);

            //compute value using top frame element (that could be current or previous row)
            double hiValue = d;
            if (frameLoBounded && !frameIncludesCurrentValue) {
                hiValue = buffer.getDouble(wrapRingIndex((long) loIdx + frameSize - 1, bufferSize) * Double.BYTES);
            } else if (!frameLoBounded && !frameIncludesCurrentValue) {
                hiValue = buffer.getDouble((long) loIdx * Double.BYTES);
            }
            if (Numbers.isFinite(hiValue)) {
                if (frameLoBounded) {
                    while (dequeStartIndex != dequeEndIndex &&
                            comparator.compare(hiValue, dequeMemory.getDouble(wrapRingIndex(dequeEndIndex - 1, dequeBufferSize) * Double.BYTES))) {
                        dequeEndIndex--;
                    }
                    dequeMemory.putDouble(wrapRingIndex(dequeEndIndex, dequeBufferSize) * Double.BYTES, hiValue);
                    dequeEndIndex++;
                } else {
                    if (Numbers.isNull(maxMin) || comparator.compare(hiValue, maxMin)) {
                        maxMin = hiValue;
                    }
                }
            }

            if (frameLoBounded) {
                this.maxMin = dequeEndIndex == dequeStartIndex ? Double.NaN : dequeMemory.getDouble(dequeStartIndex * Double.BYTES);
                //remove the oldest element with newest
                double loValue = buffer.getDouble((long) loIdx * Double.BYTES);
                if (Numbers.isFinite(loValue) && dequeStartIndex != dequeEndIndex && loValue ==
                        dequeMemory.getDouble(dequeStartIndex * Double.BYTES)) {
                    if (++dequeStartIndex == dequeBufferSize) {
                        dequeStartIndex = 0;
                        dequeEndIndex -= dequeBufferSize;
                    }
                }
            }

            //overwrite oldest element
            buffer.putDouble((long) loIdx * Double.BYTES, d);
            loIdx = advanceRingIndex(loIdx, bufferSize);
        }

        @Override
        public double getDouble(Record rec) {
            return maxMin;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), maxMin);
        }

        @Override
        public void reopen() {
            maxMin = Double.NaN;
            loIdx = 0;
            initBuffer();
            if (dequeMemory != null) {
                dequeEndIndex = 0;
                dequeStartIndex = 0;
            }
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            if (dequeMemory != null) {
                dequeMemory.close();
                dequeEndIndex = 0;
                dequeStartIndex = 0;
            }
            loIdx = 0;
            maxMin = Double.NaN;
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
            maxMin = Double.NaN;
            loIdx = 0;
            initBuffer();
            if (dequeMemory != null) {
                dequeEndIndex = 0;
                dequeStartIndex = 0;
            }
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putDouble((long) i * Double.BYTES, Double.NaN);
            }
        }
    }

    // Handles:
    // - max(a) over (partition by x rows between unbounded preceding and current row)
    // - max(a) over (partition by x order by ts range between unbounded preceding and current row)
    // Doesn't require value buffering.
    public static class MaxMinOverUnboundedPartitionRowsFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {

        // FAMILY_DOUBLE_MAX or FAMILY_DOUBLE_MIN. Passed in rather than read off the
        // comparator, because min reuses this class with a LESS_THAN and the accumulator
        // identity must not rest on which lambda instance a caller happened to hand over.
        private final int accumulatorFamily;
        private final DoubleComparator comparator;
        private final CairoConfiguration configuration;
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        // Full value layout (including tombstone slot) for the
        // newCompactionScratch Map. Null outside live-view mode.
        private final ArrayColumnTypes mapValueTypes;
        private final String name;
        // Value-slot index of the per-partition tombstone byte; -1 outside LV.
        private double maxMin;
        // The running extremum's slot in the group's fused map value, or -1 when this
        // function owns its state. Installed by bindWindowStateSlots and cleared the same
        // way.
        private int windowStateExtremumSlot = -1;
        // Single-writer (refresh worker), not volatile.

        public MaxMinOverUnboundedPartitionRowsFrameFunction(Map map,
                                                             VirtualRecord partitionByRecord,
                                                             RecordSink partitionBySink,
                                                             Function arg,
                                                             DoubleComparator comparator,
                                                             String name,
                                                             ColumnTypes partitionByKeyTypes,
                                                             boolean liveView,
                                                             CairoConfiguration configuration,
                                                             int accumulatorFamily) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.comparator = comparator;
            this.name = name;
            this.accumulatorFamily = accumulatorFamily;
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(i));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = MAX_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(MAX_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 1;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        /**
         * Absorbs one row into the group's running extremum. The same arithmetic
         * {@link #computeNext(Record)} runs, against a slot the group has already loaded
         * rather than a map entry this function has to find - and with the identity NaN
         * standing in for the {@code isNew()} the private map answers with.
         */
        @Override
        public void accumulateWindowState(Record record, MapValue value) {
            final double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                final double current = value.getDouble(windowStateExtremumSlot);
                if (Numbers.isNull(current) || comparator.compare(d, current)) {
                    value.putDouble(windowStateExtremumSlot, d);
                }
            }
        }

        @Override
        public void bindWindowStateSlots(@Nullable WindowAccumulatorProjection projection) {
            super.bindWindowStateSlots(projection);
            this.windowStateExtremumSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_EXTREMUM);
        }

        @Override
        public void computeNext(Record record) {
            if (isWindowStateOwned()) {
                // The group absorbed this row into its one accumulator and materialized the
                // projection before the cursor got here.
                return;
            }
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            double d = arg.getDouble(record);

            if (Numbers.isFinite(d)) {
                MapValue value = key.createValue();
                if (value.isNew()) {
                    if (tombstoneValueIndex >= 0) {
                        value.putByte(tombstoneValueIndex, (byte) 0);
                    }
                    value.putDouble(0, d);
                    this.maxMin = d;
                } else {
                    double max = value.getDouble(0);
                    // max can be NaN after an anchor reset re-armed the slot
                    // (resetPartition writes the null sentinel); re-anchor on it.
                    if (Numbers.isNull(max) || comparator.compare(d, max)) {
                        value.putDouble(0, d);
                        max = d;
                    }
                    this.maxMin = max;
                }
            } else {
                MapValue value = key.findValue();
                this.maxMin = value != null ? value.getDouble(0) : Double.NaN;
            }
        }

        @Override
        public double getDouble(Record rec) {
            return maxMin;
        }

        @Override
        public String getName() {
            return name;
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
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : MAX_COLUMN_TYPES.getColumnCount();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), maxMin);
        }

        /**
         * Reads the extremum the group keeps. No empty-state test: the component's identity
         * is NaN, which is exactly what this window emits for a partition no finite row has
         * reached.
         */
        @Override
        public void projectWindowState(Record record, MapValue value) {
            maxMin = value.getDouble(windowStateExtremumSlot);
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
                // The window re-arms the component in the fused value it has already
                // loaded, so the crossing costs no probe of this function's own - and
                // this function has no map left to probe.
                return;
            }
            // ANCHOR-driven reset. Restore the null sentinel so the next computeNext
            // re-anchors the running max/min on the post-reset row.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();
            value.putDouble(0, Double.NaN);
            if (value.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    value.putByte(tombstoneValueIndex, (byte) 0);
                }
            } else if (tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                value.putByte(tombstoneValueIndex, (byte) 1);
                tombstoneCount++;
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            value.putDouble(0, source.getDouble(offset));
            offset += Double.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        /**
         * The image is the running extremum, one DOUBLE - the family's one slot.
         */
        @Override
        public int checkpointStateFixedLength() {
            return Double.BYTES;
        }

        @Override
        public int checkpointStateFormatVersion() {
            // Version 2 dropped the "initialized" byte from the layout and the image, so a
            // version-1 root must not resolve here: its extra byte would read as the next entry.
            return 2;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putDouble(value.getDouble(0));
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
            sink.val(" rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            tombstoneCount = 0;
        }

        @Override
        public Function windowAccumulatorArgument() {
            return arg;
        }

        /**
         * The running extremum, which is the whole of this function's per-partition state.
         * Whether it is the maximum or the minimum is fixed at construction: min reuses this
         * class with the opposite comparator, and the two keep states neither can read out
         * of the other.
         */
        @Override
        public int windowAccumulatorFamily() {
            return accumulatorFamily;
        }

        @Override
        public int windowAccumulatorProjection() {
            return WindowAccumulatorProjection.PROJECTION_EXTREMUM;
        }
    }

    // Handles max() over (rows between unbounded preceding and current row); there's no partition by.
    public static class MaxMinOverUnboundedRowsFrameFunction extends BaseWindowFunction implements WindowDoubleFunction {

        private final DoubleComparator comparator;
        private final String name;
        private double maxMin = Double.NaN;

        public MaxMinOverUnboundedRowsFrameFunction(Function arg, DoubleComparator comparator, String name) {
            super(arg);
            this.comparator = comparator;
            this.name = name;
        }

        @Override
        public void computeNext(Record record) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d) && (Numbers.isNull(maxMin) || comparator.compare(d, maxMin))) {
                maxMin = d;
            }
        }

        @Override
        public double getDouble(Record rec) {
            return maxMin;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), maxMin);
        }

        @Override
        public void reset() {
            super.reset();
            maxMin = Double.NaN;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            maxMin = Double.NaN;
        }
    }

    // max() over () - empty clause, no partition by no order by, no frame == default frame
    static class MaxMinOverWholeResultSetFunction extends BaseWindowFunction implements WindowDoubleFunction {

        private final DoubleComparator comparator;
        private final String name;
        private double maxMin = Double.NaN;

        public MaxMinOverWholeResultSetFunction(Function arg, DoubleComparator comparator, String name) {
            super(arg);
            this.comparator = comparator;
            this.name = name;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }


        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d) && (Numbers.isNull(maxMin) || comparator.compare(d, maxMin))) {
                maxMin = d;
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), maxMin);
        }

        @Override
        public void reset() {
            super.reset();
            maxMin = Double.NaN;
        }

        @Override
        public void toTop() {
            super.toTop();
            maxMin = Double.NaN;
        }
    }

    static {
        MAX_COLUMN_TYPES = new ArrayColumnTypes();
        MAX_COLUMN_TYPES.add(ColumnType.DOUBLE); // max value

        // Live-view ANCHOR contract: resetPartition re-arms a retired partition by writing NaN
        // into the value slot, which no contributing row can produce. Only a live view carries
        // the tombstone byte: resetPartition never runs outside one, so adding it to
        // MAX_COLUMN_TYPES would widen every ordinary max()/min() map entry for nothing.
        MAX_COLUMN_TYPES_LV = new ArrayColumnTypes();
        MAX_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // max value
        MAX_COLUMN_TYPES_LV.add(ColumnType.BYTE);   // tombstone (anchor-driven compaction)

        MAX_OVER_PARTITION_RANGE_COLUMN_TYPES = new ArrayColumnTypes();
        MAX_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG); // frame size
        MAX_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG); // memory startOffset
        MAX_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG); // memory size
        MAX_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG); // memory capacity
        MAX_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG); // memory firstIdx
        MAX_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.DOUBLE); // max value case when unbounded preceding

        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES = new ArrayColumnTypes();
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // frame size
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // memory startOffset
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // memory size
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // memory capacity
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // memory firstIdx
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // deque memory startOffset
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // deque memory capacity
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // deque memory startIndex
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // deque memory endIndex

        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV = new ArrayColumnTypes();
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // frame size
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // memory startOffset
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // memory size
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // memory capacity
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // memory firstIdx
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // deque memory startOffset
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // deque memory capacity
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // deque memory startIndex
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // deque memory endIndex
        MAX_OVER_PARTITION_RANGE_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.BYTE); // tombstone (anchor-driven compaction)

        MAX_OVER_PARTITION_ROWS_COLUMN_TYPES = new ArrayColumnTypes();
        MAX_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG); // memory startIndex
        MAX_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG); // memory startOffset
        MAX_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.DOUBLE); // max value case when unbounded preceding

        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES = new ArrayColumnTypes();
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // memory startIndex
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // memory startOffset
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // deque memory startOffset
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // deque memory startIndex
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES.add(ColumnType.LONG); // deque memory endIndex

        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV = new ArrayColumnTypes();
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // memory startIndex
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // memory startOffset
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // deque memory startOffset
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // deque memory startIndex
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.LONG); // deque memory endIndex
        MAX_OVER_PARTITION_ROWS_BOUNDED_COLUMN_TYPES_LV.add(ColumnType.BYTE); // tombstone (anchor-driven compaction)
    }
}
